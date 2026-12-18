import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';
import {
  classifyAisFailure,
  createAisStreamAdapter,
} from './ais-stream-adapter.js';
import {
  aisStreamVesselCount,
  ingestVesselRecord,
  mergeVesselStatic,
} from './ais-store.js';
import { parseRetryAfterMs } from '../../../src/sources/retryAfter.js';
import { readResponseJsonCapped } from '../common/http.js';

export const OPENWATERS_WS_URL = 'wss://ais.openwaters.io/v1/stream';
export const OPENWATERS_REST_URL = 'https://ais.openwaters.io/v1/vessels';
export const OPENWATERS_DEFAULT_USER_AGENT =
  'gods-eye-view/0.4.0 (https://github.com/bilawalsidhu/gods-eye-view)';

const DEFAULT_ANONYMOUS_AREA_DEG2 = 100;
const DEFAULT_TOKEN_AREA_DEG2 = 400;
const MAX_BBOX_SPAN_DEG = 18;
const MIN_BBOX_SPAN_DEG = 2;
const RECENTER_THRESHOLD_DEG = 2;
const REST_POLL_INTERVAL_MS = 60_000;
const REST_MAX_BYTES = 16 * 1024 * 1024;
const DEFAULT_CENTER = Object.freeze({ lat: 29.7, lon: -95.1 });

let _wsCtor;
function defaultWebSocketCtor() {
  if (_wsCtor !== undefined) return _wsCtor;
  try {
    _wsCtor = createRequire(import.meta.url)('ws');
  } catch {
    _wsCtor = null;
  }
  return _wsCtor;
}

/**
 * Parse an explicit `OPENWATERS_BBOX` env var (`minLat,minLon,maxLat,maxLon` or JSON array).
 * @param {string|undefined} raw
 * @returns {[number, number, number, number]|null}
 */
export function parseOpenWatersBbox(raw) {
  if (!raw) return null;
  const text = String(raw).trim();
  if (!text) return null;
  let parts;
  if (text.startsWith('[')) {
    try {
      parts = JSON.parse(text);
    } catch {
      return null;
    }
  } else {
    parts = text.split(',').map((s) => Number(s.trim()));
  }
  if (!Array.isArray(parts) || parts.length !== 4) return null;
  const nums = parts.map(Number);
  if (nums.some((n) => !Number.isFinite(n))) return null;
  const [minLat, minLon, maxLat, maxLon] = nums;
  if (
    minLat < -90 ||
    maxLat > 90 ||
    minLat >= maxLat ||
    minLon < -180 ||
    maxLon > 180 ||
    minLon >= maxLon
  ) {
    return null;
  }
  return [minLat, minLon, maxLat, maxLon];
}

/**
 * Build a bounded `[minLat, minLon, maxLat, maxLon]` box centered on `(lat, lon)`
 * whose area fits within `areaCapDeg2` (e.g. `18° × 18°` for `area: 400`,
 * `9° × 9°` for `area: 100`).
 *
 * @param {{lat?: number, lon?: number, areaCapDeg2?: number}} [options]
 * @returns {[number, number, number, number]}
 */
export function buildOpenWatersBbox({
  lat = DEFAULT_CENTER.lat,
  lon = DEFAULT_CENTER.lon,
  areaCapDeg2 = DEFAULT_ANONYMOUS_AREA_DEG2,
} = {}) {
  const safeArea =
    Number.isFinite(areaCapDeg2) && areaCapDeg2 > 0
      ? areaCapDeg2
      : DEFAULT_ANONYMOUS_AREA_DEG2;
  // Leave a small margin below the square-degree cap so rounding never trips it.
  const span = Math.max(
    MIN_BBOX_SPAN_DEG,
    Math.min(MAX_BBOX_SPAN_DEG, Math.floor(Math.sqrt(safeArea * 0.9))),
  );
  const half = span / 2;
  const cLat = Number.isFinite(lat)
    ? Math.max(-85 + half, Math.min(85 - half, lat))
    : DEFAULT_CENTER.lat;
  const cLon = Number.isFinite(lon)
    ? Math.max(-180 + half, Math.min(180 - half, lon))
    : DEFAULT_CENTER.lon;
  return [
    Number((cLat - half).toFixed(4)),
    Number((cLon - half).toFixed(4)),
    Number((cLat + half).toFixed(4)),
    Number((cLon + half).toFixed(4)),
  ];
}

/**
 * Ingest a single OpenWaters v1 WebSocket `event` frame into the vessel store.
 * Returns true when the frame carried a recognised AIS event.
 *
 * @param {Object} frame
 * @param {boolean} [worldwide]
 * @returns {boolean}
 */
export function ingestOpenWatersEvent(frame, worldwide = false) {
  if (!frame || typeof frame !== 'object' || frame.type !== 'event') {
    return false;
  }
  const mmsi = frame.mmsi ?? frame.message?.UserID ?? frame.message?.UserId;
  if (mmsi === null || mmsi === undefined || String(mmsi).trim() === '') {
    return false;
  }
  const msgType = String(frame.msg_type || '');
  const msg =
    frame.message && typeof frame.message === 'object' ? frame.message : {};

  if (msgType === 'ShipStaticData' || msgType === 'StaticDataReport') {
    const fields =
      msgType === 'StaticDataReport'
        ? {
            name: msg.ReportA?.Valid === false ? undefined : msg.ReportA?.Name,
            type:
              msg.ReportB?.Valid === false ? undefined : msg.ReportB?.ShipType,
            dimension:
              msg.ReportB?.Valid === false ? undefined : msg.ReportB?.Dimension,
          }
        : {
            name: msg.Name ?? msg.ShipName,
            type: msg.Type ?? msg.ShipType,
            destination: msg.Destination,
            imo: msg.ImoNumber ?? msg.IMO,
            dimension: msg.Dimension,
          };
    const dim = fields.dimension || {};
    const part = (v) =>
      Number.isFinite(Number(v)) && Number(v) > 0 ? Number(v) : 0;
    const length = part(dim.A) + part(dim.B);
    const beam = part(dim.C) + part(dim.D);
    mergeVesselStatic(mmsi, {
      name: fields.name,
      type: fields.type,
      destination: fields.destination,
      imo: fields.imo,
      length: length > 0 ? length : null,
      beam: beam > 0 ? beam : null,
    });
    if (
      !Number.isFinite(Number(frame.lat)) ||
      !Number.isFinite(Number(frame.lon))
    ) {
      return true;
    }
  }

  const aidReport = msgType === 'AidsToNavigationReport';
  const sarReport = msgType === 'StandardSearchAndRescueAircraftReport';
  const lat = frame.lat ?? msg.Latitude;
  const lon = frame.lon ?? msg.Longitude;

  if (!Number.isFinite(Number(lat)) || !Number.isFinite(Number(lon))) {
    // Well-formed positionless AIS event still proves stream liveness.
    return Boolean(msgType);
  }

  const name =
    aidReport && msg.Name
      ? String(msg.Name) + String(msg.NameExtension || '')
      : (msg.Name ?? msg.ShipName ?? msg.ReportA?.Name);

  return ingestVesselRecord(
    {
      mmsi,
      lat,
      lon,
      name,
      imo: msg.ImoNumber ?? msg.IMO,
      type: msg.Type ?? msg.ShipType ?? msg.ReportB?.ShipType,
      destination: msg.Destination,
      speed: msg.Sog ?? msg.SOG,
      course: msg.Cog ?? msg.COG,
      heading: msg.TrueHeading ?? msg.Heading,
      timestamp: frame.time,
      virtual: aidReport && msg.VirtualAtoN === true,
      sarAircraft: sarReport,
      ...(sarReport && {
        altitude: msg.Altitude,
        altitude_source: msg.AltFromBaro === true ? 'barometric' : 'gnss',
      }),
    },
    worldwide,
  );
}

/**
 * Ingest an OpenWaters REST `/v1/vessels` GeoJSON FeatureCollection.
 * @param {Object} payload
 * @param {boolean} [worldwide]
 * @returns {number} Count of ingested vessel features
 */
export function ingestOpenWatersSnapshot(payload, worldwide = false) {
  const features = Array.isArray(payload?.features) ? payload.features : [];
  let ingested = 0;
  for (const feature of features) {
    const coords = feature?.geometry?.coordinates;
    if (!Array.isArray(coords) || coords.length < 2) continue;
    const [lon, lat] = coords;
    const props = feature?.properties || {};
    const ok = ingestVesselRecord(
      {
        mmsi: props.mmsi,
        lat,
        lon,
        name: props.name,
        imo: props.imo,
        type: props.type,
        destination: props.destination,
        length: props.length,
        beam: props.beam,
        speed: props.sog,
        course: props.cog,
        heading: props.heading,
        timestamp: props.seen ?? props.time,
      },
      worldwide,
    );
    if (ok) ingested += 1;
  }
  return ingested;
}

/**
 * Create the OpenWaters WS/REST hybrid provider.
 *
 * @param {Object} [options]
 * @param {typeof globalThis.fetch} [options.fetchImpl]
 * @param {() => Function|null} [options.getWebSocketCtor]
 * @param {() => Record<string, string|undefined>} [options.getEnv]
 * @param {() => number} [options.now]
 */
export function createOpenWatersProvider({
  fetchImpl = (...args) => globalThis.fetch(...args),
  getWebSocketCtor = defaultWebSocketCtor,
  getEnv = () => process.env,
  now = () => Date.now(),
} = {}) {
  let adapter = null;
  let lastCenter = { ...DEFAULT_CENTER };
  let serverAreaCap = null;
  let lastRestPollAt = 0;
  let restInFlight = false;
  let restAbort = null;
  let restStatus = null;
  let restError = null;
  let restLastMessageAt = null;
  let restNextAttemptAt = 0;

  function readToken(env) {
    const raw = env.OPENWATERS_API_KEY || env.OPENWATERS_TOKEN || '';
    return String(raw).trim();
  }

  function readUserAgent(env) {
    return (
      String(env.OPENWATERS_USER_AGENT || '').trim() ||
      OPENWATERS_DEFAULT_USER_AGENT
    );
  }

  function currentBbox(env) {
    const explicit = parseOpenWatersBbox(env.OPENWATERS_BBOX);
    if (explicit) return explicit;
    const token = readToken(env);
    const cap =
      serverAreaCap ??
      (token ? DEFAULT_TOKEN_AREA_DEG2 : DEFAULT_ANONYMOUS_AREA_DEG2);
    return buildOpenWatersBbox({
      lat: lastCenter.lat,
      lon: lastCenter.lon,
      areaCapDeg2: cap,
    });
  }

  function configFingerprint(env) {
    const bbox = currentBbox(env);
    return createHash('sha256')
      .update(`${bbox.join(',')}|${env.OPENWATERS_WS_URL || ''}`)
      .digest('hex')
      .slice(0, 12);
  }

  function keyFingerprint(env) {
    const token = readToken(env);
    if (!token) return 'anonymous';
    return createHash('sha256').update(token).digest('hex').slice(0, 12);
  }

  function ensureAdapter() {
    if (adapter) return adapter;
    adapter = createAisStreamAdapter({
      createSocket: (url) => {
        const Ctor = getWebSocketCtor();
        if (!Ctor) throw new Error('ws transport unavailable');
        const env = getEnv();
        const token = readToken(env);
        const headers = { 'User-Agent': readUserAgent(env) };
        if (token) headers.Authorization = `Bearer ${token}`;
        return new Ctor(url, { headers });
      },
      resolveUrl: () => getEnv().OPENWATERS_WS_URL || OPENWATERS_WS_URL,
      buildSubscription: () => ({
        type: 'subscribe',
        bbox: [currentBbox(getEnv())],
        snapshot: true,
      }),
      ingestEnvelope: (frame) => {
        if (frame?.type === 'welcome') {
          const area = Number(frame?.limits?.area);
          if (Number.isFinite(area) && area > 0) serverAreaCap = area;
          return false;
        }
        if (frame?.type === 'ack') return false;
        return ingestOpenWatersEvent(frame, false);
      },
      clock: { wall: now, mono: () => now() },
      warn: (msg) => console.warn(msg),
    });
    return adapter;
  }

  async function pollRestSnapshot(env) {
    if (restInFlight) return;
    const tNow = now();
    if (tNow < restNextAttemptAt) return;
    if (tNow - lastRestPollAt < REST_POLL_INTERVAL_MS) return;

    restInFlight = true;
    lastRestPollAt = tNow;
    restAbort = new AbortController();
    const bbox = currentBbox(env);
    const baseUrl = env.OPENWATERS_REST_URL || OPENWATERS_REST_URL;
    const url = `${baseUrl}?bbox=${bbox.join(',')}&max_age=30m`;
    const token = readToken(env);
    const headers = {
      'User-Agent': readUserAgent(env),
      Accept: 'application/json',
    };
    if (token) headers.Authorization = `Bearer ${token}`;

    try {
      const response = await fetchImpl(url, {
        headers,
        signal: restAbort.signal,
      });
      if (!response.ok) {
        const classified = classifyAisFailure({
          httpStatus: response.status,
          retryAfterHeader: response.headers?.get?.('retry-after'),
          nowMs: now(),
        });
        restStatus =
          classified.kind === 'auth'
            ? 'auth-failed'
            : classified.kind === 'config-error'
              ? 'config-error'
              : 'reconnecting';
        restError = classified.message;
        if (classified.kind === 'rate-limit') {
          restNextAttemptAt = now() + (classified.retryAfterMs || 60_000);
        }
        return;
      }
      const payload = await readResponseJsonCapped(response, {
        maxBytes: REST_MAX_BYTES,
      });
      ingestOpenWatersSnapshot(payload, false);
      restStatus = 'live';
      restError = null;
      restLastMessageAt = now();
    } catch (error) {
      if (error?.name !== 'AbortError') {
        restStatus = 'reconnecting';
        restError = error?.message || 'OpenWaters REST poll failed';
      }
    } finally {
      restInFlight = false;
      restAbort = null;
    }
  }

  function ensure(context = {}) {
    const env = getEnv();
    if (
      Number.isFinite(context.lat) &&
      Number.isFinite(context.lon) &&
      (Math.abs(context.lat - lastCenter.lat) >= RECENTER_THRESHOLD_DEG ||
        Math.abs(context.lon - lastCenter.lon) >= RECENTER_THRESHOLD_DEG)
    ) {
      lastCenter = { lat: context.lat, lon: context.lon };
      lastRestPollAt = 0;
    }

    const wsCtor = getWebSocketCtor();
    if (wsCtor) {
      ensureAdapter().ensure({
        hasKey: true,
        hasTransport: true,
        silenceWatch: false,
        keyFingerprint: keyFingerprint(env),
        configFingerprint: configFingerprint(env),
      });
    }
    void pollRestSnapshot(env);
  }

  function snapshot() {
    const wsSnap = adapter?.snapshot();
    if (wsSnap && wsSnap.status === 'live') {
      return { ...wsSnap, worldwide: false };
    }
    if (restStatus === 'live') {
      return {
        status: 'live',
        error: null,
        lastMessageAt: restLastMessageAt,
        silentForMs: null,
        reconnectAttempt: 0,
        nextAttemptAt: null,
        watchdog: 'rest-poll',
        staleAfterMs: REST_POLL_INTERVAL_MS * 2,
        worldwide: false,
      };
    }
    if (wsSnap) return { ...wsSnap, worldwide: false };
    return {
      status: restStatus || 'connecting',
      error: restError,
      lastMessageAt: restLastMessageAt,
      silentForMs: null,
      reconnectAttempt: 0,
      nextAttemptAt: restNextAttemptAt > now() ? restNextAttemptAt : null,
      watchdog: 'rest-poll',
      staleAfterMs: REST_POLL_INTERVAL_MS * 2,
      worldwide: false,
    };
  }

  function dispose() {
    if (restAbort) {
      restAbort.abort();
      restAbort = null;
    }
    restInFlight = false;
    adapter?.dispose();
  }

  return {
    id: 'openwaters',
    ensure,
    snapshot,
    dispose,
    readLayerCount: () => aisStreamVesselCount(),
    /** Exposed for unit tests. */
    _pollRestSnapshot: () => pollRestSnapshot(getEnv()),
  };
}
