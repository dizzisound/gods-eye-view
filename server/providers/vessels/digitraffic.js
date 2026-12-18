import { classifyAisFailure } from './ais-stream-adapter.js';
import {
  aisStreamVesselCount,
  ingestVesselRecord,
  mergeVesselStatic,
} from './ais-store.js';
import { readResponseJsonCapped } from '../common/http.js';

export const DIGITRAFFIC_LOCATIONS_URL =
  'https://meri.digitraffic.fi/api/ais/v1/locations';
export const DIGITRAFFIC_METADATA_URL =
  'https://meri.digitraffic.fi/api/ais/v1/vessels';
export const DIGITRAFFIC_USER_AGENT =
  'gods-eye-view/0.4.0 (https://github.com/bilawalsidhu/gods-eye-view)';

const POLL_INTERVAL_MS = 60_000;
const METADATA_INTERVAL_MS = 10 * 60 * 1000;
const MAX_BYTES = 16 * 1024 * 1024;

/**
 * Ingest a Digitraffic `/api/ais/v1/locations` GeoJSON FeatureCollection.
 * @param {Object} payload
 * @returns {number}
 */
export function ingestDigitrafficLocations(payload) {
  const features = Array.isArray(payload?.features) ? payload.features : [];
  let ingested = 0;
  for (const feature of features) {
    const coords = feature?.geometry?.coordinates;
    if (!Array.isArray(coords) || coords.length < 2) continue;
    const [lon, lat] = coords;
    const props = feature?.properties || {};
    const mmsi = feature?.mmsi ?? props.mmsi;
    const timestamp =
      Number.isFinite(Number(props.timestampExternal)) &&
      Number(props.timestampExternal) > 0
        ? new Date(Number(props.timestampExternal)).toISOString()
        : undefined;
    const ok = ingestVesselRecord(
      {
        mmsi,
        lat,
        lon,
        speed: props.sog,
        course: props.cog,
        heading: props.heading,
        timestamp,
      },
      false,
    );
    if (ok) ingested += 1;
  }
  return ingested;
}

/**
 * Ingest Digitraffic `/api/ais/v1/vessels` metadata array into static cache.
 * @param {Array<Object>} vessels
 * @returns {number}
 */
export function ingestDigitrafficMetadata(vessels) {
  if (!Array.isArray(vessels)) return 0;
  let merged = 0;
  for (const item of vessels) {
    if (!item || typeof item !== 'object') continue;
    const part = (v) =>
      Number.isFinite(Number(v)) && Number(v) > 0 ? Number(v) : 0;
    const length = part(item.referencePointA) + part(item.referencePointB);
    const beam = part(item.referencePointC) + part(item.referencePointD);
    const ok = mergeVesselStatic(item.mmsi, {
      name: item.name,
      type: item.shipType,
      destination: item.destination,
      imo: item.imo,
      length: length > 0 ? length : null,
      beam: beam > 0 ? beam : null,
    });
    if (ok) merged += 1;
  }
  return merged;
}

/**
 * Create the keyless Fintraffic Digitraffic regional AIS provider.
 *
 * @param {Object} [options]
 * @param {typeof globalThis.fetch} [options.fetchImpl]
 * @param {() => Record<string, string|undefined>} [options.getEnv]
 * @param {() => number} [options.now]
 */
export function createDigitrafficProvider({
  fetchImpl = (...args) => globalThis.fetch(...args),
  getEnv = () => process.env,
  now = () => Date.now(),
} = {}) {
  let lastPollAt = 0;
  let lastMetadataAt = 0;
  let inFlight = false;
  let abortController = null;
  let status = 'idle';
  let error = null;
  let lastMessageAt = null;
  let nextAttemptAt = 0;

  async function poll(env) {
    if (inFlight) return;
    const tNow = now();
    if (tNow < nextAttemptAt) return;
    if (tNow - lastPollAt < POLL_INTERVAL_MS) return;

    inFlight = true;
    lastPollAt = tNow;
    abortController = new AbortController();
    const headers = {
      'Digitraffic-User': DIGITRAFFIC_USER_AGENT,
      'User-Agent': DIGITRAFFIC_USER_AGENT,
      Accept: 'application/json',
    };

    try {
      const locUrl = env.DIGITRAFFIC_LOCATIONS_URL || DIGITRAFFIC_LOCATIONS_URL;
      const locRes = await fetchImpl(locUrl, {
        headers,
        signal: abortController.signal,
      });
      if (!locRes.ok) {
        const classified = classifyAisFailure({
          httpStatus: locRes.status,
          retryAfterHeader: locRes.headers?.get?.('retry-after'),
          nowMs: now(),
        });
        status =
          classified.kind === 'config-error' ? 'config-error' : 'reconnecting';
        error = classified.message;
        if (classified.kind === 'rate-limit') {
          nextAttemptAt = now() + (classified.retryAfterMs || 60_000);
        }
        return;
      }
      const locPayload = await readResponseJsonCapped(locRes, {
        maxBytes: MAX_BYTES,
      });
      ingestDigitrafficLocations(locPayload);

      if (tNow - lastMetadataAt >= METADATA_INTERVAL_MS) {
        lastMetadataAt = tNow;
        const metaUrl =
          env.DIGITRAFFIC_METADATA_URL || DIGITRAFFIC_METADATA_URL;
        const metaRes = await fetchImpl(metaUrl, {
          headers,
          signal: abortController.signal,
        });
        if (metaRes.ok) {
          const metaPayload = await readResponseJsonCapped(metaRes, {
            maxBytes: MAX_BYTES,
          });
          ingestDigitrafficMetadata(metaPayload);
        }
      }

      status = 'live';
      error = null;
      lastMessageAt = now();
    } catch (err) {
      if (err?.name !== 'AbortError') {
        status = 'down';
        error = err?.message || 'Digitraffic AIS request failed';
      }
    } finally {
      inFlight = false;
      abortController = null;
    }
  }

  function ensure() {
    void poll(getEnv());
  }

  function snapshot() {
    return {
      status,
      error,
      lastMessageAt,
      silentForMs: null,
      reconnectAttempt: 0,
      nextAttemptAt: nextAttemptAt > now() ? nextAttemptAt : null,
      watchdog: 'rest-poll',
      staleAfterMs: POLL_INTERVAL_MS * 2,
      worldwide: false,
    };
  }

  function dispose() {
    if (abortController) {
      abortController.abort();
      abortController = null;
    }
    inFlight = false;
    status = 'idle';
    error = null;
  }

  return {
    id: 'digitraffic',
    ensure,
    snapshot,
    dispose,
    readLayerCount: () => aisStreamVesselCount(),
    /** Exposed for unit tests. */
    _poll: () => poll(getEnv()),
  };
}
