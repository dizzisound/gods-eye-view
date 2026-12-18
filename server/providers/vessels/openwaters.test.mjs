import test from 'node:test';
import assert from 'node:assert/strict';
import * as store from './ais-store.js';
import {
  buildOpenWatersBbox,
  createOpenWatersProvider,
  ingestOpenWatersEvent,
  ingestOpenWatersSnapshot,
  OPENWATERS_DEFAULT_USER_AGENT,
  parseOpenWatersBbox,
} from './openwaters.js';

test('parseOpenWatersBbox parses comma-separated and JSON boxes and rejects invalid ones', () => {
  assert.deepEqual(parseOpenWatersBbox('59, 10, 60, 11'), [59, 10, 60, 11]);
  assert.deepEqual(parseOpenWatersBbox('[41.2, -71.2, 42.0, -70.0]'), [
    41.2, -71.2, 42.0, -70.0,
  ]);
  assert.equal(parseOpenWatersBbox('60,10,59,11'), null);
  assert.equal(parseOpenWatersBbox('bad'), null);
});

test('buildOpenWatersBbox sizes 18x18 for area 400 and 9x9 for area 100 around requested lat/lon', () => {
  const box400 = buildOpenWatersBbox({ lat: 59.5, lon: 10.5, areaCapDeg2: 400 });
  assert.equal(box400[2] - box400[0], 18);
  assert.equal(box400[3] - box400[1], 18);
  assert.deepEqual(box400, [50.5, 1.5, 68.5, 19.5]);

  const box100 = buildOpenWatersBbox({ lat: 30, lon: -95, areaCapDeg2: 100 });
  assert.equal(box100[2] - box100[0], 9);
  assert.equal(box100[3] - box100[1], 9);
  assert.deepEqual(box100, [25.5, -99.5, 34.5, -90.5]);
});

test('ingestOpenWatersEvent ingests v1 PositionReport and ShipStaticData events', () => {
  store.clearAisStore();
  const okPos = ingestOpenWatersEvent({
    type: 'event',
    mmsi: 257090090,
    msg_type: 'PositionReport',
    lat: 59.88,
    lon: 10.74,
    time: '2026-08-20T15:25:54Z',
    message: { Sog: 11.5, Cog: 45, TrueHeading: 47 },
  });
  assert.equal(okPos, true);

  const okStatic = ingestOpenWatersEvent({
    type: 'event',
    mmsi: 257090090,
    msg_type: 'ShipStaticData',
    message: {
      Name: 'FJORD RUNNER',
      Type: 60,
      Destination: 'OSLO',
      ImoNumber: 9123456,
      Dimension: { A: 50, B: 20, C: 6, D: 6 },
    },
  });
  assert.equal(okStatic, true);

  const rows = store.aisStreamRows(10).rows;
  assert.equal(rows.length, 1);
  assert.equal(rows[0].name, 'FJORD RUNNER');
  assert.equal(rows[0].destination, 'OSLO');
  assert.equal(rows[0].length, 70);
  assert.equal(rows[0].beam, 12);
});

test('ingestOpenWatersSnapshot ingests GeoJSON FeatureCollection into vessel store', () => {
  store.clearAisStore();
  const count = ingestOpenWatersSnapshot({
    type: 'FeatureCollection',
    features: [
      {
        type: 'Feature',
        geometry: { type: 'Point', coordinates: [10.74, 59.88] },
        properties: {
          mmsi: 257090090,
          name: 'OSLO FERRY',
          sog: 14.2,
          cog: 180,
          heading: 181,
          type: 60,
          seen: '2026-08-20T15:25:54Z',
        },
      },
    ],
  });
  assert.equal(count, 1);
  assert.equal(store.aisStreamRows(10).rows[0].name, 'OSLO FERRY');
});

test('createOpenWatersProvider sends User-Agent, polls REST snapshot, and handles refused bbox as config-error', async () => {
  store.clearAisStore();
  let wall = 1_700_000_000_000;
  const requests = [];
  let nextStatus = 200;
  const sockets = [];

  class FakeSocket {
    constructor(url, opts) {
      this.url = url;
      this.opts = opts;
      this.handlers = new Map();
      this.sent = [];
      sockets.push(this);
    }
    on(event, fn) {
      if (!this.handlers.has(event)) this.handlers.set(event, []);
      this.handlers.get(event).push(fn);
    }
    emit(event, ...args) {
      for (const fn of this.handlers.get(event) || []) fn(...args);
    }
    send(msg) {
      this.sent.push(JSON.parse(msg));
    }
    terminate() {
      this.terminated = true;
    }
  }

  const provider = createOpenWatersProvider({
    now: () => wall,
    getEnv: () => ({ OPENWATERS_API_KEY: 'ak1.test' }),
    getWebSocketCtor: () => FakeSocket,
    fetchImpl: async (url, init) => {
      requests.push({ url, headers: init.headers });
      if (nextStatus !== 200) {
        return new Response(JSON.stringify({ error: 'bbox not allowed' }), {
          status: nextStatus,
        });
      }
      return new Response(
        JSON.stringify({
          type: 'FeatureCollection',
          features: [
            {
              type: 'Feature',
              geometry: { type: 'Point', coordinates: [10.74, 59.88] },
              properties: { mmsi: 257090090, name: 'VIKING', sog: 8 },
            },
          ],
        }),
        { status: 200 },
      );
    },
  });

  provider.ensure({ lat: 59.5, lon: 10.5 });
  await new Promise((r) => setImmediate(r));

  assert.equal(requests.length, 1);
  assert.equal(
    requests[0].headers['User-Agent'],
    OPENWATERS_DEFAULT_USER_AGENT,
  );
  assert.equal(requests[0].headers.Authorization, 'Bearer ak1.test');
  assert.match(requests[0].url, /bbox=50\.5,1\.5,68\.5,19\.5/);
  assert.equal(provider.snapshot().status, 'live');
  assert.equal(store.aisStreamRows(10).rows[0].name, 'VIKING');

  // WS open subscribes with bounded bbox and snapshot: true.
  sockets[0].emit('open');
  assert.deepEqual(sockets[0].sent[0], {
    type: 'subscribe',
    bbox: [[50.5, 1.5, 68.5, 19.5]],
    snapshot: true,
  });

  // Refused bbox on WS transitions to config-error.
  sockets[0].emit(
    'message',
    JSON.stringify({ type: 'error', error: 'bbox not allowed for this key' }),
  );
  assert.equal(sockets[0].terminated, true);

  // Refused bbox on REST also transitions to config-error when WS isn't live.
  nextStatus = 400;
  wall += 61_000;
  await provider._pollRestSnapshot();
  assert.equal(provider.snapshot().status, 'config-error');

  provider.dispose();
});
