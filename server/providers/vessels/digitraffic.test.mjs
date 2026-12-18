import test from 'node:test';
import assert from 'node:assert/strict';
import * as store from './ais-store.js';
import {
  createDigitrafficProvider,
  DIGITRAFFIC_USER_AGENT,
  ingestDigitrafficLocations,
  ingestDigitrafficMetadata,
} from './digitraffic.js';

test('ingestDigitrafficLocations and ingestDigitrafficMetadata populate the vessel store', () => {
  store.clearAisStore();
  const count = ingestDigitrafficLocations({
    type: 'FeatureCollection',
    features: [
      {
        mmsi: 230000001,
        type: 'Feature',
        geometry: { type: 'Point', coordinates: [24.94, 60.16] },
        properties: {
          mmsi: 230000001,
          sog: 12.1,
          cog: 90,
          heading: 91,
          timestampExternal: 1_700_000_000_000,
        },
      },
    ],
  });
  assert.equal(count, 1);

  const merged = ingestDigitrafficMetadata([
    {
      mmsi: 230000001,
      name: 'SUOMENLINNA II',
      shipType: 60,
      destination: 'HELSINKI',
      imo: 9234567,
      referencePointA: 20,
      referencePointB: 15,
      referencePointC: 4,
      referencePointD: 4,
    },
  ]);
  assert.equal(merged, 1);

  const rows = store.aisStreamRows(10).rows;
  assert.equal(rows.length, 1);
  assert.equal(rows[0].name, 'SUOMENLINNA II');
  assert.equal(rows[0].destination, 'HELSINKI');
  assert.equal(rows[0].length, 35);
  assert.equal(rows[0].beam, 8);
});

test('createDigitrafficProvider polls locations and metadata with Digitraffic-User header', async () => {
  store.clearAisStore();
  const wall = 1_700_000_000_000;
  const calls = [];
  const provider = createDigitrafficProvider({
    now: () => wall,
    fetchImpl: async (url, init) => {
      calls.push({ url, headers: init.headers });
      if (url.endsWith('/locations')) {
        return new Response(
          JSON.stringify({
            type: 'FeatureCollection',
            features: [
              {
                mmsi: 230000002,
                geometry: { type: 'Point', coordinates: [22.26, 60.45] },
                properties: { mmsi: 230000002, sog: 5.5, cog: 180 },
              },
            ],
          }),
          { status: 200 },
        );
      }
      return new Response(
        JSON.stringify([
          { mmsi: 230000002, name: 'TURKU STAR', shipType: 70 },
        ]),
        { status: 200 },
      );
    },
  });

  await provider._poll();
  assert.equal(calls.length, 2);
  assert.equal(calls[0].headers['Digitraffic-User'], DIGITRAFFIC_USER_AGENT);
  assert.equal(provider.snapshot().status, 'live');
  assert.equal(store.aisStreamRows(10).rows[0].name, 'TURKU STAR');

  provider.dispose();
});
