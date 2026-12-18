import test from 'node:test';
import assert from 'node:assert/strict';
import {
  AIS_PROVIDER_LABELS,
  createAisProviderCoordinator,
  resolveAisProviderConfig,
} from './ais-provider.js';

test('resolveAisProviderConfig defaults to auto cascade without AISSTREAM_API_KEY', () => {
  const cfg = resolveAisProviderConfig({});
  assert.equal(cfg.mode, 'auto');
  assert.equal(cfg.provider, 'openwaters');
  assert.deepEqual(cfg.candidates, ['openwaters', 'digitraffic']);
  assert.equal(cfg.invalid, null);
});

test('resolveAisProviderConfig appends aisstream to auto cascade when AISSTREAM_API_KEY is set', () => {
  const cfg = resolveAisProviderConfig({ AISSTREAM_API_KEY: 'secret-key' });
  assert.equal(cfg.mode, 'auto');
  assert.deepEqual(cfg.candidates, [
    'openwaters',
    'digitraffic',
    'aisstream',
  ]);
});

test('resolveAisProviderConfig supports explicit providers and rejects unknown values', () => {
  const explicit = resolveAisProviderConfig({ AIS_PROVIDER: ' Digitraffic ' });
  assert.equal(explicit.mode, 'explicit');
  assert.equal(explicit.provider, 'digitraffic');
  assert.deepEqual(explicit.candidates, ['digitraffic']);

  const invalid = resolveAisProviderConfig({ AIS_PROVIDER: 'bogus' });
  assert.equal(invalid.mode, 'invalid');
  assert.equal(invalid.provider, null);
  assert.deepEqual(invalid.candidates, []);
  assert.equal(invalid.invalid, 'bogus');
});

test('coordinator cascades from openwaters to digitraffic to aisstream on terminal failure with no rows', () => {
  let wall = 1_000_000;
  const disposed = [];
  const switches = [];
  const state = {
    openwaters: { status: 'live', error: null },
    digitraffic: { status: 'live', error: null },
    aisstream: { status: 'live', error: null },
  };
  const makeProvider = (id) => ({
    ensure() {},
    snapshot: () => state[id],
    dispose() {
      disposed.push(id);
    },
    readLayerCount: () => ({ count: 1, at: wall }),
  });

  const coordinator = createAisProviderCoordinator({
    providers: {
      openwaters: makeProvider('openwaters'),
      digitraffic: makeProvider('digitraffic'),
      aisstream: makeProvider('aisstream'),
    },
    resolveConfig: () =>
      resolveAisProviderConfig({ AISSTREAM_API_KEY: 'legacy-key' }),
    hasUsableRows: () => false,
    onSwitch: (from, to) => switches.push([from, to]),
    now: () => wall,
    primaryRetryMs: 60_000,
  });

  coordinator.ensure();
  assert.equal(coordinator.activeProviderId(), 'openwaters');
  assert.equal(coordinator.activeSourceLabel(), AIS_PROVIDER_LABELS.openwaters);

  // OpenWaters hits config-error -> cascades to digitraffic.
  state.openwaters = { status: 'config-error', error: 'bbox not allowed' };
  coordinator.ensure();
  assert.equal(coordinator.activeProviderId(), 'digitraffic');
  assert.deepEqual(switches, [['openwaters', 'digitraffic']]);

  // Digitraffic goes down -> cascades to aisstream.
  state.digitraffic = { status: 'down', error: 'HTTP 503' };
  coordinator.ensure();
  assert.equal(coordinator.activeProviderId(), 'aisstream');
  assert.deepEqual(switches, [
    ['openwaters', 'digitraffic'],
    ['digitraffic', 'aisstream'],
  ]);

  // After primaryRetryMs, probes openwaters again.
  wall += 60_000;
  state.openwaters = { status: 'live', error: null };
  coordinator.ensure();
  assert.equal(coordinator.activeProviderId(), 'openwaters');
  assert.deepEqual(disposed, ['openwaters', 'digitraffic', 'aisstream']);
});

test('coordinator does not cascade when explicit AIS_PROVIDER is set or when rows are still usable', () => {
  const switches = [];
  let rowsPresent = true;
  const state = { status: 'down', error: 'timeout' };
  const provider = {
    ensure() {},
    snapshot: () => state,
    dispose() {},
  };

  const autoWithRows = createAisProviderCoordinator({
    providers: { openwaters: provider, digitraffic: provider },
    resolveConfig: () => resolveAisProviderConfig({}),
    hasUsableRows: () => rowsPresent,
    onSwitch: (from, to) => switches.push([from, to]),
  });
  autoWithRows.ensure();
  assert.equal(autoWithRows.activeProviderId(), 'openwaters');
  assert.deepEqual(switches, []);

  rowsPresent = false;
  const explicit = createAisProviderCoordinator({
    providers: { openwaters: provider, digitraffic: provider },
    resolveConfig: () =>
      resolveAisProviderConfig({ AIS_PROVIDER: 'openwaters' }),
    hasUsableRows: () => false,
    onSwitch: (from, to) => switches.push([from, to]),
  });
  explicit.ensure();
  assert.equal(explicit.activeProviderId(), 'openwaters');
  assert.deepEqual(switches, []);
});

test('coordinator reports config-error for invalid AIS_PROVIDER', () => {
  const coordinator = createAisProviderCoordinator({
    providers: {},
    resolveConfig: () => resolveAisProviderConfig({ AIS_PROVIDER: 'invalid' }),
  });
  const snap = coordinator.snapshot();
  assert.equal(snap.status, 'config-error');
  assert.match(snap.error, /Unknown AIS_PROVIDER/);
});
