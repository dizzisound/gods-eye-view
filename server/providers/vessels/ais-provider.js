/**
 * AIS provider selection (`AIS_PROVIDER`) and cascading fallback coordinator.
 *
 * Supported providers in default cascade order:
 *   1. `openwaters` — OpenWaters AIS (anonymous or token-authenticated)
 *   2. `digitraffic` — Fintraffic Digitraffic (keyless Finnish/Baltic AIS)
 *   3. `aisstream` — AISStream.io (legacy, requires `AISSTREAM_API_KEY`)
 */

export const AIS_PROVIDERS = Object.freeze([
  'openwaters',
  'digitraffic',
  'aisstream',
]);

export const AIS_PROVIDER_LABELS = Object.freeze({
  openwaters: 'OpenWaters',
  digitraffic: 'Digitraffic',
  aisstream: 'AISStream',
});

/** Statuses that trigger cascading fallback in `auto` mode when no rows are cached. */
const CASCADE_FALLBACK_STATUSES = new Set([
  'config-error',
  'auth-failed',
  'down',
  'missing-key',
  'unsupported',
  'error',
]);

/** Cooldown before retrying an earlier cascade candidate once exhausted. */
const DEFAULT_PRIMARY_RETRY_MS = 10 * 60 * 1000;

/**
 * Resolve `AIS_PROVIDER` from environment variables.
 *
 * @param {Record<string, string|undefined>} [env]
 * @returns {{mode: 'auto'|'explicit'|'invalid', provider: string|null,
 *   candidates: string[], invalid: string|null}}
 */
export function resolveAisProviderConfig(env = process.env) {
  const raw = String(env.AIS_PROVIDER ?? '').trim();
  if (!raw || raw.toLowerCase() === 'auto') {
    if (
      String(env.AISSTREAM_URL ?? '').trim() &&
      !String(env.OPENWATERS_WS_URL ?? '').trim() &&
      !String(env.OPENWATERS_REST_URL ?? '').trim()
    ) {
      return {
        mode: 'auto',
        provider: 'aisstream',
        candidates: ['aisstream'],
        invalid: null,
      };
    }
    const candidates = ['openwaters', 'digitraffic'];
    if (String(env.AISSTREAM_API_KEY ?? '').trim()) {
      candidates.push('aisstream');
    }
    return {
      mode: 'auto',
      provider: candidates[0],
      candidates,
      invalid: null,
    };
  }
  const normalized = raw.toLowerCase();
  if (AIS_PROVIDERS.includes(normalized)) {
    return {
      mode: 'explicit',
      provider: normalized,
      candidates: [normalized],
      invalid: null,
    };
  }
  return {
    mode: 'invalid',
    provider: null,
    candidates: [],
    invalid: raw,
  };
}

/**
 * Create a coordinator that drives the active AIS provider and cascades
 * through `candidates` in `auto` mode when a provider enters a terminal
 * failure state.
 *
 * @param {Object} options
 * @param {Record<string, Object>} options.providers Map of provider id -> provider handle
 * @param {() => ReturnType<typeof resolveAisProviderConfig>} [options.resolveConfig]
 * @param {() => number} [options.hasUsableRows]
 * @param {(from: string|null, to: string|null) => void} [options.onSwitch]
 * @param {() => number} [options.now]
 * @param {number} [options.primaryRetryMs]
 */
export function createAisProviderCoordinator({
  providers,
  resolveConfig = () => resolveAisProviderConfig(process.env),
  hasUsableRows = () => false,
  onSwitch = () => {},
  now = () => Date.now(),
  primaryRetryMs = DEFAULT_PRIMARY_RETRY_MS,
} = {}) {
  let configSignature = '';
  let currentConfig = resolveConfig();
  let candidateIndex = 0;
  let activeId = currentConfig.candidates[0] ?? null;
  let lastFallbackAt = 0;

  function syncConfig() {
    const next = resolveConfig();
    const nextSignature = `${next.mode}:${next.candidates.join(',')}:${next.invalid ?? ''}`;
    if (nextSignature !== configSignature) {
      const prevActive = activeId;
      configSignature = nextSignature;
      currentConfig = next;
      candidateIndex = 0;
      activeId = next.candidates[0] ?? null;
      lastFallbackAt = 0;
      if (prevActive && prevActive !== activeId) {
        providers[prevActive]?.dispose?.();
        onSwitch(prevActive, activeId);
      }
    }
    return currentConfig;
  }

  function ensure(context = {}) {
    const config = syncConfig();
    if (config.mode === 'invalid' || !activeId) return;

    const active = providers[activeId];
    active?.ensure?.(context);

    if (config.mode !== 'auto' || config.candidates.length <= 1) return;

    const snap = active?.snapshot?.();
    const shouldFallback =
      snap && CASCADE_FALLBACK_STATUSES.has(snap.status) && !hasUsableRows();

    if (shouldFallback && candidateIndex < config.candidates.length - 1) {
      const prev = activeId;
      active?.dispose?.();
      candidateIndex += 1;
      activeId = config.candidates[candidateIndex];
      lastFallbackAt = now();
      onSwitch(prev, activeId);
      providers[activeId]?.ensure?.(context);
      return;
    }

    // Periodically probe the primary candidate again if we fell back.
    if (
      candidateIndex > 0 &&
      lastFallbackAt > 0 &&
      now() - lastFallbackAt >= primaryRetryMs
    ) {
      const prev = activeId;
      active?.dispose?.();
      candidateIndex = 0;
      activeId = config.candidates[0];
      lastFallbackAt = 0;
      onSwitch(prev, activeId);
      providers[activeId]?.ensure?.(context);
    }
  }

  function snapshot() {
    const config = syncConfig();
    if (config.mode === 'invalid') {
      return {
        provider: null,
        source: 'AIS',
        status: 'config-error',
        error: `Unknown AIS_PROVIDER "${config.invalid}" (expected auto, openwaters, digitraffic, or aisstream)`,
        lastMessageAt: null,
        silentForMs: null,
        reconnectAttempt: 0,
        nextAttemptAt: null,
        watchdog: 'off',
        staleAfterMs: null,
        worldwide: false,
        subscribedAt: null,
        configured: false,
      };
    }
    const active = activeId ? providers[activeId] : null;
    const snap = active?.snapshot?.() ?? {
      status: 'idle',
      error: null,
      lastMessageAt: null,
      silentForMs: null,
      reconnectAttempt: 0,
      nextAttemptAt: null,
      watchdog: 'off',
      staleAfterMs: null,
    };
    return {
      ...snap,
      provider: activeId,
      source: AIS_PROVIDER_LABELS[activeId] || 'AIS',
    };
  }

  function dispose() {
    for (const provider of Object.values(providers)) {
      provider?.dispose?.();
    }
    configSignature = '';
    candidateIndex = 0;
    lastFallbackAt = 0;
  }

  return {
    ensure,
    snapshot,
    dispose,
    activeProviderId: () => {
      syncConfig();
      return activeId;
    },
    activeSourceLabel: () => {
      syncConfig();
      return activeId ? AIS_PROVIDER_LABELS[activeId] || 'AIS' : 'AIS';
    },
    readLayerCount: () => {
      syncConfig();
      return activeId
        ? (providers[activeId]?.readLayerCount?.() ?? null)
        : null;
    },
  };
}
