'use strict';

const { Worker } = require('node:worker_threads');
const path = require('node:path');

const DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS = 30_000;
const MAX_PERSIST_INTERVAL_MS = 2147483647;
const DEFAULT_FLUSH_SYNC_TIMEOUT_MS = 1500;

function resolveEmbeddedHubPersistIntervalMs(value, envValue = process.env.TOKEN_MONITOR_PERSIST_INTERVAL_MS) {
  const raw = value !== undefined ? value : envValue;
  if (raw === undefined || raw === null || String(raw).trim() === '') {
    return DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS;
  }
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < 0 || parsed > MAX_PERSIST_INTERVAL_MS) {
    return DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS;
  }
  return parsed;
}

function createHub({ onFailure, dataFile: legacyFile, persistIntervalMs, ...options }) {
  const worker = new Worker(require.resolve('./embeddedHubWorker'), {
    workerData: {
      ...options,
      persistIntervalMs: resolveEmbeddedHubPersistIntervalMs(persistIntervalMs),
      dataFile: path.join(path.dirname(legacyFile), 'hub-devices.sqlite'),
      legacyFile
    }
  });
  const pending = new Map();
  const listeners = new Set();
  let sequence = 0;
  let failure;
  let started = false;
  let stopping;

  function fail(error) {
    if (failure) return;
    failure = error;
    for (const request of pending.values()) request.reject(error);
    pending.clear();
    if (started && !stopping) onFailure?.(error);
  }

  worker.once('error', fail);
  worker.once('exit', code => fail(new Error('Hub worker exited (' + code + ')')));
  worker.on('message', ({ id, result, error, stats, reason }) => {
    if (stats) {
      for (const listener of listeners) {
        try { listener(stats, reason); } catch (error) { console.error('[hub] stats listener failed:', error.message); }
      }
      return;
    }
    const request = pending.get(id);
    if (!request) return;
    pending.delete(id);
    if (error) request.reject(Object.assign(new Error(error.message), error));
    else request.resolve(result);
  });

  function call(method, ...args) {
    if (failure || stopping) return Promise.reject(failure || new Error('Hub is stopping'));
    return new Promise((resolve, reject) => {
      const id = ++sequence;
      worker.postMessage({ id, method, args });
      pending.set(id, { resolve, reject });
    });
  }

  const methods = ['getStats', 'getDevices', 'getHistory', 'ingest', 'flush', 'getSubscriptions', 'setSubscriptions',
    'getSyncContent', 'getSyncSettings', 'setSyncSettings', 'setSyncTitlePolicy', 'getProjectPages', 'readFixedRange'];
  function flushSync(timeoutMs = DEFAULT_FLUSH_SYNC_TIMEOUT_MS) {
    if (failure || stopping || !started) return false;
    const done = new SharedArrayBuffer(4);
    worker.postMessage({ method: 'flush', args: [], done });
    return Atomics.wait(new Int32Array(done), 0, 0, timeoutMs) !== 'timed-out';
  }
  return {
    ...Object.fromEntries(methods.map(method => [method, (...args) => call(method, ...args)])),
    flushSync,
    async start() {
      try {
        const port = await call('start');
        if (failure) throw failure;
        started = true;
        return port;
      } catch (error) {
        await worker.terminate();
        throw error;
      }
    },
    onStats(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    stop() {
      listeners.clear();
      return stopping ||= call('stop').finally(() => worker.terminate());
    }
  };
}

module.exports = { createHub, DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS, resolveEmbeddedHubPersistIntervalMs };
