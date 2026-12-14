'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { DatabaseSync } = require('node:sqlite');
const {
  createHub,
  DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS,
  resolveEmbeddedHubPersistIntervalMs
} = require('../../src/electron/embeddedHub');

function host(context) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-embedded-hub-'));
  const dataFile = path.join(dir, 'hub-devices.json');
  const hubs = [];
  context.after(async () => {
    await Promise.allSettled(hubs.map(hub => hub.stop()));
    fs.rmSync(dir, { recursive: true });
  });
  function open(extra = {}) {
    const hub = createHub({ port: 0, deployment: 'app', dataFile, syncSessionTitles: true, ...extra });
    hubs.push(hub);
    return hub;
  }
  return { open, dataFile };
}

test('embedded worker shares live HTTP, title consent, fixed ranges and persisted state with the app', async context => {
  const { open, dataFile } = host(context);
  fs.writeFileSync(dataFile, JSON.stringify({ version: 1, devices: {} }));
  const hub = open();
  const port = await hub.start();
  const events = [];
  const unsubscribe = hub.onStats((stats, reason) => events.push({ stats, reason }));
  const policy = await hub.setSyncTitlePolicy('local', true);
  const window = { start: '2026-11-19', end: '2026-11-25' };
  const period = { totalTokens: 7, sessions: {
    'codex:test': { client: 'codex', sessionId: 'test', totalTokens: 7, title: 'Visible title' }
  } };
  const summary = {
    deviceId: 'local', updatedAt: '2026-11-25T01:00:00.000Z',
    periodWindows: { today: { key: window.end, endsAt: '2026-11-26T00:00:00.000Z' }, timeZone: 'UTC' },
    today: period, month: period, allTime: period,
    nativeRanges: { last7: period }, nativeRangeWindows: { last7: window }
  };
  await hub.ingest({ summary, options: { syncSessionTitles: true, sessionTitleSyncGeneration: policy.generation } });
  assert.ok(events.some(event => event.reason === 'ingest'));
  const revision = (await hub.getStats()).fixedRangeRevisions.local;
  assert.ok(revision);
  assert.equal((await hub.readFixedRange('local', 'last7', window, revision)).sessions['codex:test'].title, 'Visible title');
  const result = await fetch('http://127.0.0.1:' + port + '/api/ingest', {
    method: 'POST', body: JSON.stringify({ deviceId: 'remote', today: { totalTokens: 3 } })
  });
  assert.equal(result.status, 200);
  assert.equal((await hub.getDevices()).length, 2);
  const current = await hub.setSubscriptions([], '');
  await assert.rejects(hub.setSubscriptions([], ''), error =>
    error.code === 'stale_write' && error.current.updatedAt === current.updatedAt);
  unsubscribe();
  await hub.stop();
  assert.ok(fs.existsSync(path.join(path.dirname(dataFile), 'hub-devices.sqlite')));
  const reopened = open();
  await reopened.start();
  assert.equal((await reopened.getStats()).fixedRangeRevisions.local, revision);
  assert.equal((await reopened.readFixedRange('local', 'last7', window, revision)).totalTokens, 7);
  await reopened.setSyncTitlePolicy('local', false);
  assert.equal(await reopened.readFixedRange('local', 'last7', window, revision), null);
  assert.equal((await reopened.getDevices())[0].periods.today.sessions['codex:test'].title, undefined);
});

test('embedded worker reports corrupt legacy data instead of starting a blank host', async context => {
  const { open, dataFile } = host(context);
  fs.writeFileSync(dataFile, '{');
  await assert.rejects(open().start(), /JSON/);
  assert.equal(fs.readFileSync(dataFile, 'utf8'), '{');
});

test('resolveEmbeddedHubPersistIntervalMs defaults to 30s and respects valid overrides', () => {
  assert.equal(DEFAULT_EMBEDDED_HUB_PERSIST_INTERVAL_MS, 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, undefined), 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, ''), 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, '   '), 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, '0'), 0);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, '60000'), 60_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(0, '60000'), 0);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(15_000, '60000'), 15_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, '-1'), 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, 'abc'), 30_000);
  assert.equal(resolveEmbeddedHubPersistIntervalMs(undefined, '2147483648'), 30_000);
});

test('embedded worker batches ingest and fixed-range commits and flushes synchronously on flushSync', async context => {
  const { open, dataFile } = host(context);
  const sqliteFile = path.join(path.dirname(dataFile), 'hub-devices.sqlite');
  const hub = open({ persistIntervalMs: 60_000 });
  await hub.start();

  const readRevision = () => {
    const db = new DatabaseSync(sqliteFile, { readOnly: true });
    try { return db.prepare('SELECT revision FROM hub_metadata').get().revision; }
    finally { db.close(); }
  };

  const initialRevision = readRevision();
  const window = { start: '2026-11-19', end: '2026-11-25' };
  const period = { totalTokens: 42, sessions: { 'codex:s1': { client: 'codex', sessionId: 's1', totalTokens: 42 } } };
  const summary = {
    deviceId: 'local', updatedAt: '2026-11-25T02:00:00.000Z',
    periodWindows: { today: { key: window.end, endsAt: '2026-11-26T00:00:00.000Z' }, timeZone: 'UTC' },
    today: period, month: period, allTime: period,
    nativeRanges: { last7: period }, nativeRangeWindows: { last7: window }
  };

  await hub.ingest({ summary, options: { syncSessionTitles: false } });
  // Live state updates immediately, while SQLite persistence stays batched.
  assert.equal((await hub.getDevices())[0].periods.today.totalTokens, 42);
  const revision = (await hub.getStats()).fixedRangeRevisions.local;
  assert.ok(revision);
  assert.equal(readRevision(), initialRevision);

  // Bounded synchronous flush commits both ingest + fixed-range updates in a single SQLite revision.
  assert.equal(hub.flushSync(), true);
  assert.equal(readRevision(), initialRevision + 1);

  await hub.stop();
  const reopened = open({ persistIntervalMs: 60_000 });
  await reopened.start();
  assert.equal((await reopened.getDevices())[0].periods.today.totalTokens, 42);
  assert.equal((await reopened.readFixedRange('local', 'last7', window, revision)).totalTokens, 42);
});
