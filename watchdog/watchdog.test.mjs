import { createHash } from 'node:crypto';
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { dispatchGithub, inspect, latestSlot, processCheck } from './worker.mjs';

const clock = Date.parse('2026-12-07T11:00:00Z');
const sha = data => createHash('sha256').update(data).digest('hex');
const date = '2026-12-07T08:00:00Z';

function assets(overrides = {}) {
  const index = JSON.stringify({ stores: { 'kt:kt|1|1': {} } });
  const health = JSON.stringify({
    schema_version: '1.0.0', generated_at: date, status: 'degraded',
    stores: { one: { availability: 'verified', status: 'fresh', source_timestamp: '2026-12-04T10:00:00Z', provenance: 'archive' } }
  });
  const operations = JSON.stringify({
    schema: 1, run_id: 'one', status: 'degraded', last_full_started_at: '2026-12-06T08:00:00Z',
    collectors: { 'kt:kt': { status: 'degraded', attempts: [{ errors: ['transport'] }] } },
    ...overrides
  });
  const manifest = JSON.stringify({ schema: 1, run_id: 'one', revision: 'a'.repeat(64),
    health_sha256: sha(health), operations_sha256: sha(operations), indexes: { 'kt:kt': sha(index) } });
  const lookup = { 'health.json': health, 'operations.json': operations, 'publication.json': manifest, 'index.json': index };
  return async url => {
    const asset = lookup[new URL(url).pathname.split('/').at(-1)];
    return new Response(asset, { status: asset ? 200 : 404 });
  };
}

function ledger() {
  const values = new Map();
  let tail = Promise.resolve();
  return { transaction(fn) {
    const txn = tail.then(() => fn({
      get(key) { return values.get(key); },
      put(key, value) { values.set(key, value); }
    }));
    tail = txn.catch(() => {});
    return txn;
  } };
}

test('expected slots use Israel local time in winter and summer, with grace', () => {
  const slots = ['05:37', '09:46'];
  assert.equal(latestSlot(slots, Date.parse('2026-12-07T09:45:00Z')), '2026120705:37');
  assert.equal(latestSlot(slots, Date.parse('2026-12-07T09:46:00Z')), '2026120709:46');
  assert.equal(latestSlot(slots, Date.parse('2026-06-07T08:46:00Z')), '2026060709:46');
  assert.equal(latestSlot(slots, Date.parse('2026-12-07T00:15:00Z')), '2026120609:46');
});

test('missed slot, freshly aged stores, fallback and collector failure are separate', async () => {
  const result = await inspect('national', assets(), clock);
  assert.deepEqual(result.issues, ['missed_schedule', 'stale_stores', 'excessive_fallback', 'collector_failure']);
  assert.equal(result.fallback, 1);
  assert.deepEqual(result.recovery, { only: [], slot: '2026120709:46' });
});

test('valid recent data recovers only transient collector errors', async () => {
  const good = await inspect('national', assets({
    last_full_started_at: date,
    collectors: {
      'kt:kt': { status: 'degraded', attempts: [{ errors: ['transport'] }] },
      'wolt:wolt': { status: 'failed', attempts: [{ errors: ['transport', 'rate_limited'] }] }
    } }), clock);
  assert.deepEqual(good.recovery, { only: ['kt:kt'] });
  assert(!good.issues.includes('missed_schedule'));
  const limited = await inspect('national', assets({
    collectors: { 'wolt:wolt': { status: 'failed', attempts: [{ errors: ['rate_limited'] }] } }
  }), clock);
  assert.equal(limited.recovery, null);
});

test('corrupt or missing publication never dispatches', async () => {
  const existing = assets();
  for (const asset of ['health.json', 'index.json', 'publication.json']) {
    const fetcher = async url => url.includes(asset) ? new Response('{}') : existing(url);
    const result = await inspect('national', fetcher, clock);
    assert.deepEqual(result.issues, ['invalid_publication']);
    assert.equal(result.recovery, null);
  }
});

test('Ashkelon verifies the independently visible latest pointer', async () => {
  const latest = JSON.stringify({ sha256: 'a'.repeat(64) });
  const existing = assets();
  const fetcher = async url => {
    if (url.includes('publication.json')) {
      const marker = await (await existing(url)).json();
      return Response.json({ ...marker, files: { 'latest.json': sha(latest) } });
    }
    if (url.includes('latest.json')) return new Response(latest);
    return existing(url);
  };
  const result = await inspect('ashkelon', fetcher, clock);
  assert(!result.issues.includes('invalid_publication'));
});

test('concurrent duplicate Cron events reserve once, including a lost dispatch reply', async () => {
  const result = await inspect('national', assets(), clock);
  let dispatched = 0;
  const notices = [];
  const hooks = { dispatch: async () => { dispatched++; throw new Error('lost response'); },
    notify: async detail => { notices.push(detail.outcome); } };
  const store = ledger();
  const outcomes = await Promise.all(Array.from({ length: 10 }, () => processCheck(result, store, clock, hooks)));
  assert.equal(dispatched, 1);
  assert.deepEqual(notices, ['dispatch_unconfirmed']);
  assert.equal(outcomes.filter(value => value === 'no_dispatch').length, 9);
  const next = { ...result, slot: '2026120805:37' };
  assert.equal(await processCheck(next, store, clock+60_000, hooks), 'no_dispatch');
  assert.equal(await processCheck(next, store, clock+24*3_600_000, hooks), 'dispatch_unconfirmed');
  assert.equal(await processCheck(result, store, clock+48*3_600_000, hooks), 'no_dispatch');
});

test('dispatcher is opt-in, checks active runs and submits only the fixed recovery workflow', async () => {
  const result = { feed: 'ashkelon', recovery: { only: ['7290055700007'] } };
  const calls = [];
  const remote = async (url, request) => {
    calls.push({ url, request });
    return request.method === 'POST' ? new Response(null, { status: 204 }) : Response.json({ workflow_runs: [] });
  };
  const env = { RECOVERY_ENABLED: 'true', ASHKELON_ACTIONS_TOKEN: 'fixture-token' };
  assert.equal(await dispatchGithub(result, {}, remote), 'dispatch_disabled');
  assert.equal(calls.length, 0);
  assert.equal(await dispatchGithub(result, env, async () => Response.json({
    workflow_runs: [{ status: 'queued' }]
  })), 'run_already_active');
  assert.equal(await dispatchGithub(result, env, remote), 'dispatch_accepted');
  assert.equal(calls.length, 2);
  assert.match(calls[1].url, /MeniViner\/mezol-ashkelon-feed\/actions\/workflows\/prices.yml\/dispatches$/);
  assert.deepEqual(JSON.parse(calls[1].request.body), { ref: 'main',
    inputs: { mode: 'publish', only: '7290055700007' } });
});
