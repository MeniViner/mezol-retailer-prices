import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { regionalRelease, regionalRoute } from './regional-gate.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const tag = id => '"' + id + '"';

function harness() {
  const state = new Map(), objects = new Map();
  const operations = { put: 0, get: 0, head: 0 };
  const storage = {
    get: async key => structuredClone(state.get(key)),
    put: async (key, value) => state.set(key, structuredClone(value)),
  };
  const bucket = {
    async put(path, data, options) {
      operations.put++;
      if (sha(data) !== options.sha256) throw Error('Checksum mismatch');
      const value = { body: data, size: data.length, storageClass: 'Standard', ...options };
      objects.set(path, value);
      return value;
    },
    async get(path) { operations.get++; return objects.get(path); },
    async head(path) { operations.head++; return objects.get(path); },
  };
  async function request(method, path, { body, headers = {} } = {}) {
    const route = regionalRoute(method, path);
    assert.ok(route);
    const request = new Request('https://test.example' + path, {
      method, body, headers: { ...headers, ...(body !== undefined && { 'content-length': Buffer.byteLength(body) }) },
    });
    const result = await regionalRelease(request, route, storage, bucket);
    assert.equal(result.headers.get('cache-control'), 'no-store');
    return result;
  }
  return { request, objects, operations, storage };
}

function manifest(specification) {
  const regions = Object.fromEntries(Object.entries(specification).map(([name, value]) => [name, {
    sha256: sha(value), bytes: Buffer.byteLength(value),
    resolved_stores: 2, unresolved_stores: 0,
    generated_at: '2026-12-09T13:00:00Z', price_baseline_at: '2026-12-09T06:00:00+00:00',
  }]));
  const body = JSON.stringify({ schema: 2, regions }, null, 2);
  return { id: sha(body), body, specification };
}

async function begin(request, release, expected) {
  const result = await request('PUT', '/v2/staging', { body: release.body, headers: { 'if-match': tag(expected) } });
  assert.equal(result.status, 200);
  const stage = await result.json();
  assert.equal(stage.id, release.id);
  return stage.missing;
}

async function upload(request, release, name, body = release.specification[name]) {
  return request('PUT', '/v2/staging/' + release.id + '/' + name, { body });
}

test('verifies uploads, publishes atomically, deduplicates partitions and swaps both slots', async () => {
  const { request, operations } = harness();
  const old = manifest({ ashkelon: 'old!', ness: 'stable' });
  const next = manifest({ ashkelon: 'new!', ness: 'stable' });

  assert.equal((await request('GET', '/v2/manifest')).status, 404);
  assert.deepEqual(await begin(request, old, 'empty'), ['ashkelon', 'ness']);
  assert.equal((await request('POST', '/v2/commit/' + old.id)).status, 409);
  assert.equal((await upload(request, old, 'ashkelon', 'bad!')).status, 422);
  assert.equal((await upload(request, old, 'ashkelon')).status, 204);
  assert.deepEqual(await begin(request, old, 'empty'), ['ness']);
  assert.equal((await upload(request, old, 'ness')).status, 204);
  assert.equal((await request('POST', '/v2/commit/' + old.id)).status, 201);
  assert.equal((await request('POST', '/v2/commit/' + old.id)).status, 204);
  assert.deepEqual(await begin(request, next, old.id), ['ashkelon']);
  assert.equal((await request('PUT', '/v2/staging', {
    body: next.body, headers: { 'if-match': tag('empty') },
  })).status, 412);
  assert.equal((await upload(request, next, 'ashkelon')).status, 204);
  assert.equal((await request('GET', '/v2/manifest')).headers.get('etag'), tag(old.id));
  assert.equal((await request('POST', '/v2/commit/' + next.id)).status, 201);
  assert.equal(operations.put, 4);
  const active = await request('GET', '/v2/manifest');
  assert.equal(active.headers.get('etag'), tag(next.id));
  assert.equal(await active.text(), next.body);
  assert.equal((await request('GET', '/v2/manifest', { headers: { 'if-none-match': tag(next.id) } })).status, 304);
  assert.equal(operations.get, 0);

  const previous = await request('GET', '/v2/region/' + old.id + '/ashkelon');
  assert.equal(await previous.text(), 'old!');
  assert.equal(previous.headers.get('etag'), tag(sha('old!')));
  assert.equal((await request('POST', '/v2/rollback', { headers: { 'if-match': tag(old.id) } })).status, 412);
  assert.equal((await request('POST', '/v2/rollback', { headers: { 'if-match': tag(next.id) } })).status, 204);
  assert.equal((await request('GET', '/v2/manifest')).headers.get('etag'), tag(old.id));
});

test('an incomplete or corrupt candidate leaves the last release queryable', async () => {
  const { request, objects } = harness();
  const old = manifest({ ashkelon: 'old' }), failed = manifest({ ashkelon: 'new' });
  await begin(request, old, 'empty');
  await upload(request, old, 'ashkelon');
  await request('POST', '/v2/commit/' + old.id);
  await begin(request, failed, old.id);
  await upload(request, failed, 'ashkelon');
  objects.delete('regional/slots/1');
  assert.equal((await request('POST', '/v2/commit/' + failed.id)).status, 503);
  assert.equal((await request('GET', '/v2/manifest')).headers.get('etag'), tag(old.id));
  const latest = manifest({ ashkelon: 'another' });
  await begin(request, latest, old.id);
  assert.equal((await upload(request, failed, 'ashkelon')).status, 409);
  assert.equal((await upload(request, latest, 'ashkelon')).status, 204);
  assert.equal((await request('POST', '/v2/commit/' + latest.id)).status, 201);
});

test('caps storage request rates and rejects extra or malformed regional descriptors', async () => {
  const { request, operations, storage } = harness();
  const release = manifest({ ashkelon: 'now' });
  const staged = '/v2/staging';
  await begin(request, release, 'empty');
  const day = Math.floor(Date.now() / 86_400_000);
  await storage.put('regional-daily', { day, reads: 0, writes: 24 });
  assert.equal((await upload(request, release, 'ashkelon')).status, 429);
  assert.equal(operations.put, 0);
  await storage.put('regional-daily', { day: day - 1, reads: 256, writes: 24 });
  assert.equal((await upload(request, release, 'ashkelon')).status, 204);
  await request('POST', '/v2/commit/' + release.id);
  await storage.put('regional-daily', { day, reads: 256, writes: 1 });
  assert.equal((await request('GET', '/v2/region/' + release.id + '/ashkelon')).status, 429);
  assert.equal(operations.get, 0);
  const oversized = manifest(Object.fromEntries('abcdefghi'.split('').map(name => [name, name])));
  assert.equal((await request('PUT', staged, {
    body: oversized.body, headers: { 'if-match': tag(release.id) },
  })).status, 400);
  assert.equal(regionalRoute('GET', '/v2/region/' + release.id + '/%2E%2E'), null);
  assert.equal(regionalRoute('GET', '/v2/status').reader, undefined);
  assert.equal(regionalRoute('PUT', staged).publisher, true);
});

test('a retained checksum cannot be relabelled as a different region or fresher data', async () => {
  const { request } = harness();
  const release = manifest({ ashkelon: 'old' });
  await begin(request, release, 'empty');
  await upload(request, release, 'ashkelon');
  await request('POST', '/v2/commit/' + release.id);
  const moved = manifest({ ness: 'old' });
  assert.equal((await request('PUT', '/v2/staging', {
    body: moved.body, headers: { 'if-match': tag(release.id) },
  })).status, 422);
  assert.equal((await request('PUT', '/v2/staging', {
    body: release.body.replace('06:00:00', '07:00:00'), headers: { 'if-match': tag(release.id) },
  })).status, 422);
  assert.equal((await request('GET', '/v2/manifest')).headers.get('etag'), tag(release.id));
});

test('an independent source can revert without rewinding another source', async () => {
  const { request, operations } = harness();
  const shufersal = 'ashkelon--7290027600007';
  const carrefour = 'ashkelon--7290055700007';
  const first = manifest({ [shufersal]: 's1', [carrefour]: 'c1' });
  await begin(request, first, 'empty');
  await upload(request, first, shufersal);
  await upload(request, first, carrefour);
  await request('POST', '/v2/commit/' + first.id);
  const next = manifest({ [shufersal]: 's2', [carrefour]: 'c2' });
  assert.deepEqual(await begin(request, next, first.id), [shufersal, carrefour]);
  await upload(request, next, shufersal);
  await upload(request, next, carrefour);
  await request('POST', '/v2/commit/' + next.id);

  const lookup = '/v2/manifest/' + first.id;
  assert.equal(regionalRoute('GET', lookup).reader, undefined);
  assert.equal((await request('GET', lookup)).headers.get('etag'), tag(first.id));
  const newest = manifest({ [shufersal]: 's2', [carrefour]: 'c1' });
  assert.deepEqual(await begin(request, newest, next.id), []);
  assert.equal((await request('POST', '/v2/commit/' + newest.id)).status, 201);
  assert.equal(operations.put, 4);
  assert.equal(await (await request('GET', '/v2/region/' + newest.id + '/' + shufersal)).text(), 's2');
  assert.equal(await (await request('GET', '/v2/region/' + newest.id + '/' + carrefour)).text(), 'c1');
  assert.equal((await request('GET', lookup)).status, 404);
});

test('a market cannot publish overlapping legacy and retailer archives', async () => {
  const { request } = harness();
  for (const data of [
    { ashkelon: 'legacy', 'ashkelon--7290055700007': 'source' },
    { 'ashkelon--unrecognized': 'source' },
  ]) {
    const release = manifest(data);
    assert.equal((await request('PUT', '/v2/staging', {
      body: release.body, headers: { 'if-match': tag('empty') },
    })).status, 400);
  }
});
