const digest = /^[a-f0-9]{64}$/;
const region = /^[a-z][a-z0-9-]{0,39}$/;
const partitionId = /^([a-z][a-z0-9]*(?:-[a-z0-9]+)*)--([0-9]{13})(?:-(0|[1-9][0-9]*)-(0|[1-9][0-9]*))?$/;
const iso = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/;
const archives = 8;
const slots = 3 * archives;
const maxArchiveBytes = 24_000_000;
const maxReleaseBytes = 64_000_000;
const maxManifestBytes = 16_384;
const readLimit = 256;
const writeLimit = 24;
const stateKey = 'regional-release';
const budgetKey = 'regional-daily';
const retry = { 'retry-after': '3600' };
const json = { 'content-type': 'application/json; charset=utf-8' };

export function releaseResponse(status, body, headers = {}) {
  return new Response(body, {
    status, headers: { 'cache-control': 'no-store', 'x-content-type-options': 'nosniff', ...headers },
  });
}

export async function boundedBody(request, limit) {
  const size = Number(request.headers.get('content-length'));
  if (!Number.isSafeInteger(size) || size < 1 || size > limit || !request.body) return null;
  const buffer = new Uint8Array(size);
  const stream = request.body.getReader();
  let received = 0;
  for (;;) {
    const { done, value } = await stream.read();
    if (done) return received === size ? buffer : null;
    if (value.length > size - received) {
      await stream.cancel();
      return null;
    }
    buffer.set(value, received);
    received += value.length;
  }
}

const etag = snapshot => '"' + (snapshot?.id ?? 'empty') + '"';
const slotKey = slot => 'regional/slots/' + slot;
const validDate = value => typeof value === 'string' && iso.test(value) && Number.isFinite(Date.parse(value));
const count = (value, minimum, maximum = 8192) => Number.isInteger(value) && value >= minimum && value <= maximum;
const validArchive = value =>
  value && typeof value === 'object' && !Array.isArray(value) && Object.keys(value).length === 6 &&
  digest.test(value.sha256 ?? '') && Number.isInteger(value.bytes) && value.bytes >= 1 &&
  value.bytes <= maxArchiveBytes && count(value.resolved_stores, 1, 64) && count(value.unresolved_stores, 0) &&
  validDate(value.generated_at) && validDate(value.price_baseline_at) &&
  Date.parse(value.price_baseline_at) <= Date.parse(value.generated_at) &&
  // Future descriptors are never eligible; expired retained descriptors
  // stay stageable so partial refresh can report them explicitly, and the
  // reader blocks them by validity window.
  Date.parse(value.generated_at) <= Date.now() + 900_000;

function parseManifest(body) {
  const raw = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(body);
  const doc = JSON.parse(raw);
  if (!doc || doc.schema !== 2 || Object.keys(doc).length !== 2 ||
      !doc.regions || typeof doc.regions !== 'object' || Array.isArray(doc.regions)) return null;
  const entries = Object.entries(doc.regions).sort(([a], [b]) => a.localeCompare(b, 'en'));
  if (!entries.length || entries.length > archives ||
      entries.some(([name, value]) => {
        const partition = partitionId.exec(name);
        return !region.test(name) || !validArchive(value) || (name.includes('--') &&
          (!partition || Object.hasOwn(doc.regions, partition[1]) ||
            (partition[3] && Object.hasOwn(doc.regions, partition[1] + '--' + partition[2]))));
      }) ||
      entries.reduce((sum, [, value]) => sum + value.bytes, 0) > maxReleaseBytes) return null;
  return { raw, entries };
}

const validObject = (object, expected) => object?.customMetadata?.id === expected.sha256 &&
  object.size === expected.bytes && object.storageClass === 'Standard';

function sameDescription(left, right) {
  return ['sha256', 'bytes', 'resolved_stores', 'unresolved_stores', 'generated_at', 'price_baseline_at']
    .every(field => left[field] === right[field]);
}

function archivePlan(entries, current, previous) {
  const retained = [current, previous].flatMap(release => Object.entries(release?.regions ?? {}));
  const digestOwners = new Map();
  for (const [name, part] of [...retained, ...entries]) {
    const prior = digestOwners.get(part.sha256);
    if (prior && (name !== prior.name || !sameDescription(part, prior.part))) return null;
    digestOwners.set(part.sha256, { name, part });
  }
  const available = Array.from({ length: slots }, (_, index) => index)
    .filter(index => !retained.some(([, archive]) => archive.slot === index));
  return Object.fromEntries(entries.map(([name, expected]) => {
    const reusable = retained.find(([scope, item]) => scope === name && item.sha256 === expected.sha256)?.[1];
    return [name, { ...expected, slot: reusable?.slot ?? available.shift(), verified: Boolean(reusable) }];
  }));
}

export function regionalRoute(method, path) {
  if (method === 'GET' && path === '/v2/manifest') return { operation: 'manifest', reader: true, publisher: true };
  if (method === 'GET' && path === '/v2/status') return { operation: 'status', publisher: true };
  if (method === 'PUT' && path === '/v2/staging') return { operation: 'stage', publisher: true };
  if (method === 'POST' && path === '/v2/rollback') return { operation: 'rollback', publisher: true };
  const parts = path.split('/');
  if (parts[1] !== 'v2') return null;
  if (method === 'GET' && parts[2] === 'manifest' && parts.length === 4 && digest.test(parts[3]))
    return { operation: 'retained-manifest', id: parts[3], publisher: true };
  if (method === 'GET' && parts[2] === 'region' && parts.length === 5 &&
      digest.test(parts[3]) && region.test(parts[4])) {
    return { operation: 'download', id: parts[3], region: parts[4], reader: true, publisher: true };
  }
  if (method === 'PUT' && parts[2] === 'staging' && parts.length === 5 &&
      digest.test(parts[3]) && region.test(parts[4])) {
    return { operation: 'upload', id: parts[3], region: parts[4], publisher: true };
  }
  if (method === 'POST' && parts[2] === 'commit' && parts.length === 4 && digest.test(parts[3])) {
    return { operation: 'commit', id: parts[3], publisher: true };
  }
  return null;
}

async function dailyBudget(storage) {
  const day = Math.floor(Date.now() / 86_400_000);
  const existing = await storage.get(budgetKey);
  const usage = existing?.day === day ? existing : { day, reads: 0, writes: 0 };
  return {
    usage,
    async admit(kind, amount = 1) {
      const maximum = kind === 'reads' ? readLimit : writeLimit;
      if (usage[kind] + amount > maximum) return false;
      usage[kind] += amount;
      await storage.put(budgetKey, usage);
      return true;
    },
  };
}

const stageResult = pending => releaseResponse(200, JSON.stringify({
  id: pending.id,
  missing: Object.entries(pending.regions).filter(([, part]) => !part.verified).map(([name]) => name),
}), json);

async function stage(request, state, storage) {
  if (request.headers.get('if-match') !== etag(state.current)) return releaseResponse(412);
  const body = await boundedBody(request, maxManifestBytes);
  if (!body) return releaseResponse(400);
  let manifest;
  try { manifest = parseManifest(body); } catch { return releaseResponse(400); }
  if (!manifest) return releaseResponse(400);
  const id = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', body)),
    byte => byte.toString(16).padStart(2, '0')).join('');
  if (state.current?.id === id) return releaseResponse(200, JSON.stringify({ id, missing: [] }), json);
  if (state.pending?.id === id) return stageResult(state.pending);
  const regions = archivePlan(manifest.entries, state.current, state.previous);
  if (!regions) return releaseResponse(422);
  const pending = { id, raw: manifest.raw, base: etag(state.current), regions };
  await storage.put(stateKey, { ...state, pending });
  return stageResult(pending);
}

async function download(request, routed, state, bucket, budget) {
  const snapshot = [state.current, state.previous].find(release => release?.id === routed.id);
  const part = snapshot && Object.hasOwn(snapshot.regions, routed.region) && snapshot.regions[routed.region];
  if (!part) return releaseResponse(404);
  const tag = '"' + part.sha256 + '"';
  if (request.headers.get('if-none-match') === tag) return releaseResponse(304, null, { etag: tag });
  if (!await budget.admit('reads')) return releaseResponse(429, null, retry);
  const object = await bucket.get(slotKey(part.slot));
  if (!validObject(object, part)) return releaseResponse(503);
  return releaseResponse(200, object.body, {
    etag: tag, 'content-type': 'application/zip', 'content-length': String(part.bytes),
  });
}

async function upload(request, routed, state, storage, bucket, budget) {
  const candidate = state.pending;
  if (candidate?.id !== routed.id || candidate.base !== etag(state.current)) return releaseResponse(409);
  if (!Object.hasOwn(candidate.regions, routed.region)) return releaseResponse(404);
  const part = candidate.regions[routed.region];
  if (part.verified) return releaseResponse(204);
  if (Number(request.headers.get('content-length')) !== part.bytes) return releaseResponse(400);
  const body = await boundedBody(request, part.bytes);
  if (!body) return releaseResponse(422);
  if (!await budget.admit('writes')) return releaseResponse(429, null, retry);
  try {
    const object = await bucket.put(slotKey(part.slot), body, {
      sha256: part.sha256, customMetadata: { id: part.sha256 },
    });
    if (!validObject(object, part)) return releaseResponse(422);
  } catch {
    return releaseResponse(422);
  }
  part.verified = true;
  await storage.put(stateKey, state);
  return releaseResponse(204);
}

async function confirm(release, bucket, budget) {
  const parts = Object.values(release.regions);
  if (!await budget.admit('reads', parts.length)) return releaseResponse(429, null, retry);
  for (let offset = 0; offset < parts.length; offset += 4) {
    const batch = parts.slice(offset, offset + 4);
    const heads = await Promise.all(batch.map(part => bucket.head(slotKey(part.slot))));
    if (heads.some((result, index) => !validObject(result, batch[index]))) return releaseResponse(503);
  }
  return null;
}

function manifestResponse(snapshot, request) {
  if (!snapshot) return releaseResponse(404);
  if (request.headers.get('if-none-match') === etag(snapshot))
    return releaseResponse(304, null, { etag: etag(snapshot) });
  return releaseResponse(200, snapshot.raw, {
    ...json, etag: etag(snapshot),
    'content-length': String(new TextEncoder().encode(snapshot.raw).byteLength),
  });
}

export async function regionalRelease(request, routed, storage, bucket) {
  const state = await storage.get(stateKey) ?? { current: null, previous: null, pending: null };
  const { current, previous, pending } = state;
  const budget = await dailyBudget(storage);
  switch (routed.operation) {
    case 'manifest':
      return manifestResponse(current, request);
    case 'retained-manifest':
      return manifestResponse([current, previous].find(item => item?.id === routed.id), request);
    case 'status':
      return releaseResponse(200, JSON.stringify({
        current: current?.id ?? null, previous: previous?.id ?? null, pending: pending?.id ?? null,
        usage: budget.usage, limits: { slots, readLimit, writeLimit, maxReleaseBytes, maxArchiveBytes },
      }), json);
    case 'stage':
      return stage(request, state, storage);
    case 'download':
      return download(request, routed, state, bucket, budget);
    case 'upload':
      return upload(request, routed, state, storage, bucket, budget);
    case 'commit': {
      if (current?.id === routed.id) return releaseResponse(204);
      if (pending?.id !== routed.id || pending.base !== etag(current) ||
          Object.values(pending.regions).some(part => !part.verified)) return releaseResponse(409);
      const error = await confirm(pending, bucket, budget);
      if (error) return error;
      const { id, raw, regions } = pending;
      await storage.put(stateKey, { current: { id, raw, regions }, previous: current, pending: null });
      return releaseResponse(201, null, { etag: etag(pending) });
    }
    case 'rollback': {
      if (request.headers.get('if-match') !== etag(current)) return releaseResponse(412);
      if (!previous) return releaseResponse(409);
      const error = await confirm(previous, bucket, budget);
      if (error) return error;
      await storage.put(stateKey, { current: previous, previous: current, pending: null });
      return releaseResponse(204);
    }
  }
  return releaseResponse(404);
}
