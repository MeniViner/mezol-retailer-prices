import { DurableObject } from 'cloudflare:workers';
import { boundedBody, regionalRelease, regionalRoute, releaseResponse as response } from './regional-gate.mjs';

const digest = /^[a-f0-9]{64}$/;
const maxArchive = 16_000_000;

function authenticated(request, secret) {
  const supplied = request.headers.get('authorization');
  if (!digest.test(secret || '') || !/^Bearer [a-f0-9]{64}$/.test(supplied || '')) return false;
  const bytes = new TextEncoder();
  return crypto.subtle.timingSafeEqual(bytes.encode(supplied), bytes.encode('Bearer ' + secret));
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (request.method === 'GET' && path === '/healthz') return response(200, 'ok');
    const regional = regionalRoute(request.method, path);
    if (regional) {
      const allowed = (regional.reader && authenticated(request, env.RELEASE_READER_KEY)) ||
        (regional.publisher && authenticated(request, env.RELEASE_PUBLISHER_KEY));
      if (!allowed) return response(403);
      if (env.RELEASE_GATE !== 'open') return response(503);
      return env.GATE.getByName('retailer-serving-v2').fetch(request);
    }
    const method = request.method + ' ' + path;
    const read = method === 'GET /v1/release';
    if (!read && !['PUT /v1/release', 'POST /v1/rollback', 'GET /v1/status'].includes(method)) return response(404);
    const allowed = authenticated(request, env.RELEASE_PUBLISHER_KEY) ||
      (read && authenticated(request, env.RELEASE_READER_KEY));
    if (!allowed) return response(403);
    if (env.RELEASE_GATE !== 'open') return response(503);
    return env.GATE.getByName('retailer-serving-v1').fetch(request);
  },
};

export class ReleaseGate extends DurableObject {
  async fetch(request) {
    // The pointer and limits live outside the containers. Keep the write lock
    // through the R2 checksum check and the single pointer update.
    return this.ctx.blockConcurrencyWhile(async () => {
      const regional = regionalRoute(request.method, new URL(request.url).pathname);
      if (regional) return regionalRelease(request, regional, this.ctx.storage, this.env.RELEASES);
      const now = Math.floor(Date.now() / 86_400_000);
      const daily = await this.ctx.storage.get('daily');
      const counts = daily?.day === now ? daily : { day: now, reads: 0, writes: 0 };
      const state = await this.ctx.storage.get('release') || { current: null, previous: null };
      if (request.method === 'GET' && new URL(request.url).pathname === '/v1/status') {
        return response(200, JSON.stringify({ ...state, ...counts, maxArchive, slots: 3 }),
          { 'content-type': 'application/json' });
      }
      const current = state.current;
      const currentTag = current ? '"' + current.id + '"' : '"empty"';
      if (request.method === 'GET') {
        if (!current) return response(404);
        if (request.headers.get('if-none-match') === currentTag) return response(304, null, { etag: currentTag });
        if (counts.reads >= 64) return response(429, null, { 'retry-after': '3600' });
        await this.ctx.storage.put('daily', { ...counts, reads: counts.reads + 1 });
        const object = await this.env.RELEASES.get('slots/' + current.slot);
        if (!object || object.customMetadata?.id !== current.id || object.size !== current.bytes) return response(503);
        return response(200, object.body, {
          etag: currentTag, 'content-type': 'application/zip', 'content-length': String(current.bytes),
        });
      }
      if (request.headers.get('if-match') !== currentTag) return response(412);
      if (request.method === 'POST') {
        if (!state.previous) return response(409);
        if (counts.reads >= 64) return response(429, null, { 'retry-after': '3600' });
        await this.ctx.storage.put('daily', { ...counts, reads: counts.reads + 1 });
        const candidate = await this.env.RELEASES.head('slots/' + state.previous.slot);
        if (candidate?.customMetadata?.id !== state.previous.id || candidate?.size !== state.previous.bytes)
          return response(503);
        await this.ctx.storage.put('release', { current: state.previous, previous: current });
        return response(204);
      }
      const id = request.headers.get('x-release-sha256');
      const source = request.headers.get('x-source-version');
      const bytes = Number(request.headers.get('content-length'));
      if (!digest.test(id || '') || !digest.test(source || '') || !Number.isSafeInteger(bytes) ||
          bytes <= 0 || bytes > maxArchive || !request.body) return response(400);
      if (current?.id === id || current?.source === source) return response(204);
      if (counts.writes >= 4) return response(429, null, { 'retry-after': '3600' });
      const slot = [0, 1, 2].find(value => value !== current?.slot && value !== state.previous?.slot);
      await this.ctx.storage.put('daily', { ...counts, writes: counts.writes + 1 });
      try {
        const buffer = await boundedBody(request, bytes);
        if (!buffer) return response(422);
        const object = await this.env.RELEASES.put('slots/' + slot, buffer, {
          sha256: id, customMetadata: { id },
        });
        if (object.size !== bytes || object.storageClass !== 'Standard') return response(422);
      } catch {
        return response(422);
      }
      await this.ctx.storage.put('release', { current: { id, source, bytes, slot }, previous: current });
      return response(201, null, { etag: '"' + id + '"' });
    });
  }
}
