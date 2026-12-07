const OWNER = 'MeniViner';
const ZONE = 'Asia/Jerusalem';
const COOLDOWN = 3 * 60 * 60 * 1000;
const GRACE = 120 * 60 * 1000;
const TRANSIENT = new Set(['server_error', 'transport', 'TimeoutError', 'ConnectionResetError']);
const BLOCKED = new Set(['rate_limited', 'access_denied', 'circuit_open', 'request_budget', 'byte_budget', 'deadline']);
const ACTIVE = new Set(['queued', 'in_progress', 'waiting', 'pending', 'requested']);
const SHA = /^[a-f0-9]{64}$/;
const CHAIN = /^[a-z0-9_-]+:[a-z0-9_-]+$/;
export const FEEDS = {
  national: { repo: 'mezol-retailer-prices', workflow: 'retailers.yml', slots: ['05:37', '09:46'] },
  ashkelon: { repo: 'mezol-ashkelon-feed', workflow: 'prices.yml', slots: ['09:17'] }
};

const formatter = new Intl.DateTimeFormat('en-CA', {
  timeZone: ZONE, year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
});

function localClock(when) {
  const parts = Object.fromEntries(formatter.formatToParts(new Date(when)).map(p => [p.type, p.value]));
  return [parts.year + parts.month + parts.day, parts.hour + ':' + parts.minute];
}

export function latestSlot(slots, clock) {
  const graceClock = clock - GRACE;
  const [day, at] = localClock(graceClock);
  const today = slots.filter(slot => slot <= at).at(-1);
  if (today) return day + today;
  const [previous] = localClock(graceClock - (12 + Number(at.slice(0, 2))) * 3_600_000);
  return previous + slots.at(-1);
}

function time(value) {
  return typeof value === 'string' && /(?:Z|[+-]\d\d:\d\d)$/.test(value) ? Date.parse(value) : NaN;
}

async function read(fetcher, url, max, clock) {
  const separator = url.includes('?') ? '&' : '?';
  const response = await fetcher(url + separator + 'watch=' + Math.floor(clock / 60_000), {
    redirect: 'error', signal: AbortSignal.timeout(12_000), headers: { 'Cache-Control': 'no-cache' }
  });
  if (!response.ok || !response.body || Number(response.headers.get('content-length')) > max) {
    throw new Error('unavailable_asset');
  }
  const chunks = [];
  let size = 0;
  const stream = response.body.getReader();
  try {
    for (;;) {
      const { value, done } = await stream.read();
      if (done) break;
      size += value.byteLength;
      if (size > max) throw new Error('oversize_asset');
      chunks.push(value);
    }
  } finally {
    await stream.cancel();
  }
  const data = new Uint8Array(size);
  let length = 0;
  for (const chunk of chunks) {
    data.set(chunk, length);
    length += chunk.byteLength;
  }
  return data;
}

function decode(data) {
  return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data));
}

async function checked(data, expected) {
  const actual = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', data)),
    value => value.toString(16).padStart(2, '0')).join('');
  if (expected !== actual) throw new Error('asset_digest_mismatch');
  return decode(data);
}

export async function inspect(feed, fetcher, clock) {
  const { repo, slots } = FEEDS[feed];
  const origin = 'https://meniviner.github.io/' + repo + '/';
  const slot = latestSlot(slots, clock);
  let health, operations, manifest;
  try {
    manifest = decode(await read(fetcher, origin + 'publication.json', 1_000_000, clock));
    if (manifest.schema !== 1 || !SHA.test(manifest.revision) ||
        typeof manifest.run_id !== 'string' || !/^[\w.-]{1,100}$/.test(manifest.run_id) ||
        !SHA.test(manifest.health_sha256) || !SHA.test(manifest.operations_sha256)) {
      throw new Error('invalid_marker');
    }
    [health, operations] = await Promise.all([
      read(fetcher, origin + 'health.json', 6_000_000, clock).then(data => checked(data, manifest.health_sha256)),
      read(fetcher, origin + 'operations.json', 1_000_000, clock).then(data => checked(data, manifest.operations_sha256))
    ]);
    if (operations.run_id !== manifest.run_id || operations.schema !== 1 || health.schema_version !== '1.0.0' ||
        !['healthy', 'degraded', 'failed'].includes(health.status) || health.status !== operations.status ||
        !Number.isFinite(time(health.generated_at)) || time(health.generated_at) > clock + 300_000 ||
        !health.stores || Array.isArray(health.stores) || typeof health.stores !== 'object' ||
        !operations.collectors || Array.isArray(operations.collectors) || typeof operations.collectors !== 'object') {
      throw new Error('invalid_health');
    }
    if (feed === 'ashkelon') {
      const latest = await checked(await read(fetcher, origin + 'latest.json', 10_000, clock),
        manifest.files?.['latest.json']);
      if (latest.sha256 !== manifest.revision) throw new Error('revision_mismatch');
    } else {
      const entries = Object.entries(manifest.indexes ?? {});
      if (!entries.length || entries.some(([chain, sha]) => !CHAIN.test(chain) || !SHA.test(sha))) {
        throw new Error('invalid_index_manifest');
      }
      // Rotate one bounded index check per cron tick. Assembly verifies every shard.
      const [chain, sha] = entries[Math.floor(clock / 60_000) % entries.length];
      await checked(await read(fetcher, origin + chain.replace(':', '-') + '/index.json', 2_000_000, clock), sha);
    }
  } catch {
    return { feed, slot, issues: ['invalid_publication'], recovery: null };
  }
  const issues = [];
  const full = time(operations.last_full_started_at);
  if (!Number.isFinite(full) || full > clock + 300_000 || localClock(full).join('') < slot) {
    issues.push('missed_schedule');
  }
  const stores = Object.values(health.stores);
  const stale = stores.filter(store => store?.status === 'stale' ||
    time(store?.source_timestamp) < clock - 48 * 3_600_000).length;
  if (stale) issues.push('stale_stores');
  const fallback = stores.filter(store => ['archive', 'over', 'priceil'].includes(store?.provenance)).length;
  if (stores.length && fallback / stores.length > 0.2) issues.push('excessive_fallback');
  if (!stores.length || health.status === 'failed' ||
      stores.some(store => !store || ['invalid', 'missing', 'unavailable'].includes(store.availability))) {
    issues.push('unusable_prices');
  }
  const failures = Object.entries(operations.collectors)
    .filter(([, value]) => value && ['failed', 'degraded'].includes(value.status));
  if (failures.length) issues.push('collector_failure');
  const errorsFor = (value) => value.errors ?? value.attempts?.at(-1)?.errors ?? [];
  const targetable = (id) => feed === 'ashkelon' ? ['7290027600007', '7290055700007'].includes(id) : CHAIN.test(id);
  const targeted = failures.filter(([id, value]) => {
    const codes = errorsFor(value);
    return targetable(id) && Array.isArray(codes) &&
      codes.some(code => TRANSIENT.has(code)) && !codes.some(code => BLOCKED.has(code));
  }).map(([id]) => id).sort().slice(0, 6);
  const limited = failures.some(([, value]) => Array.isArray(errorsFor(value)) &&
    errorsFor(value).some(code => BLOCKED.has(code)));
  const recovery = health.status === 'failed' || !stores.length ? null :
    issues.includes('missed_schedule') ? limited ? null : { only: [], slot } :
    targeted.length ? { only: targeted } : null;
  return { feed, slot, run_id: manifest.run_id, issues, stores: stores.length, stale, fallback, recovery };
}

export async function processCheck(result, store, clock, { dispatch, notify } = {}) {
  const signature = result.issues.join(',');
  const decision = await store.transaction(async txn => {
    const previous = await txn.get(result.feed) ?? {};
    const recover = Boolean(dispatch && result.recovery && (!previous.dispatchSlot || previous.dispatchSlot < result.slot)
      && (!previous.dispatchAt || clock - previous.dispatchAt >= COOLDOWN));
    const announce = (previous.signature ?? '') !== signature;
    if (recover || announce) {
      await txn.put(result.feed, {
        signature,
        dispatchSlot: recover ? result.slot : previous.dispatchSlot ?? null,
        dispatchAt: recover ? clock : previous.dispatchAt ?? null
      });
    }
    return { recover, announce };
  });
  // Reserve durably before calling GitHub. Ambiguous responses consume the slot.
  const outcome = decision.recover ? await dispatch(result).catch(() => 'dispatch_unconfirmed') : 'no_dispatch';
  if (notify && (decision.announce || decision.recover)) await notify({ ...result, outcome });
  return outcome;
}

export async function dispatchGithub(result, env, fetcher = fetch) {
  const { repo, workflow } = FEEDS[result.feed];
  const token = result.feed === 'national' ? env.NATIONAL_ACTIONS_TOKEN : env.ASHKELON_ACTIONS_TOKEN;
  if (env.RECOVERY_ENABLED !== 'true' || !token) return 'dispatch_disabled';
  const uri = 'https://api.github.com/repos/' + OWNER + '/' + repo + '/actions/workflows/' + workflow;
  const headers = { Authorization: 'Bearer ' + token, Accept: 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2026-03-10', 'User-Agent': 'MeZol-watchdog' };
  const active = await fetcher(uri + '/runs?per_page=20', {
    headers, redirect: 'error', signal: AbortSignal.timeout(12_000)
  });
  if (!active.ok) return 'actions_unavailable';
  if ((await active.json()).workflow_runs.some(run => ACTIVE.has(run.status))) return 'run_already_active';
  const { only, slot } = result.recovery;
  const inputs = { mode: 'publish', only: only.join(',') };
  if (slot) inputs.slot = slot;
  const response = await fetcher(uri + '/dispatches', {
    method: 'POST', headers: { ...headers, 'Content-Type': 'application/json' },
    body: JSON.stringify({ ref: 'main', inputs }),
    redirect: 'error', signal: AbortSignal.timeout(12_000)
  });
  return response.ok ? 'dispatch_accepted' : 'dispatch_rejected';
}

export class WatchdogState {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    const { feed, clock } = await request.json();
    if (!Object.hasOwn(FEEDS, feed) || !Number.isFinite(clock)) return new Response(null, { status: 400 });
    const result = await inspect(feed, fetch, clock);
    const enabled = this.env.RECOVERY_ENABLED === 'true' &&
      (feed === 'national' ? this.env.NATIONAL_ACTIONS_TOKEN : this.env.ASHKELON_ACTIONS_TOKEN);
    const outcome = await processCheck(result, this.ctx.storage, clock, {
      dispatch: enabled ? row => dispatchGithub(row, this.env) : undefined,
      notify: detail => console.log(JSON.stringify(detail))
    });
    return Response.json({ ...result, outcome });
  }
}

export default {
  async scheduled(controller, env) {
    await Promise.all(Object.keys(FEEDS).map(async feed => {
      const state = env.WATCHDOG_STATE.get(env.WATCHDOG_STATE.idFromName(feed));
      const response = await state.fetch('https://watchdog.internal/check', {
        method: 'POST', body: JSON.stringify({ feed, clock: controller.scheduledTime })
      });
      if (!response.ok) throw new Error('Watchdog state check failed');
      await response.json();
    }));
  }
};
