"""Durable slot journal, local-only publication and compact operating metrics."""
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import math
import os
from pathlib import Path
import resource
import shutil
import sys
from tempfile import NamedTemporaryFile
from time import monotonic, perf_counter, process_time

from audit import stamp, strict_json
from observation_bridge import digest
from audit_collect import encoded
from object_storage.__main__ import repository
from object_storage.backends import Conflict, StorageError
from object_storage.budget import BudgetExceeded, Disabled

from .collector import Rejected, SlotBudget, capture
from .pipeline import METADATA, elapsed, instant_from_text, prepare, verify_bootstrap
from .plan import BARCODE, CANONICAL, QUANTITY, instant, iso

EXECUTOR = 'pilot-executor-v1'
STORAGE_LIMITS = dict(storage_bytes=250_000_000, class_a=50_000, class_b=200_000, serving_reads=10_000)
PENDING = {'running', 'prepared'}


def clock_now():
    return datetime.now(timezone.utc)


def read(path):
    return strict_json(path.read_bytes())


def save(path, value):
    # The slot file and D's active pointer are reconciled after a crash instead
    # of assuming two stores can share one filesystem transaction.
    with NamedTemporaryFile(dir=path.parent, prefix='.replace-', delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(encoded(value))
            file.flush()
            os.fsync(file.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


class CheckpointError(RuntimeError):
    """The durable journal could not confirm the current transition."""


@dataclass(frozen=True)
class Paths:
    runtime: Path
    checkpoint: Callable[[dict], None] | None = None

    @property
    def root(self):
        return self.runtime/EXECUTOR

    @property
    def config(self):
        return self.root/'storage.json'

    def receipt(self, slot):
        return self.root/'slots'/f'{slot.id}.json'

    def save_receipt(self, slot, report):
        save(self.receipt(slot), report)
        if self.checkpoint is not None:
            self.checkpoint(report)

    def scratch(self, slot):
        return self.root/'work'/slot.id


@contextmanager
def lease(paths):
    paths.root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (paths.root/'runner.lock').open('a') as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def ensure_plan(paths, plan):
    pinned = paths.root/'plan.json'
    binding = {'plan_sha256': plan.digest, 'baseline_heads': plan.baseline}
    if pinned.exists():
        if read(pinned) != binding:
            raise Rejected('plan_changed')
    else:
        save(pinned, binding)
    for name in ('slots', 'work'):
        (paths.root/name).mkdir(mode=0o700, exist_ok=True)


def load_receipts(paths, plan):
    pinned = paths.root/'plan.json'
    if pinned.exists() and read(pinned)['plan_sha256'] != plan.digest:
        raise Rejected('plan_changed')
    records = {}
    for slot in plan.slots:
        path = paths.receipt(slot)
        if path.exists():
            record = read(path)
            if (any(record.get(k) != v for k, v in slot.fields().items())
                    or record['plan_sha256'] != plan.digest or record['baseline_heads'] != plan.baseline
                    or record.get('run_id') != f'goodpharm-970-{slot.id}'):
                raise Rejected('slot_receipt_binding_mismatch')
            if plan.restart and record.get('implementation_head') != plan.restart['implementation_head']:
                raise Rejected('slot_receipt_binding_mismatch')
            records[slot.id] = record
    return records


def open_repo(paths):
    config = {'backend': 'local', 'runtime_dir': str(paths.root/'object-storage'),
              'namespace': 'shadow-goodpharm-970-v1', 'limits': STORAGE_LIMITS,
              'retention_days': 14, 'orphan_days': 2}
    if paths.config.exists():
        if read(paths.config) != config:
            raise Rejected('storage_config_changed')
    else:
        save(paths.config, config)
    return repository(paths.config, allow_s3=False)


def active_metadata(repo, state, plan):
    if not state['current']:
        return None
    active = repo.open_release(serving=False)
    if active.id != state['current']:
        raise Conflict('Active pointer changed outside the slot runner')
    info = strict_json(repo.read_entry(active, METADATA, serving=False))
    if info['plan_sha256'] != plan.digest or info['canonical_id'] != CANONICAL:
        raise Rejected('active_release_binding_mismatch')
    return info


def freshness(source_at, at):
    if not source_at:
        return 'unknown'
    age = (instant(at)-instant_from_text(source_at)).total_seconds()
    return 'future' if age < -900 else 'fresh' if age <= 86400 else 'aging' if age <= 172800 else 'stale'


def error_code(error):
    if isinstance(error, (Rejected, Disabled, BudgetExceeded)):
        return getattr(error, 'code', type(error).__name__)
    code = getattr(error, 'code', None)
    return code if isinstance(code, str) and code.replace('_', '').isalnum() else type(error).__name__


def base_record(slot, plan, head, clock):
    return {'schema_version': 1, **slot.fields(), 'run_id': f'goodpharm-970-{slot.id}',
            'baseline_heads': plan.baseline, 'implementation_head': head, 'plan_sha256': plan.digest,
            'recorded_at': iso(clock()), 'started_at': None, 'finished_at': None,
            'cohort_size': 1, 'coverage': {'observed_stores': 0, 'fresh_stores': 0},
            'reference': {'barcode': BARCODE, 'quantity': QUANTITY, 'status': 'unverified',
                          'source_price_cents': None, 'served_total_cents': None}}


def metadata(plan, record):
    return {'plan_sha256': plan.digest, 'canonical_id': CANONICAL, 'slot_id': record['slot_id'],
            'run_id': record['run_id'], 'source': record['source'],
            'products': record['coverage']['source_products'], 'reference': record['reference']}


def storage_metrics(repo, snapshot):
    return {'operations': dict(repo.store.attempts),
            'usage_rolling_32_utc_days': repo.store.budget.usage(),
            'payload_bytes': snapshot['payload_bytes'], 'objects': snapshot['objects'],
            'limits': STORAGE_LIMITS, 'previous_release_id': snapshot['state']['previous']}


def finish(paths, slot, report, state, info, clock, *, status, error=None):
    finalized = iso(clock())
    report.update(status=status, finished_at=None if report.get('recovered_at') else finalized,
                  finalized_at=finalized, failure_code=error)
    report['release_id'] = state.get('current')
    report['served'] = None if info is None else {
        **info['source'], 'mode': 'direct' if info['slot_id'] == slot.id else 'retained',
        'freshness': freshness(info['source']['effective_at'], clock()),
        'products': info['products'],
    }
    paths.save_receipt(slot, report)
    if paths.scratch(slot).is_dir():
        shutil.rmtree(paths.scratch(slot))
    return report


def seed(paths, repo, plan, clock):
    """Import the H bootstrap into an empty pilot namespace without mutating H."""
    directory = paths.runtime/'bootstrap'
    if not (directory/'result.json').is_file():
        return None
    result, files, source_at = verify_bootstrap(directory, clock)
    trial = repo.publish(files, expected_current='')
    if trial['release'] != result['release_id']:
        raise Rejected('bootstrap_release_checksum_mismatch')
    source = {'effective_at': iso(source_at), 'fetched_at': result['health']['fetched_at'],
              'filename': result['filename'], 'raw_sha256': result['raw_sha256'],
              'shard_sha256': result['shard_sha256'], 'provenance': 'retailer'}
    info = {'plan_sha256': plan.digest, 'canonical_id': CANONICAL, 'slot_id': None, 'run_id': None,
            'source': source, 'products': result['rows'], 'reference': {'status': 'bootstrap_only'}}
    files[METADATA] = encoded(info)
    return repo.publish(files, apply=True, expected_current='')['release']


def recover(paths, plan, slot, report, clock, opener):
    repo = opener(paths)
    snapshot = repo.status()
    state = snapshot['state']
    if state['owner']:
        # The flock covers every mutating call in this dedicated Local namespace.
        # After taking it, an abandoned synchronous local writer is quiescent.
        repo.recover(state['owner'])
        snapshot = repo.status()
        state = snapshot['state']
    info = active_metadata(repo, state, plan)
    committed = (report['status'] == 'prepared' and report.get('candidate_release_id') == state['current']
                 and info is not None and info['slot_id'] == slot.id and info['run_id'] == report['run_id'])
    report['recovered_at'] = iso(clock())
    report['storage_recovery'] = storage_metrics(repo, snapshot)
    return finish(paths, slot, report, state, info, clock, status=report['candidate_status'] if committed else 'interrupted',
                  error=None if committed else 'interrupted_before_commit')


def run_slot(paths, plan, slot, head, clock, fetch, opener, incremental, history):
    started_at = instant(clock())
    if started_at < slot.start:
        raise Rejected('clock_moved_before_slot')
    if started_at >= slot.deadline:
        return record_miss(paths, slot, plan, head, clock)
    starting_cpu = process_time()
    started = perf_counter()
    report = base_record(slot, plan, head, clock)
    report.update(status='running', started_at=iso(started_at), timings_ms={},
                  delay_seconds=round((started_at-slot.start).total_seconds(), 3),
                  promotion_coverage={'kind': 'not_observed', 'rules': None, 'history_loaded': False})
    paths.save_receipt(slot, report)
    work = paths.scratch(slot)
    work.mkdir(mode=0o700)
    remaining = (slot.deadline-instant(clock())).total_seconds()
    budget = SlotBudget(plan.limits, monotonic()+min(120, remaining))
    repo = None
    state, prior, snapshot = {}, None, None
    committed = False
    error = None
    try:
        repo = opener(paths)
        snapshot = repo.status()
        state = snapshot['state']
        if state['owner']:
            raise Conflict('Unexpected owner in pilot namespace')
        prior = active_metadata(repo, state, plan)
        if prior is None and (paths.runtime/'bootstrap'/'result.json').is_file():
            try:
                report['bootstrap_release_id'] = seed(paths, repo, plan, clock)
            except (OSError, ValueError, StorageError, KeyError, TypeError) as exc:
                report['bootstrap_error'] = error_code(exc)
            snapshot = repo.status()
            state = snapshot['state']
            if state['owner']:
                raise Conflict('Bootstrap writer needs recovery')
            prior = active_metadata(repo, state, plan)

        if instant(clock()) >= slot.deadline:
            raise Rejected('collection_window_closed_before_network')
        phase = perf_counter()
        try:
            collected = fetch(budget, clock)
        finally:
            report['timings_ms']['collect'] = elapsed(phase)
        source = collected['source_at']
        fetched = collected['fetched_at']
        now = instant(clock())
        if not started_at <= fetched <= now or fetched >= slot.deadline:
            raise Rejected('observation_outside_slot')
        status = freshness(iso(source), fetched)
        entry = collected['entry']
        report['source'] = {'effective_at': iso(source), 'fetched_at': iso(fetched),
                            'freshness': status, 'filename': entry['file'],
                            'raw_sha256': entry['rawSha256'], 'shard_sha256': entry['sha256'],
                            'official_sha256': collected['official']['source_sha256'], 'provenance': 'retailer'}
        products = entry['count']
        report['coverage'].update(observed_stores=1, fresh_stores=int(status=='fresh'), source_products=products)
        if collected['reference_price'] is None:
            report['reference'].update(status='missing', expected_total_cents=None)
        if source > fetched or status not in {'fresh', 'aging'}:
            raise Rejected('source_too_old_or_future')
        if prior:
            old = prior['source']
            if (source < instant_from_text(old['effective_at']) or
                    source == instant_from_text(old['effective_at']) and entry['sha256'] != old['shard_sha256']):
                raise Rejected('source_regression_or_equal_time_conflict')
            if products*100 < prior['products']*95:
                raise Rejected('coverage_drop_over_5_percent')
        files = prepare(work, collected, clock, report, incremental=incremental, history=history)
        info = metadata(plan, report)
        files[METADATA] = encoded(info)
        phase = perf_counter()
        expected = state['current'] or ''
        trial = repo.publish(files, expected_current=expected)
        report.update(status='prepared', candidate_release_id=trial['release'],
                      candidate_status='observed' if status == 'fresh' else 'degraded',
                      publication_plan={k: trial[k] for k in ('admission_peak_bytes', 'new_payload_bytes',
                                                             'remaining_class_a_if_applied', 'candidate_verification_reads')})
        record_metrics(report, budget, starting_cpu, started)
        paths.save_receipt(slot, report)
        published = repo.publish(files, apply=True, expected_current=expected)
        if published['release'] != trial['release']:
            raise Rejected('candidate_changed_after_prepare')
        committed = True
        report['timings_ms']['publish'] = elapsed(phase)
        report['publication'] = {'uploaded_bytes': published['uploaded_bytes'],
                                 'uploaded_objects': published['uploaded_objects']}
        snapshot = repo.status()
        state = snapshot['state']
        if state['current'] != published['release']:
            raise Conflict('Published pointer changed outside the slot runner')
        prior = active_metadata(repo, state, plan)
    except CheckpointError:
        raise
    except Exception as exc:
        error = error_code(exc)
        if repo is not None:
            try:
                snapshot = repo.status()
                state = snapshot['state']
                if state['owner']:
                    # Defer reconciliation to the next acquired lease. No second
                    # collector receives the slot while its first claim exists.
                    paths.save_receipt(slot, {**report, 'failure_code': error})
                    return {**report, 'status': 'blocked', 'failure_code': error}
                prior = active_metadata(repo, state, plan)
                committed = bool(prior and prior['slot_id'] == slot.id
                                 and state['current'] == report.get('candidate_release_id'))
            except (StorageError, OSError, ValueError, KeyError):
                if report['status'] == 'prepared':
                    return {**report, 'status': 'blocked', 'failure_code': error}
    record_metrics(report, budget, starting_cpu, started)
    if repo and snapshot:
        report['storage'] = storage_metrics(repo, snapshot)
    if committed:
        return finish(paths, slot, report, state, prior, clock, status=report['candidate_status'], error=error)
    return finish(paths, slot, report, state, prior, clock, status='retained' if prior else 'failed', error=error)


def record_metrics(report, budget, cpu, start):
    report['network'] = {'domains': budget.metrics(), 'requests': sum(budget.requests.values()),
                         'bytes': budget.bytes, 'peak_concurrency': int(bool(budget.requests))}
    report['timings_ms']['total'] = elapsed(start)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report['resources'] = {'cpu_seconds': round(process_time()-cpu, 6),
                           'process_peak_rss_bytes': rss if sys.platform == 'darwin' else rss*1024}


def record_miss(paths, slot, plan, head, clock):
    report = base_record(slot, plan, head, clock)
    report.update(status='missed', failure_code='grace_expired_without_claim', release_id=None, served=None)
    paths.save_receipt(slot, report)
    return report


def run_due(paths, plan, head, *, clock=clock_now, fetch=capture, opener=open_repo, incremental=None, history=None):
    records = load_receipts(paths, plan)
    now = instant(clock())
    for slot in plan.slots:
        if slot.id in records:
            validate_result(slot, records[slot.id], now)
    if not any(
        records.get(slot.id, {}).get('status') in PENDING or slot.id not in records and now >= slot.start
        for slot in plan.slots
    ):
        return {'status': 'no_due', 'events': []}
    with lease(paths) as locked:
        if not locked:
            return {'status': 'busy', 'events': []}
        ensure_plan(paths, plan)
        records = load_receipts(paths, plan)
        events = []
        for slot in plan.slots:
            report = records.get(slot.id)
            if report and report['status'] in PENDING:
                try:
                    result = recover(paths, plan, slot, report, clock, opener)
                except (StorageError, OSError, ValueError, KeyError) as exc:
                    return {'status': 'blocked', 'slot_id': slot.id, 'failure_code': error_code(exc), 'events': events}
                events.append(result)
            elif report is None:
                now = instant(clock())
                if now < slot.start:
                    break
                if now >= slot.deadline:
                    events.append(record_miss(paths, slot, plan, head, clock))
                else:
                    events.append(run_slot(paths, plan, slot, head, clock, fetch, opener, incremental, history))
                    if events[-1]['status'] == 'blocked':
                        return {'status': 'blocked', 'events': events}
                    break
        return {'status': 'recorded' if events else 'no_due', 'events': events}


def validate_result(slot, record, now):
    """Recheck receipt semantics before counting a published reference as evidence."""
    if record['status'] not in {'observed', 'degraded'}:
        return
    source, reference = record['source'], record['reference']
    started, fetched, finalized = (stamp(value) for value in (
        record['started_at'], source['fetched_at'], record['finalized_at']))
    effective = stamp(source['effective_at'])
    recorded = stamp(record['recorded_at'])
    finished = stamp(record.get('finished_at'))
    recovered = stamp(record.get('recovered_at'))
    if (not started or not fetched or not finalized or not effective
            or not recorded or not slot.start <= started <= recorded <= fetched < slot.deadline
            or not fetched <= finalized <= now
            or (recovered is None and finished != finalized)
            or (recovered is not None and (finished is not None or not fetched <= recovered <= finalized))
            or effective > fetched or record['release_id'] != record['candidate_release_id']
            or not digest(record['release_id']) or source['provenance'] != 'retailer'
            or not all(digest(source.get(k)) for k in ('raw_sha256', 'shard_sha256', 'official_sha256'))):
        raise Rejected('invalid_observation_receipt')
    expected = 'fresh' if record['status'] == 'observed' else 'aging'
    price = reference['source_price_cents']
    if (freshness(source['effective_at'], fetched) != expected or source['freshness'] != expected
            or record['coverage']['fresh_stores'] != int(expected == 'fresh')
            or reference['status'] != 'matched' or reference['barcode'] != BARCODE
            or reference['quantity'] != QUANTITY or type(price) is not int or price <= 0
            or reference['served_total_cents'] != price*QUANTITY):
        raise Rejected('invalid_reference_receipt')


def summarize(paths, plan, clock):
    records = load_receipts(paths, plan)
    now = instant(clock())
    slots = []
    for slot in plan.slots:
        record = records.get(slot.id)
        if record:
            validate_result(slot, record, now)
        missing = 'future' if now < slot.start else 'due' if now < slot.deadline else 'expired_unrecorded'
        slots.append({**slot.fields(), 'status': record['status'] if record else missing,
                      'release_id': record.get('release_id') if record else None})
    terminal = [row for row in records.values() if row['status'] not in PENDING]
    measured = [row for row in terminal if row['started_at']]
    valid = [row for row in measured if row['status'] in {'observed', 'degraded'}]
    current_run = 0
    longest = 0
    for day in sorted({slot.local_date for slot in plan.slots}):
        group = [row for row in valid if row['local_date'] == day and row['coverage']['fresh_stores']==1]
        current_run = current_run+1 if len(group) == 2 else 0
        longest = max(longest, current_run)
    times = sorted(row['timings_ms']['basket'] for row in valid if 'basket' in row.get('timings_ms', {}))
    per_slot = [row['storage'] for row in measured if 'storage' in row]
    latest = per_slot[-1] if per_slot else {}
    forecasts = {}
    if per_slot:
        for metric, limit in STORAGE_LIMITS.items():
            observed = latest['payload_bytes'] if metric == 'storage_bytes' else latest['usage_rolling_32_utc_days'].get(metric, 0)
            # Upper projection for new bytes uses candidate byte admissions.
            if metric == 'storage_bytes':
                per_attempt = sum(row.get('publication_plan', {}).get('new_payload_bytes', 0)
                                  for row in measured)/len(measured)
            else:
                per_attempt = sum(item['operations'].get(metric, 0) for item in per_slot)/len(per_slot)
            projected = observed + max(0, len(plan.slots)-len(terminal))*per_attempt
            forecasts[metric] = {'used': observed, 'limit': limit,
                                 'projected_end_fraction': round(projected/limit, 4)}
    expired = sum(s['status']=='expired_unrecorded' for s in slots)
    failed = sum(s['status'] in {'missed','failed','interrupted','retained','degraded'} for s in slots)
    return {'status': 'read_only', 'plan_sha256': plan.digest, 'storage_config': str(paths.config),
            'checked_at': iso(now), 'expired_unrecorded': expired,
            'prospective_restart_needed': bool(expired or failed),
            'all_slots_observed_fresh': longest == 14 and len(valid) == 28,
            'fresh_reference_slots': sum(r['status']=='observed' for r in valid),
            'slots_expected': len(plan.slots), 'terminal_slots': len(terminal),
            'successful_reference_slots': len(valid), 'slot_error_rate': (len(measured)-len(valid))/len(measured) if measured else None,
            'missed_slots': sum(row['status']=='missed' for row in terminal),
            'reference_mismatches': sum(row['reference']['status'] in {'mismatch','ambiguous'} for row in measured),
            'reference_missing': sum(row['reference']['status']=='missing' for row in measured),
            'promotion_guard_failures': sum(row['reference']['status']=='promotion_guard_failure' for row in measured),
            'coverage_drop_slots': sum(row.get('failure_code')=='coverage_drop_over_5_percent' for row in measured),
            'consecutive_days_both_slots_fresh': longest,
            'local_basket_p95_ms': times[math.ceil(.95*len(times))-1] if times else None,
            'quota_projection': forecasts, 'slots': slots}
