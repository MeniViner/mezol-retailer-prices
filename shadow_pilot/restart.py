"""Plan a new, inactive window independently of the original pilot's journal."""
from datetime import datetime, time, timedelta
from hashlib import sha256

from audit_collect import encoded
from source_gate import bounded, permits
from audit import strict_json

from .plan import CHAIN, GLN, KEY, ZONE, instant, iso
from .runner import PENDING, save, summarize


def propose(plan_file, paths, plan, head, clock, *, first_date=None, destination=None):
    now = instant(clock())
    summary = summarize(paths, plan, lambda: now)
    if any(s['status'] in PENDING for s in summary['slots']):
        raise ValueError('Resolve the existing in-flight journal first')
    first = first_date or now.astimezone(ZONE).date()+timedelta(days=1)
    start = datetime.combine(first, time(9, 15), ZONE)
    if start <= now:
        raise ValueError('A replacement window must start in the future')
    last = first+timedelta(days=13)
    previous = {'plan_sha256': plan.digest, 'checked_at': iso(now),
                'slots': summary['slots'], 'terminal_slots': summary['terminal_slots'],
                'expired_unrecorded': summary['expired_unrecorded']}
    payload = plan_file.read_bytes()
    if sha256(payload).hexdigest() != plan.digest:
        raise ValueError('Input plan changed during preflight')
    fresh = strict_json(payload)
    fresh.update(first_date=first.isoformat(), last_date=last.isoformat(),
                 restart={'prior_plan_sha256': plan.digest, 'created_at': iso(now), 'implementation_head': head,
                          'prior_status_sha256': sha256(encoded(previous)).hexdigest()})
    result = {'status': 'proposal', 'scheduler_activated': False, 'created_at': iso(now),
              'prior_plan_sha256': plan.digest, 'prior_expired_unrecorded': previous['expired_unrecorded'],
              'prior_terminal_slots': previous['terminal_slots'], 'first_date': first.isoformat(),
              'last_date': last.isoformat(), 'first_slot': iso(start), 'slots': 28,
              'implementation_head': head, 'window_request_cap': 28*plan.limits['request_count_per_slot'],
              'window_download_byte_cap': 28*plan.limits['download_bytes_per_slot']}
    if destination is not None:
        target = destination.resolve()
        if (destination.is_symlink() or target.is_relative_to(paths.runtime.resolve())
                or target.is_relative_to(plan_file.resolve().parent)):
            raise ValueError('Select an unused directory outside the prior pilot')
        target.mkdir(mode=0o700, exist_ok=False)
        save(target/'prior-status.json', previous)
        save(target/'pilot-plan.json', fresh)
        result.update(status='prepared_inactive', plan_sha256=sha256(encoded(fresh)).hexdigest())
    return result


def authorize(plan, plan_file, paths, head, clock, approved_digest, review_dir):
    if plan.restart is None:
        # A copied plan cannot prove it was ever approved. Legacy windows
        # remain available only for preflight, status and prospective planning.
        raise ValueError('Missing restart binding. Prepare and approve a prospective plan')
    if approved_digest != plan.digest or head != plan.restart['implementation_head']:
        raise ValueError('The release owner must confirm the new plan hash and exact clean revision')
    root = plan_file.resolve().parent
    if (paths.runtime != root/'runtime' or (root/'runtime').is_symlink()
            or sha256(bounded(root/'prior-status.json')).hexdigest() != plan.restart['prior_status_sha256']):
        raise ValueError('Replacement runtime or preserved status does not match the new plan')
    review = strict_json(bounded(review_dir/'review.json')) if review_dir else {}
    if (type(review.get('schema_version')) is not int or review['schema_version'] != 1
            or not permits(review['grants'].get(CHAIN), review_dir, instant(clock()), KEY, GLN, {'collect', 'cache'})):
        raise ValueError('Current Good Pharm collection and cache approval is required')
