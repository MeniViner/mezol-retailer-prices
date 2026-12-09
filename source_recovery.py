"""Diagnose cached direct samples or explicitly retest one covered source/store/day."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit

from audit import iso, stamp, strict_json
from audit_identity import normalize_key, split_key
from collector_http import Budget, SafeClient, SourceError
from refresh import CHAINS, UnusablePrices, branch_file, identity
from retailer_sources import discover
from source_gate import ZONE, bounded, permits

SOURCES = {'cerberus:osherad', 'laib:hcohen', 'citymarket:citymarket', 'kt:kt', 'laib:mshuk', 'laib:victory'}
NEXT = {'transport': 'verify_portal_availability_before_authorized_retry',
        'no_eligible_pricefull': 'verify_official_store_and_listing_day',
        'no_exact_pricefull': 'verify_official_store_and_listing_day',
        'missing_weight_semantics': 'require_explicit_sale_basis_or_corrected_file',
        'empty_or_unusable_items': 'require_nonempty_valid_replacement',
        'access_denied': 'stop_and_request_access',
        'rate_limited': 'stop_and_check_provider_limits'}
LIMITS = {'requests': 8, 'per_domain': 8, 'interval': 1.5, 'bytes_limit': 8_000_000}


def diagnostics(samples):
    """Compare runs without treating a previous file, listing or timeout as coverage."""
    by_source, reports = defaultdict(list), []
    for rows in samples:
        if not isinstance(rows, list) or len(rows) > len(CHAINS):
            raise ValueError('invalid_sample')
        accepted = {}
        seen = set()
        for row in rows:
            key = row['chain']
            when = stamp(row['completedAt'])
            if key not in CHAINS or key in seen or not when or row['source'] != 'retailer':
                raise ValueError('invalid_sample_row')
            seen.add(key)
            publication = row.get('publication', {})
            stages = row.get('stages', {})
            eligible = (publication.get('status') == 'eligible' and type(publication.get('rows')) is int
                        and publication['rows'] > 0 and all(stages[stage]['status'] == 'ok'
                        for stage in ('listing', 'download', 'decompression', 'parsing', 'identity')))
            if eligible:
                accepted[key] = publication['rows']
            if key not in SOURCES:
                continue
            code = publication.get('reason') or next(
                (s.get('code') for s in stages.values() if s.get('status') == 'failed'), None)
            outcome = 'sample_eligible' if eligible else code if code in NEXT else 'other_failure'
            by_source[key].append((when, outcome, row.get('rawSha256')))
        reports.append({'configured_sample_count': len(rows), 'sample_eligible': len(accepted),
                        'rows': sum(accepted.values())})
    gaps = {}
    for key in sorted(SOURCES):
        history = sorted(by_source[key], key=lambda item: item[0])
        if not history:
            gaps[key] = {'action': 'no_sample'}
            continue
        when, last, digest = history[-1]
        gaps[key] = {'last_observed_at': iso(when), 'outcome': last,
                     'outcomes': dict(Counter(item[1] for item in history)),
                     'same_payload_count': sum(item[2] == digest for item in history) if digest else None,
                     'action': NEXT.get(last, 'review_exact_branch_and_provenance')}
    return {'samples': reports, 'six_sources': gaps, 'published': False, 'requests_sent': 0}


class LimitedClient(SafeClient):
    def request(self, method, url, **kwargs):
        # SafeClient reads at most limit+1. Apply the remaining whole-session
        # byte budget to each synchronous request including the last one.
        left = self.budget.bytes_limit - self.budget.bytes
        if left <= 1:
            raise SourceError('byte_budget', 'recovery')
        kwargs['max_bytes'] = min(left-1, kwargs.get('max_bytes') or self.max_bytes)
        kwargs['timeout'] = min(12, kwargs.get('timeout') or self.timeout)
        return super().request(method, url, **kwargs)


def exact_file(refs, key, day):
    source, sub, number = split_key(key)
    matches = {}
    for i, (name, url) in enumerate(refs, 1):
        if i > 1000:
            raise SourceError('listing_limit', source)
        ids = identity(name)
        if not ids or ids[0] != CHAINS[source]['expected_gln'] or ids[3].date() != day:
            continue
        if ids[1] not in (None, int(sub)) or ids[2] != int(number):
            continue
        matches.setdefault(ids[3], set()).add((name, url))
    if not matches:
        raise SourceError('no_exact_pricefull', source)
    newest = matches[max(matches)]
    if len(newest) != 1:
        raise SourceError('ambiguous_source_revision', source)
    return newest.pop()


def retry(key, day, review_dir):
    source, _, _ = split_key(key)
    current = datetime.now(timezone.utc)
    today = current.astimezone(ZONE).date()
    if source not in SOURCES or normalize_key(key) != key or not 0 <= (today-day).days <= 7:
        raise ValueError('outside_recovery_scope')
    cfg = CHAINS[source]
    review = strict_json(bounded(review_dir/'review.json'))
    if (type(review.get('schema_version')) is not int or review['schema_version'] != 1 or
            not permits(review['grants'].get(source), review_dir, current, key, cfg['expected_gln'], {'collect'})):
        raise ValueError('collection_not_approved')
    hosts = {urlsplit(cfg['portal']).hostname}
    if source == 'kt:kt':
        hosts.update({'list-files.w5871031-kt.workers.dev', 'kt-prices.s3.eu-central-003.backblazeb2.com'})
    budget = Budget(**LIMITS, deadline=monotonic()+60)
    client = LimitedClient(hosts, budget, retries=0, max_bytes=LIMITS['bytes_limit'], timeout=12)
    result = {'store_key': key, 'source_date': day.isoformat(), 'started_at': iso(current),
              'published': False, 'status': 'blocked', 'stage': 'listing',
              'grant_sha256': review['grants'][source]['proof_sha256']}
    try:
        refs, _ = discover(source, client, today)
        name, url = exact_file(refs, key, day)
        result['stage'] = 'download'
        data = client.get(url).raise_for_status().content
        result.update(stage='normalize', raw_sha256=sha256(data).hexdigest(), fetched_at=iso(datetime.now(timezone.utc)))
        actual, _, entry = branch_file(source, name, data, 'retailer')
        if key != actual:
            raise SourceError('wrong_store', source)
        result.update(status='sample_eligible', source_timestamp=entry['sourceEffectiveAt'],
                      normalized_sha256=entry['sha256'], rows=entry['count'])
    except (SourceError, UnusablePrices) as exc:
        code = exc.code if isinstance(exc, SourceError) else str(exc)
        result.update(reason=code, action=NEXT.get(code, 'review_source_evidence'))
    except Exception as exc:
        # Vendor errors may carry temporary signed links or credentials.
        result.update(reason=type(exc).__name__, action='review_source_evidence')
    finally:
        client.close()
    return dict(result, requests_sent=sum(budget.requests.values()), bytes_received=budget.bytes,
                completed_at=iso(datetime.now(timezone.utc)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--sample', type=Path, action='append', help='Cached fixed probe JSON array, repeatable')
    mode.add_argument('--retry-store', help='Network opt-in, one exact source|subchain|store')
    parser.add_argument('--source-date', type=date.fromisoformat)
    parser.add_argument('--review-dir', type=Path)
    args = parser.parse_args()
    try:
        if args.sample:
            result = diagnostics(strict_json(bounded(path)) for path in args.sample)
        elif args.source_date and args.review_dir:
            result = retry(args.retry_store, args.source_date, args.review_dir)
        else:
            parser.error('retry requires --source-date and --review-dir')
    except (OSError, ValueError, TypeError, AttributeError, KeyError) as exc:
        code = str(exc) if str(exc) in {'collection_not_approved', 'outside_recovery_scope'} else type(exc).__name__
        result = {'status': 'blocked', 'reason': code}
    print(json.dumps(result, sort_keys=True, ensure_ascii=False, separators=(',', ':')))
    return 2 if result.get('status') == 'blocked' else 0


if __name__ == '__main__':
    raise SystemExit(main())
