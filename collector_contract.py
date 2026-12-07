"""Collector observation v1; additive to existing publication contracts."""
import hashlib
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from collector_http import SourceError, public_url

STAGES = ('listing', 'download', 'decompression', 'parsing', 'identity')
PRIORITY = {'retailer': 0, 'alternative': 1, 'archive': 2, 'priceil': 3}


def observation(chain, source, url=''):
    return {'schemaVersion': 1, 'chain': chain, 'source': source,
            'observedAt': datetime.now(ZoneInfo('Asia/Jerusalem')).isoformat(timespec='seconds'),
            'url': public_url(url), 'stages': {s: {'status': 'not_reached'} for s in STAGES}}


def success(row, stage, **details):
    row['stages'][stage] = {'status': 'ok', **details}


def failure(row, stage, exc):
    code = exc.code if isinstance(exc, SourceError) else type(exc).__name__
    # Exception messages from third-party libraries may contain signed URLs.
    detail = re.sub(r'https?://[^\s\"\x27]+', lambda m: public_url(m[0]), str(exc))[:240]
    reason = {'code': code, 'detail': detail}
    if getattr(exc, 'status', None):
        reason['httpStatus'] = exc.status
    row['stages'][stage] = {'status': 'failed', **reason}
    for next_stage in STAGES[STAGES.index(stage) + 1:]:
        row['stages'][next_stage] = {'status': 'not_reached', 'blockedBy': stage, 'reason': code}


def may_replace(old, new):
    """Freshness first; source priority breaks timestamp ties, never age."""
    if not old:
        return True
    if new['stamp'] != old.get('stamp', ''):
        return new['stamp'] > old.get('stamp', '')
    return PRIORITY.get(new['source'], 99) < PRIORITY.get(old.get('source'), 99)


def fingerprint(data):
    return hashlib.sha256(data).hexdigest()
