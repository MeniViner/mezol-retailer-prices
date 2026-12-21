"""Build the inactive partition provenance object from verified release artifacts."""
from datetime import datetime
from zipfile import BadZipFile, ZipFile

from audit import strict_json
from publish_regional import DIGEST, MAX_REPLY, PRICE_AGE
from serving.model import MANIFEST


def timestamp(value):
    if isinstance(value, str):
        try:
            time = datetime.fromisoformat(value)
            if time.tzinfo is not None:
                return time
        except ValueError:
            pass
    return None


def archive_provenance(path, descriptor, source):
    """Extract metadata from a ZIP whose bytes the caller already verified.

    Corrupt archive metadata is explicit invalid provenance, never a
    silent empty claim that downstream code could read as verified.
    """
    invalid = {'provenance_status': 'invalid', 'last_direct_success_at': None,
               'history': {'status': 'unknown', 'events': None}}
    try:
        with ZipFile(path) as archive:
            details = read_metadata(archive, 'retailer-release.json')
            manifest = read_metadata(archive, MANIFEST)
    except (BadZipFile, OSError, ValueError, KeyError):
        return invalid
    if not isinstance(details, dict) or not isinstance(manifest, dict):
        return invalid
    generated = timestamp(descriptor['generated_at'])
    captures = details.get('source_provenance')
    direct = []
    if generated is not None and source is not None and isinstance(captures, list):
        for row in captures:
            if (isinstance(row, dict) and row.get('source_id') == source and row.get('kind') == 'feed'
                    and isinstance(row.get('filename'), str) and row['filename'].lower().startswith('pricefull')
                    and isinstance(row.get('sha256'), str) and DIGEST.fullmatch(row['sha256'])):
                observed = timestamp(row.get('observed_at'))
                if observed is not None and observed <= generated:
                    direct.append((observed, row['observed_at']))
    history_loaded = manifest.get('history_input_loaded')
    events = details.get('history_events')
    history_status = 'loaded' if history_loaded is True else 'not_loaded' if history_loaded is False else 'unknown'
    return {
        'provenance_status': 'verified' if direct or history_status != 'unknown' else 'partial',
        'last_direct_success_at': max(direct)[1] if direct else None,
        'history': {
            'status': history_status,
            'events': events if history_loaded is True and type(events) is int and events >= 0 else None,
        },
    }


def read_metadata(archive, name):
    if archive.getinfo(name).file_size > MAX_REPLY:
        raise ValueError('Oversized archive metadata')
    return strict_json(archive.read(name))


def partition_row(descriptor, clock, *, source, attempt, evidence, attempted_evidence):
    baseline = timestamp(descriptor['price_baseline_at']) if descriptor else None
    generated = timestamp(descriptor['generated_at']) if descriptor else None
    valid_until = (baseline + PRICE_AGE) if baseline else None
    if descriptor is None:
        freshness = 'missing'
    elif baseline is None or generated is None or not baseline <= generated <= clock:
        freshness = 'unknown'
    else:
        freshness = 'expired' if clock > valid_until else 'within_validity_window'
    direct = [value for proof in (evidence, attempted_evidence)
              if (value := proof.get('last_direct_success_at')) is not None]
    statuses = [proof.get('provenance_status') for proof in (evidence, attempted_evidence)]
    provenance_status = ('invalid' if 'invalid' in statuses
                         else evidence.get('provenance_status', 'unknown'))
    if provenance_status == 'invalid':
        direct = []
    return {
        'provenance_status': provenance_status,
        'source_id': source,
        'archive_sha256': descriptor['sha256'] if descriptor else None,
        'generated_at': descriptor['generated_at'] if descriptor else None,
        'source_published_at': descriptor['price_baseline_at'] if descriptor else None,
        'valid_until': valid_until.isoformat() if valid_until else None,
        'freshness': freshness,
        'attempt_status': attempt.get('status', 'not_attempted'),
        'failure_code': attempt.get('reason'),
        'last_direct_success_at': max(direct, key=timestamp, default=None),
        'history': ({'status': 'unknown', 'events': None} if provenance_status == 'invalid'
                    else evidence.get('history', {'status': 'unknown', 'events': None})),
    }
