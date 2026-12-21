"""Stage verified regional ZIPs and replace the complete manifest atomically."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
from http.client import HTTPSConnection
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZIP_STORED, ZipFile

from audit import strict_json
from serving.model import MANIFEST, REGION, inflate, store_path

HOST = 'mezol-retailer-data.meniviner.workers.dev'
MAX_REGION_SIZE = 24_000_000
MAX_RELEASE_BYTES = 64_000_000
MAX_REGION_COUNT = 8
MAX_MEMBERS = 8_192
MAX_REPLY = 65_536
DIGEST = re.compile(r'[a-f0-9]{64}\Z')
WIRE_ID = re.compile(r'[a-z][a-z0-9-]{0,39}\Z')
PARTITION = re.compile(r'([a-z][a-z0-9]*(?:-[a-z0-9]+)*)--([0-9]{13})(?:-(0|[1-9][0-9]*)-(0|[1-9][0-9]*))?\Z')
STORE_ID = re.compile(r'mezol:store:v1:([0-9]{13}):([0-9]+):([0-9]+)\Z')
PRICE_AGE = timedelta(hours=48)


def fresh(value, clock):
    try:
        time = datetime.fromisoformat(value)
        return bool(time.tzinfo and timedelta(0) <= clock - time <= PRICE_AGE)
    except (TypeError, ValueError):
        return False


def describe(path, clock):
    if not path.is_file() or path.is_symlink() or not 0 < path.stat().st_size <= MAX_REGION_SIZE:
        raise ValueError('Regional archive exceeds transport limits')
    with path.open('rb') as handle:
        digest = file_digest(handle, 'sha256').hexdigest()
        size = handle.tell()
        handle.seek(0)
        with ZipFile(handle) as archive:
            members = archive.infolist()
            names = {member.filename for member in members}
            if (not 1 <= len(members) <= MAX_MEMBERS or len(names) != len(members)
                    or sum(member.file_size for member in members) > MAX_REGION_SIZE
                    or any(not re.fullmatch(r'[a-zA-Z0-9_:%./-]+', entry.filename)
                           or any(part in {'', '.', '..'} for part in entry.filename.split('/'))
                           or entry.compress_type != ZIP_STORED for entry in members)):
                raise ValueError('Unsafe regional archive layout')

            def document(name):
                if archive.getinfo(name).file_size > MAX_REPLY:
                    raise ValueError('Oversized regional metadata')
                return strict_json(archive.read(name))

            manifest = document(MANIFEST)
            details = document('retailer-release.json')
            regions = manifest['regions']
            region = details['region']
            partition = details.get('partition', region)
            bound = PARTITION.fullmatch(partition)
            generated = manifest['generated_at']
            baseline = details['price_baseline_at']
            if (manifest.get('schema_version') != 1 or details.get('kind') != 'retailer_snapshot'
                    or not REGION.fullmatch(region) or list(regions) != [region] or store_path(region) not in names
                    or not WIRE_ID.fullmatch(partition)
                    or (partition != region and (bound is None or bound[1] != region))
                    or (partition == region and '--' in region)
                    or not fresh(generated, clock) or not fresh(baseline, clock)
                    or datetime.fromisoformat(baseline) > datetime.fromisoformat(generated)):
                raise ValueError('Regional archive metadata does not establish a fresh retailer release')
            captures = details.get('source_provenance')
            if captures is not None and (not isinstance(captures, list) or any(
                    not isinstance(row, dict)
                    or not isinstance(row.get('source_id'), str)
                    or not re.fullmatch(r'[a-z][a-z0-9-]*:[a-z][a-z0-9-]*', row['source_id'])
                    or row.get('kind') not in ('feed', 'stores')
                    or not isinstance(row.get('filename'), str)
                    or not isinstance(row.get('sha256'), str)
                    or not DIGEST.fullmatch(row['sha256'])
                    or _stamp(row.get('observed_at')) is None
                    or _stamp(row['observed_at']) > datetime.fromisoformat(generated)
                    for row in captures)):
                raise ValueError('Regional archive source provenance is malformed')
            counts = regions[region]
            if (type(counts.get('resolved_stores')) is not int or counts['resolved_stores'] <= 0
                    or type(counts.get('unresolved_stores')) is not int or counts['unresolved_stores'] < 0
                    or counts['resolved_stores'] != details.get('stores')):
                raise ValueError('Regional store-count mismatch')
            if bound:
                stores = archive_stores(archive, region)
                if len(stores) != counts['resolved_stores'] or any(
                    ident[1] != bound[2] or (bound[3] and (ident[2], ident[3]) != (bound[3], bound[4]))
                    for ident in (STORE_ID.fullmatch(store) for store in stores)
                ):
                    raise ValueError('Stores do not belong to the declared retailer partition')
    return partition, {'sha256': digest, 'bytes': size, 'generated_at': generated,
                    'price_baseline_at': baseline, 'resolved_stores': counts['resolved_stores'],
                    'unresolved_stores': counts['unresolved_stores']}

def archive_stores(archive, region):
    member = store_path(region)
    if archive.getinfo(member).file_size > 1_000_000:
        raise ValueError('Oversized store index')
    stores = strict_json(inflate(archive.read(member), 3_000_000))['stores']
    if not isinstance(stores, dict) or any(not STORE_ID.fullmatch(store) for store in stores):
        raise ValueError('Invalid official store identities')
    return set(stores)


def local_archives(paths, clock):
    archives = {}
    for path in paths:
        region, descriptor = describe(path, clock)
        if region in archives:
            raise ValueError('Duplicate supplied region')
        archives[region] = (path, descriptor)
    return archives


def manifest_bytes(regions):
    if (not 1 <= len(regions) <= MAX_REGION_COUNT
            or any(not WIRE_ID.fullmatch(name) or
                   ('--' in name and (not (match := PARTITION.fullmatch(name)) or match[1] in regions
                                     or (match[3] and f'{match[1]}--{match[2]}' in regions)))
                   for name in regions)
            or sum(row["bytes"] for row in regions.values()) > MAX_RELEASE_BYTES):
        raise ValueError('Regional manifest exceeds the partition limit')
    return json.dumps({'schema': 2, 'regions': regions},
                      separators=(',', ':'), sort_keys=True).encode()


def _stamp(value):
    if isinstance(value, str):
        try:
            time = datetime.fromisoformat(value)
            if time.tzinfo is not None:
                return time
        except ValueError:
            pass
    return None


def _valid_descriptor(name, descriptor):
    if not WIRE_ID.fullmatch(name) or not isinstance(descriptor, dict):
        return False
    generated, baseline = _stamp(descriptor.get('generated_at')), _stamp(descriptor.get('price_baseline_at'))
    return (set(descriptor) == {'sha256', 'bytes', 'generated_at', 'price_baseline_at',
                                'resolved_stores', 'unresolved_stores'}
            and isinstance(descriptor['sha256'], str) and DIGEST.fullmatch(descriptor['sha256'])
            and type(descriptor['bytes']) is int and 0 < descriptor['bytes'] <= MAX_REGION_SIZE
            and type(descriptor['resolved_stores']) is int and descriptor['resolved_stores'] > 0
            and type(descriptor['unresolved_stores']) is int and descriptor['unresolved_stores'] >= 0
            and generated is not None and baseline is not None and baseline <= generated)


def _valid_provenance_row(name, row, descriptor, checked):
    """Bind every sidecar claim to the immutable descriptor.

    A sidecar can never extend validity, invent freshness, or hide a
    failure: valid_until is recomputed from the descriptor baseline,
    freshness is recomputed at checked_at, and attempt/failure/history
    claims must be internally consistent.
    """
    if not isinstance(row, dict) or not WIRE_ID.fullmatch(name):
        return False
    source_id = row.get('source_id')
    if source_id is not None and not (isinstance(source_id, str)
                                      and re.fullmatch(r'[a-z][a-z0-9-]*:[a-z][a-z0-9-]*', source_id)):
        return False
    attempt, failure = row.get('attempt_status'), row.get('failure_code')
    if attempt not in ('verified', 'unavailable', 'held_newer', 'not_attempted'):
        return False
    if attempt in ('verified', 'not_attempted'):
        if failure is not None:
            return False
    elif not (isinstance(failure, str) and re.fullmatch(r'[a-z][a-z0-9_]*', failure)):
        return False
    history = row.get('history')
    if (not isinstance(history, dict) or set(history) != {'status', 'events'}
            or history['status'] not in ('loaded', 'not_loaded', 'unknown')
            or (history['status'] == 'loaded') != (type(history['events']) is int
                                                   and history['events'] >= 0)):
        return False
    direct = row.get('last_direct_success_at')
    if direct is not None and (_stamp(direct) is None or _stamp(direct) > checked):
        return False
    provenance_status = row.get('provenance_status')
    if provenance_status is not None and provenance_status not in (
            'verified', 'partial', 'unknown', 'invalid'):
        return False
    if provenance_status == 'invalid' and (direct is not None
                                           or history != {'status': 'unknown', 'events': None}):
        return False
    if not descriptor:
        return (row.get('archive_sha256') is None and row.get('generated_at') is None
                and row.get('source_published_at') is None and row.get('valid_until') is None
                and row.get('freshness') == 'missing')
    baseline, generated = _stamp(descriptor['price_baseline_at']), _stamp(descriptor['generated_at'])
    valid_until = baseline + PRICE_AGE
    freshness = ('unknown' if generated > checked
                 else 'expired' if checked > valid_until else 'within_validity_window')
    return (row.get('archive_sha256') == descriptor['sha256']
            and row.get('generated_at') == descriptor['generated_at']
            and row.get('source_published_at') == descriptor['price_baseline_at']
            and _stamp(row.get('valid_until')) == valid_until
            and row.get('freshness') == freshness)


def parse_manifest(content, expected=None):
    observed = strict_json(content)
    digest = sha256(content).hexdigest()
    if (not isinstance(observed, dict) or observed.get('schema') != 2
            or not isinstance(observed.get('regions'), dict)
            or (expected is not None and expected != digest)):
        raise ValueError('Unexpected release gate manifest')
    # The publication wire format remains v2. Extra shadow metadata can never
    # supply archive descriptors or loosen the publication gate.
    regions = observed['regions']
    if not regions or any(not _valid_descriptor(name, descriptor)
                          for name, descriptor in regions.items()):
        raise ValueError('Malformed regional partition descriptor')
    if 'partition_provenance_v1' in observed:
        proof = observed['partition_provenance_v1']
        source = sha256(manifest_bytes(regions)).hexdigest()
        checked = _stamp(proof.get('checked_at')) if isinstance(proof, dict) else None
        if (not isinstance(proof, dict) or proof.get('schema_version') != 1
                or proof.get('release_id') != source or not isinstance(proof.get('partitions'), dict)
                or checked is None
                or not regions.keys() <= proof['partitions'].keys()):
            raise ValueError('Unbound partition provenance')
        for name, row in proof['partitions'].items():
            if not _valid_provenance_row(name, row, regions.get(name), checked):
                raise ValueError('Unbound partition provenance row')
    return digest, regions


def copy_partition(client, headers, release, partition, description, destination):
    digest, length = description['sha256'], description['bytes']
    if (not DIGEST.fullmatch(release) or not WIRE_ID.fullmatch(partition)
            or not DIGEST.fullmatch(digest) or type(length) is not int or not 0 < length <= MAX_REGION_SIZE):
        raise ValueError('Invalid retained partition descriptor')
    client.request('GET', f'/v2/region/{release}/{partition}', headers=headers)
    reply = client.getresponse()
    if (reply.status != 200 or reply.getheader('ETag') != f'"{digest}"'
            or reply.getheader('Content-Length') != str(length)):
        raise ValueError(f'Retained partition unavailable (HTTP {reply.status})')
    with destination.open('x+b') as stream:
        remaining = length
        while remaining:
            block = reply.read(min(remaining, 65_536))
            if not block:
                raise ValueError('Incomplete retained partition')
            stream.write(block)
            remaining -= len(block)
        stream.seek(0)
        if file_digest(stream, 'sha256').hexdigest() != digest:
            raise ValueError('Retained partition failed its checksum')


def publish(paths, key, *, replace_legacy=None, rollback_partition=None, expected_current=None,
            stage_only=False, clock=None, connect=HTTPSConnection):
    if not DIGEST.fullmatch(key):
        raise ValueError('Invalid publisher key')
    clock = clock or datetime.now(timezone.utc)
    archives = local_archives(paths, clock)
    headers = {'Authorization': 'Bearer ' + key}
    client = connect(HOST, timeout=25)

    def request(method, route, *, body=None, extra=None):
        client.request(method, route, body=body, headers={**headers, **(extra or {})})
        reply = client.getresponse()
        content = reply.read(MAX_REPLY + 1)
        if len(content) > MAX_REPLY:
            raise ValueError('Oversized response from the release gate')
        return reply.status, content

    def old_store_set(release, market, description):
        with TemporaryDirectory() as scratch:
            file = Path(scratch) / 'legacy.zip'
            copy_partition(client, headers, release, market, description, file)
            with ZipFile(file) as archive:
                return archive_stores(archive, market)

    try:
        status, content = request('GET', '/v2/manifest')
        previous = {}
        if status == 200:
            base, previous = parse_manifest(content)
        elif status == 404:
            base = 'empty'
        else:
            raise RuntimeError(f'Could not read active regional manifest, HTTP {status}')
        if expected_current is not None and expected_current != base:
            raise ValueError('The active release changed before the requested operation')
        regions = previous.copy()
        retained = []
        for partition, (_, candidate) in archives.items():
            before = previous.get(partition)
            if (before is not None and datetime.fromisoformat(candidate['price_baseline_at']) <
                    datetime.fromisoformat(before['price_baseline_at'])):
                retained.append(partition)
            else:
                regions[partition] = candidate
        if replace_legacy is not None:
            if replace_legacy not in previous or '--' in replace_legacy or replace_legacy in archives:
                raise ValueError('Expected an active legacy market and only its successor partitions')
            replacements = set()
            for partition, (path, _) in archives.items():
                match = PARTITION.fullmatch(partition)
                if match and match[1] == replace_legacy:
                    with ZipFile(path) as archive:
                        stores = archive_stores(archive, replace_legacy)
                    if stores & replacements:
                        raise ValueError('Duplicate stores in legacy replacements')
                    replacements.update(stores)
            if not replacements or not old_store_set(base, replace_legacy, previous[replace_legacy]) <= replacements:
                raise ValueError('Successor partitions do not cover the complete legacy store inventory')
            del regions[replace_legacy]
        if rollback_partition is not None:
            status, raw = request('GET', '/v2/status')
            compared = strict_json(raw) if status == 200 else {}
            older = compared.get('previous') or ''
            if compared.get('current') != base or not DIGEST.fullmatch(older):
                raise ValueError('Expected a retained predecessor for the active release')
            status, older_manifest = request('GET', '/v2/manifest/' + older)
            if status != 200:
                raise ValueError('Unable to verify the predecessor manifest')
            _, older_regions = parse_manifest(older_manifest, older)
            replacement = older_regions.get(rollback_partition)
            if (replacement is None or rollback_partition not in regions or
                    not fresh(replacement['price_baseline_at'], clock) or
                    not fresh(replacement['generated_at'], clock)):
                raise ValueError('The partition has no eligible predecessor')
            regions[rollback_partition] = replacement

        body = manifest_bytes(regions)
        release = sha256(body).hexdigest()
        if release == base:
            return {'release_id': release, 'regions': regions, 'uploaded': 0, 'publication_http': 204,
                    'held_newer': retained}
        accepted, payload = request('PUT', '/v2/staging', body=body, extra={
            'Content-Type': 'application/json', 'If-Match': '"' + base + '"',
        })
        if accepted not in (200, 201):
            raise RuntimeError(f'Could not stage regional manifest, HTTP {accepted}')
        stage = strict_json(payload)
        missing = stage.get('missing')
        if (stage.get('id') != release or not isinstance(missing, list)
                or len(set(missing)) != len(missing) or any(region not in archives for region in missing)):
            raise ValueError('Release gate needs unavailable or unverified regions')
        for region in missing:
            path, descriptor = archives[region]
            with path.open('rb') as stream:
                status, _ = request('PUT', f'/v2/staging/{release}/{region}', body=stream,
                                    extra={'Content-Length': str(descriptor['bytes']),
                                           'Content-Type': 'application/zip'})
            if status not in (200, 201, 204):
                raise RuntimeError(f'Regional archive upload failed for {region}, HTTP {status}')
        if stage_only:
            status, unchanged = request('GET', '/v2/manifest')
            if status != (404 if base == 'empty' else 200) or (
                    status == 200 and sha256(unchanged).hexdigest() != base):
                raise ValueError('The active pointer changed while staging')
            return {'staged_id': release, 'active_id': base, 'uploaded': len(missing)}
        result, _ = request('POST', f'/v2/commit/{release}')
        if result not in (201, 204):
            raise RuntimeError(f'Regional release could not be committed, HTTP {result}')
        status, confirmed = request('GET', '/v2/manifest')
        if status != 200 or confirmed != body:
            raise ValueError('Active release does not match staged manifest')
        return {'release_id': release, 'regions': regions, 'uploaded': len(missing), 'publication_http': result,
                'held_newer': retained}
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives', nargs='*', type=Path)
    parser.add_argument('--describe', action='store_true', help='Verify the local archives without publishing')
    parser.add_argument('--replace-legacy', help='Replace a verified old market with complete successor partitions')
    parser.add_argument('--rollback-partition', help='Selectively restore one partition from the retained predecessor')
    parser.add_argument('--expected-current', help='Require the full active SHA-256 before an operator action')
    parser.add_argument('--stage-only', action='store_true', help='Verify and upload without advancing the pointer')
    args = parser.parse_args()
    if args.rollback_partition:
        if (args.archives or args.replace_legacy or args.describe or args.stage_only or not PARTITION.fullmatch(args.rollback_partition)
                or not DIGEST.fullmatch(args.expected_current or '')):
            parser.error('Selective rollback requires only a partition ID and the exact active release')
    elif not args.archives:
        parser.error('At least one verified archive is required')
    if args.replace_legacy and (args.describe or not DIGEST.fullmatch(args.expected_current or '')):
        parser.error('Legacy replacement requires the exact active release')
    if args.stage_only and (args.describe or not DIGEST.fullmatch(args.expected_current or '')):
        parser.error('Staging requires the exact active release')
    if args.describe:
        print(manifest_bytes({region: item[1] for region, item in
                              local_archives(args.archives, datetime.now(timezone.utc)).items()}).decode())
    else:
        print(json.dumps(publish(args.archives, os.environ['MEZOL_RELEASE_PUBLISHER_KEY'],
                                 replace_legacy=args.replace_legacy, rollback_partition=args.rollback_partition,
                                 expected_current=args.expected_current, stage_only=args.stage_only), sort_keys=True))


if __name__ == '__main__':
    main()
