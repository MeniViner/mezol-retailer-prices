"""Stage verified regional ZIPs and replace the complete manifest atomically."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
from http.client import HTTPSConnection
import json
import os
from pathlib import Path
import re
from zipfile import ZIP_STORED, ZipFile

from audit import strict_json
from serving.model import MANIFEST, REGION, store_path

HOST = 'mezol-retailer-data.meniviner.workers.dev'
MAX_REGION_SIZE = 24_000_000
MAX_RELEASE_BYTES = 64_000_000
MAX_REGION_COUNT = 8
MAX_MEMBERS = 8_192
MAX_REPLY = 65_536
DIGEST = re.compile(r'[a-f0-9]{64}\Z')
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
            generated = manifest['generated_at']
            baseline = details['price_baseline_at']
            if (manifest.get('schema_version') != 1 or details.get('kind') != 'retailer_snapshot'
                    or not REGION.fullmatch(region) or list(regions) != [region] or store_path(region) not in names
                    or not fresh(generated, clock) or not fresh(baseline, clock)
                    or datetime.fromisoformat(baseline) > datetime.fromisoformat(generated)):
                raise ValueError('Regional archive metadata does not establish a fresh retailer release')
            counts = regions[region]
            if (type(counts.get('resolved_stores')) is not int or counts['resolved_stores'] <= 0
                    or type(counts.get('unresolved_stores')) is not int or counts['unresolved_stores'] < 0
                    or counts['resolved_stores'] != details.get('stores')):
                raise ValueError('Regional store-count mismatch')
    return region, {'sha256': digest, 'bytes': size, 'generated_at': generated,
                    'price_baseline_at': baseline, 'resolved_stores': counts['resolved_stores'],
                    'unresolved_stores': counts['unresolved_stores']}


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
            or sum(row["bytes"] for row in regions.values()) > MAX_RELEASE_BYTES):
        raise ValueError('Regional manifest exceeds the partition limit')
    return json.dumps({'schema': 2, 'regions': regions},
                      separators=(',', ':'), sort_keys=True).encode()


def publish(paths, key, *, clock=None, connect=HTTPSConnection):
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

    try:
        status, content = request('GET', '/v2/manifest')
        previous = {}
        if status == 200:
            observed = strict_json(content)
            if observed.get('schema') != 2:
                raise ValueError('Unexpected release gate schema')
            previous = {region: descriptor for region, descriptor in observed['regions'].items()
                        if fresh(descriptor['price_baseline_at'], clock)}
            base = sha256(content).hexdigest()
        elif status == 404:
            base = 'empty'
        else:
            raise RuntimeError(f'Could not read active regional manifest, HTTP {status}')
        regions = {**previous, **{region: item[1] for region, item in archives.items()}}
        body = manifest_bytes(regions)
        release = sha256(body).hexdigest()
        if release == base:
            return {'release_id': release, 'regions': regions, 'uploaded': 0, 'publication_http': 204}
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
        result, _ = request('POST', f'/v2/commit/{release}')
        if result not in (201, 204):
            raise RuntimeError(f'Regional release could not be committed, HTTP {result}')
        status, confirmed = request('GET', '/v2/manifest')
        if status != 200 or confirmed != body:
            raise ValueError('Active release does not match staged manifest')
        return {'release_id': release, 'regions': regions, 'uploaded': len(missing), 'publication_http': result}
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives', nargs='+', type=Path)
    parser.add_argument('--describe', action='store_true', help='Verify the local archives without publishing')
    args = parser.parse_args()
    if args.describe:
        print(manifest_bytes({region: item[1] for region, item in
                              local_archives(args.archives, datetime.now(timezone.utc)).items()}).decode())
    else:
        print(json.dumps(publish(args.archives, os.environ['MEZOL_RELEASE_PUBLISHER_KEY']), sort_keys=True))


if __name__ == '__main__':
    main()
