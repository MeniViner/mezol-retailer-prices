"""Conditionally publish an already validated retailer bundle to its private release gate."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys

from http.client import HTTPSConnection

HOST = 'mezol-retailer-data.meniviner.workers.dev'


def publish(directory, details_path):
    details = json.loads(details_path.read_text())
    archive = directory / 'release.zip'
    if archive.stat().st_size != details['archive_bytes']:
        raise ValueError('Archive and validation output disagree')
    with archive.open('rb') as stream:
        report_id = sha256(stream.read()).hexdigest()
        stream.seek(0)
        key = os.environ['MEZOL_RELEASE_PUBLISHER_KEY']
        if not re.fullmatch('[a-f0-9]{64}', key):
            raise ValueError('Invalid publisher key')
        client = HTTPSConnection(HOST, timeout=25)
        headers = {'Authorization': 'Bearer ' + key}

        def request(method, route, *, body=None, extra=None):
            client.request(method, route, body=body, headers={**headers, **(extra or {})})
            reply = client.getresponse()
            content = reply.read(65_537)
            if len(content) > 65_536:
                raise ValueError('Invalid reply from release gate')
            return reply.status, content

        try:
            status, data = request('GET', '/v1/status')
            if status != 200:
                raise RuntimeError(f'Release gate status returned HTTP {status}')
            current = json.loads(data)['current']
            base = current['id'] if current else 'empty'
            result, _ = request('PUT', '/v1/release', extra={
                'Content-Length': str(archive.stat().st_size),
                'If-Match': '"' + base + '"',
                'X-Release-SHA256': report_id,
                'X-Source-Version': details['source_version'],
            }, body=stream)
            if result not in (201, 204):
                raise RuntimeError(f'Publication stopped with HTTP {result}')
            status, data = request('GET', '/v1/status')
            if status != 200:
                raise RuntimeError(f'Publication confirmation returned HTTP {status}')
            installed = json.loads(data)['current']
            if installed['source'] != details['source_version']:
                raise ValueError('Active source changed during confirmation')
            print(json.dumps({**details, 'release_id': installed['id'], 'publication_http': result}))
        finally:
            client.close()


if __name__ == '__main__':
    publish(Path(sys.argv[1]), Path(sys.argv[2]))
