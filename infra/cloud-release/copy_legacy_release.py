"""Carry the verified existing Good Pharm release into a regional manifest."""
import hashlib
import http.client
import os
from pathlib import Path
import re
import sys

HOST = 'mezol-retailer-data.meniviner.workers.dev'
MAX_BYTES = 16_000_000


def copy_release(destination):
    key = os.environ['MEZOL_RELEASE_PUBLISHER_KEY']
    if not re.fullmatch(r'[a-f0-9]{64}', key):
        raise ValueError('Invalid publisher credential')
    connection = http.client.HTTPSConnection(HOST, timeout=25)
    try:
        connection.request('GET', '/v1/release', headers={'Authorization': 'Bearer ' + key})
        reply = connection.getresponse()
        match = re.fullmatch(r'"([a-f0-9]{64})"', reply.getheader('ETag', ''))
        length = int(reply.getheader('Content-Length', '0'))
        if reply.status != 200 or not match or not 0 < length <= MAX_BYTES:
            raise ValueError(f'Invalid legacy release response: HTTP {reply.status}')
        data = reply.read(length + 1)
        if len(data) != length or hashlib.sha256(data).hexdigest() != match[1]:
            raise ValueError('Legacy release failed the checksum check')
        with destination.open('xb') as output:
            output.write(data)
        print(f'Verified legacy release {match[1]}, {length} bytes')
    finally:
        connection.close()


if __name__ == '__main__':
    copy_release(Path(sys.argv[1]))
