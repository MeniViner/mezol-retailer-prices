"""Targeted Over ZIP recovery: bounded HTTP ranges, no whole-archive fallback."""
import io
import re
import zipfile
from collector_http import SourceError

ARCHIVE_HOST = 'pub-63c02556dabd4956af9500eb8fe7198c.r2.dev'


class RangeReader(io.RawIOBase):
    def __init__(self, client, url):
        self.client, self.url, self.pos = client, url, 0
        response = client.get(url, headers={'Range': 'bytes=0-0'}, max_bytes=1).raise_for_status()
        match = re.fullmatch(r'bytes 0-0/(\d+)', response.headers.get('Content-Range', ''))
        if response.status_code != 206 or not match or len(response.content) != 1:
            raise SourceError('range_unsupported', 'Expected one-byte 206 response')
        self.length = int(match[1])
        if not 0 < self.length <= 2_000_000_000:
            raise SourceError('archive_size', str(self.length))
        self.etag = response.headers.get('ETag')
        if not self.etag or self.etag.startswith('W/'):
            raise SourceError('archive_validator', 'Strong ETag required for immutable range reads')

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=0):
        position = (0, self.pos, self.length)[whence] + offset
        if position < 0: raise ValueError('Negative archive seek')
        self.pos = position
        return self.pos

    def readinto(self, buffer):
        size = min(len(buffer), self.length - self.pos)
        if size <= 0: return 0
        if size > 8_000_000: raise SourceError('range_size', str(size))
        end = self.pos + size - 1
        response = self.client.get(self.url, headers={
            'Range': f'bytes={self.pos}-{end}', 'If-Match': self.etag}, max_bytes=size).raise_for_status()
        if (response.status_code != 206 or response.headers.get('ETag') != self.etag or
                response.headers.get('Content-Range') != f'bytes {self.pos}-{end}/{self.length}' or
                len(response.content) != size):
            raise SourceError('range_changed', 'Incomplete or changed archive')
        buffer[:size] = response.content
        self.pos += size
        return size


def open_archive(client, url):
    if not url.startswith(f'https://{ARCHIVE_HOST}/datasets/'):
        raise SourceError('archive_host', 'Unreviewed archive endpoint')
    client.hosts.add(ARCHIVE_HOST)
    return zipfile.ZipFile(io.BufferedReader(RangeReader(client, url), buffer_size=65536))


def read_member(archive, entry):
    entry = archive.getinfo(entry) if isinstance(entry, str) else entry
    if entry.file_size > 20_000_000 or entry.flag_bits & 1:
        raise SourceError('archive_member', 'Oversize or encrypted member')
    with archive.open(entry) as stream:
        data = stream.read(20_000_001)
    if len(data) > 20_000_000: raise SourceError('archive_member', 'Oversize member')
    return data
