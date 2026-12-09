"""Bound archive expansion and reject DTDs before parsing untrusted XML."""
import gzip
import io
import zipfile

MAX_XML = 90_000_000


def bounded_gzip(data, limit=MAX_XML):
    """Bound both the wire body and expansion, including concatenated members."""
    if len(data) > 20_000_000:
        raise ValueError('Compressed input exceeds limit')
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('Expanded payload exceeds limit')
    return raw


def unpack(data, limit=MAX_XML):
    if len(data) > 20_000_000: raise ValueError('Compressed input exceeds limit')
    archive = None
    try:
        if data.startswith(b'\x1f\x8b'):
            stream = gzip.GzipFile(fileobj=io.BytesIO(data))
        elif data.startswith(b'PK'):
            archive = zipfile.ZipFile(io.BytesIO(data))
            files = [entry for entry in archive.infolist() if not entry.is_dir()]
            if len(files) != 1: raise ValueError('Ambiguous ZIP')
            entry = files[0]
            if entry.file_size > limit or entry.flag_bits & 1:
                raise ValueError('Oversize or encrypted ZIP')
            if entry.filename.startswith('/') or '..' in entry.filename.replace('\\', '/').split('/'):
                raise ValueError('Unsafe ZIP member path')
            stream = archive.open(entry)
        else:
            stream = io.BytesIO(data)
        with stream:
            raw = stream.read(limit + 1)
        if len(raw) > limit: raise ValueError('Expanded XML exceeds limit')
        # Handles UTF-8/16/32; no DTD is needed by price transparency files.
        normalized = raw.replace(b'\x00', b'').upper()
        if b'<!DOCTYPE' in normalized or b'<!ENTITY' in normalized:
            raise ValueError('DTD/entity declarations are not permitted')
        return raw
    finally:
        if archive: archive.close()
