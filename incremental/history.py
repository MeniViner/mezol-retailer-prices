"""Deterministic, compact history partitions from the local transactional ledger."""
import gzip
from hashlib import sha256
from itertools import groupby
from pathlib import Path
import tempfile

from .model import compact


def export_partitions(connection, root, since=None):
    """Export to a fresh directory, one gzip JSONL file per retailer and UTC day."""
    root = Path(root)
    root.parent.mkdir(parents=True, exist_ok=True)
    if root.exists() or root.is_symlink():
        raise FileExistsError(root)
    # A failed export leaves its requested destination free for a safe retry.
    with tempfile.TemporaryDirectory(prefix=".mezol-history-", dir=root.parent) as scratch:
        stage = Path(scratch) / "export"
        stage.mkdir()
        files = _write_partitions(connection, stage, since)
        stage.rename(root)
        return files


def _write_partitions(connection, root, since):
    files = []
    cursor = connection.execute(
        """SELECT retailer, day, event FROM history WHERE (? IS NULL OR day >= ?)
           ORDER BY retailer, day, observed_at, id""", (since, since)
    )
    for (retailer, day), rows in groupby(cursor, key=lambda row: (row[0], row[1])):
        target = root / retailer.replace(":", "%3A") / f"{day}.jsonl.gz"
        target.parent.mkdir(exist_ok=True)
        digest = sha256()
        count = uncompressed = 0
        with target.open("xb") as temp, gzip.GzipFile(
            filename="", fileobj=temp, mode="wb", mtime=0, compresslevel=5
        ) as output:
            for _, _, event in rows:
                line = (event + "\n").encode()
                output.write(line)
                digest.update(line)
                count += 1
                uncompressed += len(line)
        files.append({"path": str(target.relative_to(root)), "events": count,
                      "jsonl_bytes": uncompressed, "gzip_bytes": target.stat().st_size,
                      "jsonl_sha256": digest.hexdigest()})
    (root / "manifest.json").write_text(compact({"version": 1, "partitions": files}) + "\n", encoding="utf-8")
    return files
