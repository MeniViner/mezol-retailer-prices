"""Deterministic, compact history partitions from the local transactional ledger."""
import gzip
from itertools import groupby
import os
from pathlib import Path
import tempfile

from .model import compact


def export_partitions(connection, root, since=None):
    """Export to a fresh directory, one gzip JSONL file per retailer and UTC day."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    files = []
    cursor = connection.execute(
        """SELECT retailer, day, event FROM history WHERE (? IS NULL OR day >= ?)
           ORDER BY retailer, day, observed_at, id""", (since, since)
    )
    for (retailer, day), rows in groupby(cursor, key=lambda row: (row[0], row[1])):
        target = root / retailer.replace(":", "%3A") / f"{day}.jsonl.gz"
        target.parent.mkdir(exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temp:
            path = Path(temp.name)
            try:
                with gzip.GzipFile(filename="", fileobj=temp, mode="wb", mtime=0, compresslevel=5) as output:
                    count = 0
                    uncompressed = 0
                    for _, _, event in rows:
                        line = (event + "\n").encode()
                        output.write(line)
                        count += 1
                        uncompressed += len(line)
                temp.flush()
                os.replace(path, target)
            finally:
                path.unlink(missing_ok=True)
        files.append({"path": str(target.relative_to(root)), "events": count,
                      "jsonl_bytes": uncompressed, "gzip_bytes": target.stat().st_size})
    (root / "manifest.json").write_text(compact({"version": 1, "partitions": files}) + "\n", encoding="utf-8")
    return files
