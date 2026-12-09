"""Capture a small, explicit sample from the existing public Pages feed."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from urllib.request import build_opener

from audit import strict_json, verify_shard
from audit_collect import BASE
from audit_identity import split_key
from object_storage.backends import IntegrityError, sha256
from object_storage.pages import NoRedirect
from object_storage.releases import encode

REGIONS = {
    "ashkelon": ["laib:victory|1|41", "laib:victory|1|52", "laib:victory|1|95",
                 "netivhesed:netivhesed|2|274"],
    "beer-sheva": ["laib:mshuk|1|1", "laib:mshuk|1|58", "laib:victory|1|68"],
    "netanya": ["laib:mshuk|3|262"],
    "hod-hasharon": ["bina:citymarketkiryatgat|0|10"],
    "tel-aviv": ["shufersal:shufersal|1|7"],
}
MAX_CAPTURE_BYTES = 5_000_000


def capture(root):
    root.mkdir(parents=True, exist_ok=False)
    started = perf_counter()
    requests = {}
    opener = build_opener(NoRedirect())

    def download(relative):
        remaining = MAX_CAPTURE_BYTES - sum(ref["size"] for ref in requests.values())
        limit = min(2_000_000, remaining)
        with opener.open(BASE + relative, timeout=15) as response:
            body = response.read(limit + 1)
        if len(body) > limit:
            raise IntegrityError("Public sample exceeded its byte budget")
        requests[relative] = {"sha256": sha256(body), "size": len(body)}
        path = root / relative
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(body)
        return body

    indexes = {}
    for key in sorted({key for keys in REGIONS.values() for key in keys}):
        source, sub, number = split_key(key)
        folder = source.replace(":", "-")
        if folder not in indexes:
            indexes[folder] = strict_json(download(f"{folder}/index.json"))["stores"]
        entry = indexes[folder][key]
        download(f"{folder}/{sub}-{number}.gz")
        result = verify_shard(root, key, entry)
        if result["availability"] != "verified":
            raise ValueError(f"{key}: {result}")
    (root / "regions.json").write_bytes(encode(REGIONS))
    (root / "capture.json").write_bytes(encode({
        "origin": BASE, "captured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "seconds": round(perf_counter() - started, 3), "requests": requests,
    }))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    capture(parser.parse_args().output)
