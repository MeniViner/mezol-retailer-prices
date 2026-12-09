"""Import the existing one-chain Pages file layout without rewriting payloads."""

import re
from pathlib import Path
from urllib.request import HTTPRedirectHandler, build_opener

from .backends import IntegrityError, sha256
from .releases import decode, digest, read_source

CITY_MARKET = "bina:citymarketkiryatgat"
CITY_PAGES = "https://meniviner.github.io/mezol-retailer-prices/bina-citymarketkiryatgat/"


def _shards(index, chain):
    data = decode(index, "Pages index")
    if not isinstance(data, dict) or not isinstance(data.get("stores"), dict) or not data["stores"]:
        raise IntegrityError("Pages index has no stores")
    paths = {}
    for identity, row in data["stores"].items():
        key = re.fullmatch(re.escape(chain) + r"\|([0-9]{1,12})\|([0-9]{1,12})", identity)
        if key is None or not isinstance(row, dict) or not digest(row.get("sha256")):
            raise IntegrityError(f"Invalid Pages store entry: {identity!r}")
        path = f"{int(key[1])}-{int(key[2])}.gz"
        if path in paths:
            raise IntegrityError(f"Colliding Pages shard name: {path}")
        paths[path] = row["sha256"]
    return paths


def chain_files(folder, chain):
    folder = Path(folder)
    if folder.name != chain.replace(":", "-"):
        raise ValueError("The folder must use the existing GitHub Pages name for this chain")
    index = read_source(folder / "index.json")
    files = {f"serving/{folder.name}/index.json": index}
    for name, checksum in _shards(index, chain).items():
        body = read_source(folder / name)
        if sha256(body) != checksum:
            raise IntegrityError(f"Pages shard checksum mismatch: {name}")
        files[f"serving/{folder.name}/{name}"] = body
    return files


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def capture_city_market(folder):
    """Fetch one pinned public chain, with a bounded request count and payload."""
    folder = Path(folder)
    if folder.name != CITY_MARKET.replace(":", "-") or folder.exists():
        raise ValueError("Use a new folder named bina-citymarketkiryatgat")
    opener = build_opener(NoRedirect())

    def download(name, limit):
        with opener.open(CITY_PAGES + name, timeout=15) as response:
            body = response.read(limit + 1)
        if len(body) > limit:
            raise IntegrityError(f"Public Pages payload exceeds limit: {name}")
        return body

    index = download("index.json", 256_000)
    shards = _shards(index, CITY_MARKET)
    if len(shards) > 60:
        raise IntegrityError("Snapshot exceeds the 60-shard pilot limit")
    files = {"index.json": index}
    remaining = 20_000_000 - len(index)
    for name, checksum in sorted(shards.items()):
        body = download(name, min(2_000_000, remaining))
        if sha256(body) != checksum:
            raise IntegrityError(f"Public Pages changed during capture: {name}")
        files[name] = body
        remaining -= len(body)
    folder.mkdir()
    for name, body in files.items():
        (folder / name).write_bytes(body)
    return {"stores": len(shards), "bytes": 20_000_000 - remaining, "requests": len(files)}
