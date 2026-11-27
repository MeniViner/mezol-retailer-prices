"""Check every branch shard before replacing the previous public site."""
from pathlib import Path
import hashlib
import json

site = Path("site")
chains = json.loads(Path("chains.json").read_text())
total = 0
for chain in chains:
    folder = site / chain.replace(":", "-")
    entries = json.loads((folder/"index.json").read_bytes())["stores"]
    for key, row in entries.items():
        prefix, sub, num = key.split("|")
        path = folder / f"{int(sub)}-{int(num)}.gz"
        if prefix != chain or hashlib.sha256(path.read_bytes()).hexdigest() != row["sha256"]:
            raise ValueError(key)
    total += len(entries)
if not total: raise ValueError("No publishable branches")
size = sum(f.stat().st_size for f in site.rglob("*") if f.is_file())
if size > 950_000_000: raise ValueError("Publication exceeds Pages size allowance")
print(total, "branch files,", size, "bytes")
(site/"index.html").write_text(f'<meta charset="utf-8"><title>MeZol</title><p>MeZol · {total} branch price files</p>')
