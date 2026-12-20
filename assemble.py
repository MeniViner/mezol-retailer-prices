"""Assemble a publishable site from possibly partial fetch results.

Runs after the fetch matrix even when some retailer jobs failed. Missing
retailers are seeded from the previously published site with retry and hash
verification, so the published site stays complete and the stale retailers
are marked explicitly in site/manifest.json instead of silently mixing
with fresh data.

Publication is refused, by exiting nonzero before publish.py runs, when:
- more than MAX_FAILED_CHAINS retailers failed in this run, or
- a retailer that was present in the previous publication cannot be seeded.

The threshold is a policy decision: publishing fresh prices for most
retailers with clearly marked stale ones for the rest, versus freezing the
whole site until every retailer succeeds in the same run.
"""
import hashlib
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from resilience import FetchError, fetch_json_dict, fetch_verified, log_error

ROOT = Path("site")
CHAINS = json.loads(Path(__file__).with_name("chains.json").read_text())
BASE = os.environ.get("MEZOL_BASE_URL", "https://meniviner.github.io/mezol-retailer-prices/")
MAX_FAILED_CHAINS = 11


def folder_name(chain):
    return chain.replace(":", "-")


def load_index(path):
    try:
        parsed = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    if not isinstance(parsed, dict) or not isinstance(parsed.get("stores"), dict):
        return None
    return parsed


def branch_path(chain, key):
    _, sub, num = key.split("|")
    return ROOT / folder_name(chain) / f"{int(sub)}-{int(num)}.gz"


def seed_chain(client, chain):
    """Restore a missing retailer from the previous publication.

    Returns "seeded" when the previous index and every branch file were
    restored and hash verified, "absent" when the retailer was never
    published (previous index is 404), and "failed" otherwise.
    """
    folder = ROOT / folder_name(chain)
    url = BASE + folder.name + "/index.json"
    try:
        previous = fetch_json_dict(client, url, event="seed-index")
    except FetchError:
        return "failed"
    if previous is None:
        return "absent"
    stores = previous.get("stores")
    if not isinstance(stores, dict):
        log_error("seed-index", url, ValueError("previous index has no stores object"))
        return "failed"
    folder.mkdir(parents=True, exist_ok=True)
    for key, row in stores.items():
        try:
            path = branch_path(chain, key)
            if path.exists() and hashlib.sha256(path.read_bytes()).hexdigest() == row["sha256"]:
                continue
            data = fetch_verified(
                client, BASE + folder.name + "/" + path.name, row["sha256"],
                event="seed-branch",
            )
            path.write_bytes(data)
        except (FetchError, KeyError, TypeError, ValueError, OSError):
            return "failed"
    (folder / "index.json").write_bytes(
        json.dumps(previous, ensure_ascii=False, separators=(",", ":")).encode()
    )
    return "seeded"


def chain_manifest(chain, status, index, today):
    stores = (index or {}).get("stores", {})
    fresh = sum(1 for row in stores.values()
                if str(row.get("checkedAt", ""))[:10] == today)
    stamps = sorted(str(row.get("stamp", "")) for row in stores.values() if row.get("stamp"))
    return {
        "status": status,
        "branches": len(stores),
        "freshBranches": fresh if status == "fresh" else 0,
        "staleBranches": len(stores) - fresh if status == "fresh" else len(stores),
        "oldestStamp": stamps[0] if stamps else None,
        "newestStamp": stamps[-1] if stamps else None,
    }


def assemble(client=None, root=ROOT, chains=CHAINS, max_failed=MAX_FAILED_CHAINS):
    """Seed missing retailers and write site/manifest.json.

    Returns the manifest dict. Raises SystemExit with a message when the
    failure threshold is exceeded or a previously published retailer
    cannot be seeded, so the workflow stops before publishing.
    """
    global ROOT
    previous_root = ROOT
    ROOT = root
    try:
        return _assemble(client, chains, max_failed)
    finally:
        ROOT = previous_root


def _assemble(client, chains, max_failed):
    now = datetime.now(ZoneInfo("Asia/Jerusalem"))
    today = now.date().isoformat()
    own_client = client is None
    if own_client:
        client = httpx.Client(
            follow_redirects=True, timeout=20,
            headers={"User-Agent": "MeZol/1.0 (public retailer price feeds)"},
        )
    try:
        present, missing = {}, []
        for chain in chains:
            index = load_index(ROOT / folder_name(chain) / "index.json")
            if index is None:
                missing.append(chain)
            else:
                present[chain] = index
        if len(missing) > max_failed:
            raise SystemExit(
                f"Refusing to publish: {len(missing)} of {len(chains)} retailers "
                f"failed, above the threshold of {max_failed}: {', '.join(sorted(missing))}"
            )
        manifest_chains = {
            chain: chain_manifest(chain, "fresh", index, today)
            for chain, index in present.items()
        }
        unseedable = []
        for chain in missing:
            outcome = seed_chain(client, chain)
            if outcome == "seeded":
                index = load_index(ROOT / folder_name(chain) / "index.json")
                manifest_chains[chain] = chain_manifest(chain, "stale-seeded", index, today)
            elif outcome == "absent":
                folder = ROOT / folder_name(chain)
                folder.mkdir(parents=True, exist_ok=True)
                (folder / "index.json").write_bytes(b'{"stores":{},"aliases":{}}')
                manifest_chains[chain] = chain_manifest(chain, "failed-unpublished", None, today)
            else:
                unseedable.append(chain)
        if unseedable:
            raise SystemExit(
                "Refusing to publish: previously published retailers could not "
                f"be seeded from the previous site: {', '.join(sorted(unseedable))}"
            )
        manifest = {
            "generatedAt": now.isoformat(timespec="seconds"),
            "totalChains": len(chains),
            "failedChains": sorted(missing),
            "maxFailedChains": max_failed,
            "chains": {chain: manifest_chains[chain] for chain in sorted(manifest_chains)},
        }
        ROOT.mkdir(parents=True, exist_ok=True)
        (ROOT / "manifest.json").write_bytes(
            json.dumps(manifest, ensure_ascii=False, indent=1).encode()
        )
        print(
            f"assemble: {len(present)} fresh, {len(missing)} seeded or unpublished, "
            f"threshold {max_failed}",
            flush=True,
        )
        return manifest
    finally:
        if own_client:
            client.close()


if __name__ == "__main__":
    sys.exit(0 if assemble() else 1)
