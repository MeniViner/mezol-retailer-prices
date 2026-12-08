"""Run one opt-in C → F → D shadow publication for an audited Good Pharm store."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import monotonic

from israeli_prices import FileType, get_adapter

from audit_identity import split_key
from collector_http import Budget, SafeClient, SourceError
from incremental.engine import Engine
from incremental.feed import MAX_INPUT, parse_feed
from incremental.history import export_partitions
from incremental.model import FILE, ISRAEL, FeedError, Source, compact, instant
from object_storage.__main__ import release_files, repository, verify
from object_storage.backends import StorageError
from retailer_sources import AdapterClient, CHAINS
from serving.build import build
from serving.model import REGION
from serving.query import Engine as ServingEngine, DirectoryReader
from serving.sources import Sources, load

CHAIN = "bina:goodpharm"
HOST = "goodpharm.binaprojects.com"
KINDS = (FileType.PRICE_FULL, FileType.PROMO_FULL, FileType.PRICE, FileType.PROMO)
MAX_DELTA_FILES = 16


def now():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def exclusive(workspace):
    workspace.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (workspace / "run.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise FeedError("A promotion run already holds this workspace") from exc
        yield


def checked_batch(scope, filename, observed_at, data, url=None):
    if len(data) > MAX_INPUT:
        raise FeedError("Input exceeds C's file limit")
    batch = parse_feed(Source(scope[0], scope[1], "retailer", filename, observed_at, url), data)
    if batch.scope != scope or batch.family not in ("price", "promo"):
        raise FeedError("Input differs from the audited pilot scope or file families")
    return batch


def offline(scope, manifest):
    doc = load(manifest)
    if doc.get("schema_version") != 1 or not isinstance(doc.get("files"), list) or not 1 <= len(doc["files"]) <= 40:
        raise FeedError("Expected a bounded v1 capture manifest")
    root = manifest.resolve().parent
    staged = []
    total = 0
    for entry in doc["files"]:
        raw = entry["filename"]
        if not isinstance(raw, str) or not FILE.fullmatch(raw):
            raise FeedError("Invalid capture filename")
        path = (root / raw).resolve()
        if path.parent != root:
            raise FeedError("Capture file leaves its manifest directory")
        with path.open("rb") as stream:
            data = stream.read(MAX_INPUT + 1)
        total += len(data)
        if total > 12_000_000:
            raise FeedError("Capture exceeds the pilot byte budget")
        batch = checked_batch(scope, raw, entry["observed_at"], data, entry.get("url"))
        staged.append((batch, None, {"filename": raw, "bytes": len(data)}))
    return staged, {"mode": "manifest"}


def select_files(adapter, scope, window_end):
    by_kind = {}
    local_end = datetime.fromisoformat(window_end).astimezone(ISRAEL).replace(tzinfo=None)
    for kind in KINDS:
        refs = adapter.iter_files(kind, store_id=scope[-1])
        found = {}
        for ref in refs:
            match = FILE.fullmatch(ref.name)
            if not match or match[2] != scope[1] or not ref.published_at or ref.published_at > local_end:
                continue
            found.setdefault(ref.name, ref)
        by_kind[kind] = sorted(found.values(), key=lambda ref: (ref.published_at, ref.name))
    selected = []
    metadata = {}
    for full, delta in ((FileType.PRICE_FULL, FileType.PRICE), (FileType.PROMO_FULL, FileType.PROMO)):
        one_per_day = {ref.published_at.date(): ref for ref in by_kind[full]}
        baselines = list(one_per_day.values())[-2:]
        incrementals = [ref for ref in by_kind[delta] if baselines and ref.published_at > baselines[0].published_at]
        # The next full repairs omitted older deltas; prioritize a few earlier
        # observations for history and recent updates for the current snapshot.
        older = [ref for ref in incrementals if ref.published_at < baselines[-1].published_at] if baselines else []
        recent = [ref for ref in incrementals if ref not in older]
        limit = MAX_DELTA_FILES
        if len(recent) > limit:
            raise FeedError(f"{delta.value} listing has more post-baseline files than the pilot budget")
        history_limit = min(4, limit - len(recent))
        historical = older[-history_limit:] if history_limit else []
        deltas = historical + recent[-limit:]
        selected.extend(baselines + deltas)
        metadata[full.value] = {"listed": len(by_kind[full]), "selected": [ref.name for ref in baselines]}
        metadata[delta.value] = {"listed": len(by_kind[delta]), "useful_in_window": len(incrementals),
                                 "selected": [ref.name for ref in deltas], "omitted": len(incrementals) - len(deltas)}
    return sorted(selected, key=lambda ref: (ref.published_at, ref.name)), metadata


def live(engine, scope):
    if scope[0] != CHAIN:
        raise FeedError("Live collection is scoped to the audited Good Pharm pilot")
    budget = Budget(requests=42, per_domain=42, bytes_limit=12_000_000, deadline=monotonic() + 65)
    client = SafeClient({HOST}, budget, max_bytes=MAX_INPUT, retries=0)
    adapter = get_adapter(CHAINS[CHAIN]["adapter"], client=AdapterClient(client))
    selected, discovery = select_files(adapter, scope, now())
    # An absent listing is observable separately from an empty complete feed.
    if not selected:
        raise FeedError("The public portal listed no matching pilot files")
    staged = []
    unchanged = []
    for ref in selected:
        resource = sha256(compact([scope, ref.name]).encode()).hexdigest()
        etag, modified = engine.validators(resource)
        headers = {k: value for k, value in (("If-None-Match", etag), ("If-Modified-Since", modified)) if value}
        response = client.get(ref.url, headers=headers)
        if response.status_code == 304 and headers:
            unchanged.append(ref.name)
            continue
        if response.status_code != 200:
            raise FeedError(f"Unexpected file response HTTP {response.status_code}")
        batch = checked_batch(scope, ref.name, now(), response.content, ref.url)
        validators = resource, response.headers.get("ETag"), response.headers.get("Last-Modified")
        staged.append((batch, validators, {"filename": ref.name, "bytes": len(response.content)}))
    return staged, {"mode": "live", "discovery": discovery, "requests": sum(budget.requests.values()),
                    "transfer_bytes": budget.bytes, "http_304": unchanged}


def bind_file(path, document):
    if path.exists():
        if load(path) != document:
            raise FeedError(f"The workspace is already bound by {path.name}")
        return
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        pending = Path(stream.name)
        try:
            stream.write((compact(document) + "\n").encode())
            stream.flush()
            pending.replace(path)
        finally:
            pending.unlink(missing_ok=True)


def run_shadow(workspace, audit_root, store_key, region, *, manifest=None, at=None):
    """Public shadow function. All persisted inputs and D state stay under workspace."""
    started = monotonic()
    source, sub, store = split_key(store_key)
    if not REGION.fullmatch(region):
        raise FeedError("Expected a valid F region slug")
    if manifest is None and source != CHAIN:
        raise FeedError("Live collection is scoped to the audited Good Pharm pilot")
    audited = Sources(audit_root)
    binding = audited.identity(store_key)
    if binding.get("identity_status") != "resolved":
        raise FeedError("The pilot store has no resolved A identity")
    scope = (source, binding["gln"], sub, store)

    workspace = Path(workspace).resolve()
    with exclusive(workspace):
        settings = workspace / "scope.json"
        scope_doc = {"scope": list(scope), "region": region, "canonical_id": binding["canonical_id"]}
        bind_file(settings, scope_doc)
        config = workspace / "storage.json"
        storage_doc = {"backend": "local", "namespace": "promotion-pilot",
                       "runtime_dir": str(workspace / "storage")}
        bind_file(config, storage_doc)
        repo = repository(config, allow_s3=False)
        previous = repo.status()["state"]["current"] or ""
        with Engine(workspace / "incremental.db") as state, TemporaryDirectory(dir=workspace) as temp:
            staged, collection = offline(scope, manifest) if manifest else live(state, scope)
            clock = instant(at or now())
            if clock < max(instant(audited.health["generated_at"]), state.snapshot_clock(scope) or "") or any(
                clock < batch.source.observed_at for batch, _, _ in staged
            ):
                raise FeedError("Run time precedes a source observation")
            statuses = []
            for batch, validators, metrics in sorted(staged, key=lambda row: (
                row[0].published_at, not row[0].full, row[0].kind, row[0].source.filename
            )):
                result = state.apply(batch, validators=validators)
                statuses.append({**metrics, **vars(result), "kind": batch.kind,
                                 "published_at": batch.published_at, "observed_at": batch.source.observed_at,
                                 "sha256": batch.sha256})
            baselines = {family: state.full_publications(family, scope) for family in ("price", "promo")}
            if not all(baselines.values()):
                raise FeedError("Both PriceFull and PromoFull are required before first publication")
            expired = state.expire(clock)
            root = Path(temp)
            history = export_partitions(state.db, root / "history")
            data = [record for family in baselines for record in state.current(family, scope)]
            source_clocks = [record["observed_at"] for record in data]
            data_clock = state.snapshot_clock(scope)
            generated_at = max(instant(audited.health["generated_at"]), data_clock or "", *source_clocks)
            if generated_at > clock:
                raise FeedError("Run time precedes the existing incremental state")
            target = root / "incremental" / source.replace(":", "-") / f"{sub}-{store}.json"
            target.parent.mkdir(parents=True)
            target.write_text(compact({
                "schema": 1, "scope": list(scope), "price_baseline_at": baselines["price"][-1],
                "promotion_baseline_at": baselines["promo"][-1], "records": data,
            }))
            output = root / "release"
            inputs = Sources(audit_root, incremental=root / "incremental", history=root / "history")
            build(inputs, {region: [store_key]}, output, as_of=generated_at)
            ServingEngine(DirectoryReader(output))  # Validate the candidate's F manifest before mutation.
            objects = release_files(output)
            objects.update({f"history/{name}": path for name, path in release_files(root / "history").items()})
            released = repo.publish(objects, apply=True, expected_current=previous)
            verified = verify(repo)
            if verified["release"] != released["release"] or verified["verified_objects"] != len(objects):
                raise FeedError("D verification did not confirm the published candidate")
            days = {family: sorted({datetime.fromisoformat(value).astimezone(ISRAEL).date().isoformat()
                                   for value in values}) for family, values in baselines.items()}
            return {"schema_version": 1, "status": "verified", "run_at": clock, "generated_at": generated_at,
                    **scope_doc, "baseline_days": days, "baseline_at": {k: v[-1] for k, v in baselines.items()},
                    "files": statuses, "collection": collection, "expirations": expired,
                    "price_records": sum(record["family"] == "price" for record in data),
                    "promotion_records": sum(record["family"] == "promo" for record in data),
                    "history_events": sum(part["events"] for part in history),
                    "history_gzip_bytes": sum(part["gzip_bytes"] for part in history),
                    "publication": released, "verification": verified, "storage_config": str(config),
                    "elapsed_seconds": round(monotonic() - started, 3)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", required=True, type=Path)
    parser.add_argument("--audit", required=True, type=Path)
    parser.add_argument("--store-key", required=True)
    parser.add_argument("--region", required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--live", action="store_true")
    source.add_argument("--manifest", type=Path)
    parser.add_argument("--at", help="Optional recorded UTC decision time for local replay")
    args = parser.parse_args(argv)
    if args.live and args.at:
        parser.error("--at is only available for local replay")
    try:
        result = run_shadow(args.workspace, args.audit, args.store_key, args.region,
                            manifest=args.manifest, at=args.at)
    except (ValueError, KeyError, TypeError, OSError, StorageError) as exc:
        print(compact({"schema_version": 1, "status": "failed", "error": type(exc).__name__,
                       "error_code": exc.code if isinstance(exc, SourceError) else None,
                       "http_status": exc.status if isinstance(exc, SourceError) else None,
                       "detail": str(exc) if isinstance(exc, (FeedError, StorageError)) else None}))
        return 2
    print(compact(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
