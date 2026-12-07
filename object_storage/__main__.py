import argparse
import json
import os
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit

from .backends import S3, Local, StorageError, sha256
from .budget import Budget, Limits, Metered
from .forecast import forecast
from .pages import capture_city_market, chain_files
from .releases import Repository, decode


def repository(config_path, allow_s3):
    config = decode(config_path.read_bytes(), "configuration") if config_path else {}
    if not isinstance(config, dict):
        raise TypeError("Configuration must be a JSON object")
    unknown = set(config) - {
        "namespace", "runtime_dir", "limits", "retention_days", "orphan_days",
        "backend", "bucket", "endpoint", "region",
    }
    if unknown:
        raise ValueError(f"Unknown configuration keys: {', '.join(sorted(unknown))}")

    namespace = config.get("namespace", "city-market-shadow")
    default_runtime = Path.home() / ".cache" / "mezol-object-storage"
    runtime = Path(config.get("runtime_dir", default_runtime)).expanduser().resolve()
    runtime.mkdir(mode=0o700, parents=True, exist_ok=True)
    budget = Budget(runtime / "usage.sqlite3", Limits(**config.get("limits", {})), runtime / "STOP")

    name = config.get("backend", "local")
    if name == "local":
        backend = Local(runtime / "objects")
    elif name == "s3":
        if not allow_s3:
            raise ValueError("S3 access requires --allow-s3")
        budget.enabled()
        endpoint = urlsplit(config["endpoint"])
        loopback = endpoint.hostname in {"127.0.0.1", "localhost", "::1"}
        if (
            not endpoint.hostname or endpoint.username is not None or endpoint.password is not None
            or endpoint.path not in {"", "/"} or endpoint.query or endpoint.fragment
            or (endpoint.scheme != "https" and (endpoint.scheme != "http" or not loopback))
        ):
            raise ValueError("Use an HTTPS S3 endpoint, or HTTP on loopback for a local emulator")
        credentials = {
            "aws_access_key_id": os.environ["AWS_ACCESS_KEY_ID"],
            "aws_secret_access_key": os.environ["AWS_SECRET_ACCESS_KEY"],
        }
        if token := os.environ.get("AWS_SESSION_TOKEN"):
            credentials["aws_session_token"] = token
        backend = S3.connect(
            config["bucket"], endpoint.geturl(), config.get("region", "auto"), credentials
        )
    else:
        raise ValueError(f"Unknown backend: {name}")
    return Repository(
        Metered(backend, budget), namespace,
        retention_days=config.get("retention_days", 7), orphan_days=config.get("orphan_days", 2),
    )


def release_files(folder):
    if not folder.is_dir():
        raise ValueError("Release folder does not exist")
    files = {}
    for path in folder.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"Release inputs may not be symlinks: {path}")
        if path.is_file():
            files[path.relative_to(folder).as_posix()] = path
    return files


def verify(repo, previous=False, serving=False):
    snapshot = repo.open_release(previous=previous, serving=serving)
    for name in snapshot.objects:
        repo.read_entry(snapshot, name, serving=serving)
    return {
        "release": snapshot.id, "verified_objects": len(snapshot.objects),
        "bytes": sum(ref.size for ref in snapshot.objects.values()),
    }


def pilot(repo, folder, chain, apply, expected):
    sources = chain_files(folder, chain)
    result = repo.publish(sources, apply=apply, expected_current=expected)
    if apply:
        snapshot = repo.open_release(serving=False)
        if snapshot.id != result["release"] or snapshot.objects.keys() != sources.keys():
            raise StorageError("Shadow publication differs from the input set")
        for name, body in sources.items():
            if repo.read_entry(snapshot, name, serving=False) != body:
                raise StorageError(f"Shadow serving bytes differ for {name}")
        result["verified_objects"] = len(sources)
    return {**result, "chain": chain, "stores": len(sources) - 1, "source_bytes": sum(map(len, sources.values()))}


def main(argv=None):
    parser = argparse.ArgumentParser(description="MeZol isolated shadow release storage")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--allow-s3", action="store_true")
    sub = parser.add_subparsers(dest="action", required=True)
    publish = sub.add_parser("publish", help="Plan or publish a folder grouped by logical object kind")
    publish.add_argument("folder", type=Path)
    pilot_parser = sub.add_parser("pilot", help="Plan or mirror and verify one existing Pages chain")
    pilot_parser.add_argument("folder", type=Path)
    pilot_parser.add_argument("--chain", required=True)
    for command in (publish, pilot_parser):
        command.add_argument("--apply", action="store_true")
        command.add_argument("--expected-current")
    capture = sub.add_parser("capture-city-market", help="Capture a bounded public City Market Pages snapshot")
    capture.add_argument("folder", type=Path)
    predict = sub.add_parser("forecast", help="Project a 30-day Standard R2 workload without connecting")
    for option in (
        "payload-bytes", "objects", "retained", "change-percent", "runs-per-day",
        "daily-users", "cold-reads", "miss-percent",
    ):
        predict.add_argument(f"--{option}", required=True, type=int)
    sub.add_parser("status")
    gc = sub.add_parser("gc")
    gc.add_argument("--apply", action="store_true")
    check = sub.add_parser("verify")
    check.add_argument("--previous", action="store_true")
    read = sub.add_parser("probe", help="Measure a private cold serving read without emitting its bytes")
    read.add_argument("logical_path")
    back = sub.add_parser("rollback")
    back.add_argument("--expected-current", required=True)
    recover = sub.add_parser("recover")
    recover.add_argument("--expected-owner", required=True)
    recover.add_argument("--confirmed-quiescent", required=True, action="store_true")
    args = parser.parse_args(argv)

    start = perf_counter()
    try:
        if args.action == "capture-city-market":
            report = capture_city_market(args.folder)
        elif args.action == "forecast":
            report = forecast(
                args.payload_bytes, args.objects, args.retained, args.change_percent,
                args.runs_per_day, args.daily_users, args.cold_reads, args.miss_percent,
            )
        else:
            repo = repository(args.config, args.allow_s3)
            if args.action == "publish":
                report = repo.publish(
                    release_files(args.folder), apply=args.apply, expected_current=args.expected_current
                )
            elif args.action == "pilot":
                report = pilot(repo, args.folder, args.chain, args.apply, args.expected_current)
            elif args.action == "status":
                report = repo.status()
            elif args.action == "gc":
                report = repo.gc(apply=args.apply)
            elif args.action == "verify":
                report = verify(repo, args.previous)
            elif args.action == "probe":
                snapshot = repo.open_release()
                body = repo.read_entry(snapshot, args.logical_path)
                report = {"release": snapshot.id, "payload_bytes": len(body), "sha256": sha256(body)}
            elif args.action == "rollback":
                report = repo.rollback(args.expected_current)
            else:
                repo.recover(args.expected_owner)
                report = {"cleared_owner": args.expected_owner}
            report["operation_attempts"] = dict(repo.store.attempts)
        report["elapsed_seconds"] = round(perf_counter() - start, 4)
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    except (StorageError, OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
