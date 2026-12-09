"""Entry point for the opt-in incremental pilot."""
import argparse
from datetime import date
from pathlib import Path
import sqlite3
import sys
from time import perf_counter

from .engine import Engine
from .feed import MAX_INPUT, parse_feed
from .history import export_partitions
from .model import FeedError, Source, compact
from .retrieval import fetch


def read_file(path):
    with path.open("rb") as stream:
        content = stream.read(MAX_INPUT + 1)
    if len(content) > MAX_INPUT:
        raise FeedError("File exceeds input limit")
    return content


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    ingest = commands.add_parser("ingest", help="Apply one locally captured file")
    ingest.add_argument("file", type=Path)
    ingest.add_argument("--observed-at", required=True)
    ingest.add_argument("--source-url", help="Optional URL for provenance")
    remote = commands.add_parser("fetch", help="Conditionally GET one collector-resolved public URL")
    remote.add_argument("url")
    remote.add_argument("--filename", required=True)
    remote.add_argument("--allow-host", required=True, action="append")
    for command in (ingest, remote):
        command.add_argument("--retailer", required=True)
        command.add_argument("--provider", required=True)
        command.add_argument("--gln", required=True)
    expiry = commands.add_parser("expire", help="Record validity expirations as of an observation time")
    expiry.add_argument("--at", required=True)
    current = commands.add_parser("current", help="Print scoped current records as JSON Lines")
    current.add_argument("family", choices=("stores", "price", "promo"))
    current.add_argument("scope", nargs="+")
    current.add_argument("--include-expired", action="store_true")
    history = commands.add_parser("history", help="Export change-only partitions to a new directory")
    history.add_argument("directory", type=Path)
    history.add_argument("--since", type=date.fromisoformat)
    args = parser.parse_args(argv)
    try:
        with Engine(args.db) as engine:
            if args.command == "ingest":
                source = Source(args.retailer, args.gln, args.provider,
                                args.file.name, args.observed_at, args.source_url)
                content = read_file(args.file)
                started = perf_counter()
                batch = parse_feed(source, content)
                parse_seconds = perf_counter() - started
                result = engine.apply(batch)
                print(compact({**vars(result), "bytes": len(content), "scope": batch.scope,
                               "sha256": batch.sha256, "parse_seconds": parse_seconds}))
                return int(result.status == "needs_baseline")
            if args.command == "fetch":
                result = fetch(engine, retailer=args.retailer, gln=args.gln, provider=args.provider,
                               filename=args.filename, url=args.url, allowed_hosts=args.allow_host)
                print(compact(result))
                return int(result["status"] == "needs_baseline")
            if args.command == "expire":
                print(compact({"expirations": engine.expire(args.at)}))
            elif args.command == "history":
                print(compact(export_partitions(engine.db, args.directory,
                                               args.since.isoformat() if args.since else None)))
            else:
                expected = 3 if args.family == "stores" else 4
                if len(args.scope) != expected:
                    raise FeedError(f"Expected {expected} scope components for {args.family}")
                for row in engine.current(args.family, args.scope, include_expired=args.include_expired):
                    print(compact(row))
    except (FeedError, OSError, sqlite3.Error) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
