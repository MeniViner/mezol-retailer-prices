"""Build and query a MeZol serving snapshot without starting a server."""
import argparse
from pathlib import Path

from incremental.model import compact
from object_storage.__main__ import repository

from .build import build
from .query import DirectoryReader, Engine, ReleaseReader
from .sources import Sources, load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    assemble = commands.add_parser("build")
    assemble.add_argument("--audit", type=Path, required=True)
    assemble.add_argument("--regions", type=Path, required=True)
    assemble.add_argument("--pages", type=Path)
    assemble.add_argument("--store-directory", type=Path, help="Optional dated national directory for matching city codes")
    assemble.add_argument("--incremental", type=Path)
    assemble.add_argument("--history", type=Path)
    assemble.add_argument("--as-of", required=True)
    assemble.add_argument("output", type=Path)
    query = commands.add_parser("query")
    source = query.add_mutually_exclusive_group(required=True)
    source.add_argument("--directory", type=Path)
    source.add_argument("--storage-config", type=Path)
    query.add_argument("request", type=Path)
    args = parser.parse_args()
    if args.command == "build":
        sources = Sources(args.audit, pages=args.pages, incremental=args.incremental, history=args.history,
                          store_directory=args.store_directory)
        result = build(sources, load(args.regions), args.output, as_of=args.as_of)
    else:
        reader = (DirectoryReader(args.directory) if args.directory is not None
                  else ReleaseReader(repository(args.storage_config, allow_s3=False)))
        result = Engine(reader).execute(load(args.request))
    print(compact(result))


if __name__ == "__main__":
    main()
