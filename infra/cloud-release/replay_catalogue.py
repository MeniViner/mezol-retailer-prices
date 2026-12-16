"""Replay verified local originals into a new local directory. Never update a live pointer."""
from argparse import ArgumentParser
from pathlib import Path

from ashkelon import REPLAY_SOURCES, assemble, now, partition_key
from publish_regional import describe, manifest_bytes


def replay(capture, output):
    output.mkdir()
    clock = now()
    regions = {}
    for source in REPLAY_SOURCES:
        path = output / (partition_key(source) + '.zip')
        result = assemble(capture, path, clock, source=source, witness_capture=capture, reviewed=True)
        regions.update([describe(path, clock)])
        print(source, result['price_records'], result['package_witnesses'])
    (output / 'manifest.json').write_bytes(manifest_bytes(regions))


if __name__ == '__main__':
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    replay(args.capture, args.output)
