"""Replay verified local originals into a new local directory. Never update a live pointer."""
from argparse import ArgumentParser
from datetime import datetime
from pathlib import Path

from ashkelon import REPLAY_SOURCES, assemble, now, partition_key
from publish_regional import describe, manifest_bytes


def replay(capture, output, as_of=None):
    """Replay one immutable capture at a recorded as-of instant.

    The clock only bounds replay validity (capture observed_at and source
    publication windows are checked against it); original observation and
    publication timestamps in the capture are never altered, and a
    historical replay does not claim current live freshness.
    """
    output.mkdir()
    clock = as_of or now()
    if clock.tzinfo is None:
        raise ValueError('Replay as-of timestamp must carry a timezone')
    regions = {}
    for source in REPLAY_SOURCES:
        path = output / (partition_key(source) + '.zip')
        result = assemble(capture, path, clock, source=source, witness_capture=capture, reviewed=True)
        regions.update([describe(path, clock)])
        print(source, result['price_records'], result['package_witnesses'])
    (output / 'manifest.json').write_bytes(manifest_bytes(regions))
    return clock


def parse_as_of(value):
    try:
        clock = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f'Invalid replay as-of timestamp: {value!r}') from exc
    if clock.tzinfo is None:
        raise ValueError('Replay as-of timestamp must carry a timezone')
    return clock


if __name__ == '__main__':
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--as-of', type=parse_as_of, default=None,
                        help='Recorded replay instant (ISO 8601 with timezone); '
                             'defaults to now for a fresh capture')
    args = parser.parse_args()
    replay(args.capture, args.output, as_of=args.as_of)
