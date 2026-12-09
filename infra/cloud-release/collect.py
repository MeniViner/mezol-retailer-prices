"""Build a bounded authenticated integration release from the Good Pharm statutory feed."""
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import json
import sys
from zipfile import ZIP_STORED, ZipFile, ZipInfo

from audit import audit
from audit_collect import official_one, write
from object_storage.__main__ import repository
from pilot_promotions import run_shadow
from refresh import CHAINS
from serving.query import Engine, ReleaseReader

SOURCE = 'bina:goodpharm'
STORE = SOURCE + '|0|48'
CANONICAL = 'mezol:store:v1:7290058197699:0:48'
REGION = 'ness-ziona'
MAX_ARCHIVE = 16_000_000


def build(work):
    official = official_one(SOURCE, CHAINS[SOURCE])
    if official['status'] != 'available' or official['gln'] != '7290058197699':
        raise ValueError('Official Good Pharm directory unavailable')
    reports = audit({'chains.json': {SOURCE: CHAINS[SOURCE]},
                     'official-stores.json': {SOURCE: official}}, [], datetime.now(timezone.utc))
    audited = work / 'audit'
    for name in ('health.json', 'identity-registry.json'):
        write(audited / name, reports[name])
    binding = reports['identity-registry.json']['stores'][STORE]
    if binding['canonical_id'] != CANONICAL or binding['identity_status'] != 'resolved':
        raise ValueError('Good Pharm 048 identity unresolved')

    # This workspace is independent of the scheduled Good Pharm 970 shadow.
    staging = work / 'staging'
    result = run_shadow(staging, audited, STORE, REGION)
    repo = repository(staging / 'storage.json', allow_s3=False)
    release = repo.open_release()
    engine = Engine(ReleaseReader(repo, release))
    if result['price_records'] < 1 or list(engine.manifest['regions']) != [REGION]:
        raise ValueError('Empty retailer release')
    observed = datetime.now(timezone.utc)
    price_at = datetime.fromisoformat(result['baseline_at']['price'])
    if not 0 <= (observed - price_at).total_seconds() <= 48 * 3600:
        raise ValueError('Retailer price baseline exceeds the 48-hour publication gate')
    version = sha256(''.join(sorted(row['sha256'] for row in result['files'])).encode()).hexdigest()
    details = {
        'kind': 'retailer_snapshot', 'sources': 1, 'stores': 1, 'store_id': CANONICAL,
        'region': REGION, 'price_records': result['price_records'],
        'promotion_records': result['promotion_records'], 'history_events': result['history_events'],
        'price_baseline_at': result['baseline_at']['price'],
        'promotion_baseline_at': result['baseline_at']['promo'],
    }
    archive = work / 'release.zip'
    if sum(entry.size for entry in release.objects.values()) > MAX_ARCHIVE - 1_000_000:
        raise ValueError('Candidate exceeds archive headroom')
    with ZipFile(archive, 'w', compression=ZIP_STORED) as output:
        output.writestr(ZipInfo('retailer-release.json'), json.dumps(details, sort_keys=True))
        for name in sorted(release.objects):
            output.writestr(ZipInfo(name), repo.read_entry(release, name))
    if archive.stat().st_size > MAX_ARCHIVE:
        raise ValueError('Candidate exceeds transport budget')
    print(json.dumps({**details, 'source_version': version, 'archive_bytes': archive.stat().st_size}))


if __name__ == '__main__':
    build(Path(sys.argv[1]))
