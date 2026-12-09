"""Validate the immutable pilot plan and map its 28 nominal slots to UTC."""
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import re
from zoneinfo import ZoneInfo

from audit import stamp, strict_json

CHAIN = 'bina:goodpharm'
GLN = '7290058197699'
SUBCHAIN = '0'
STORE = '970'
KEY = f'{CHAIN}|{SUBCHAIN}|{STORE}'
CANONICAL = f'mezol:store:v1:{GLN}:{SUBCHAIN}:{STORE}'
REGION = 'pilot-goodpharm-970'
BARCODE = '3014260283254'
QUANTITY = 2
ZONE = ZoneInfo('Asia/Jerusalem')
SCOPE = [CHAIN, GLN, SUBCHAIN, STORE]


def instant(clock):
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise ValueError('Expected a timezone-aware clock')
    return clock.astimezone(timezone.utc)


def iso(clock):
    return instant(clock).isoformat()


@dataclass(frozen=True)
class Slot:
    id: str
    start: datetime
    deadline: datetime
    local_date: str

    def fields(self):
        return {'slot_id': self.id, 'scheduled_at': iso(self.start), 'grace_ends_at': iso(self.deadline),
                'local_date': self.local_date}


@dataclass(frozen=True)
class Plan:
    digest: str
    baseline: dict
    limits: dict
    slots: tuple
    restart: dict | None = None

    @classmethod
    def read(cls, path):
        payload = path.read_bytes()
        data = strict_json(payload)
        if (type(data['schema_version']) is not int or data['schema_version'] != 1 or data['timezone'] != ZONE.key or data['shadow_only'] is not True
                or data['storage_backend'] != 'local' or data['slot_times'] != ['09:15', '19:15']
                or data['counted_slots'] != 28 or data['slot_grace_minutes'] != 60):
            raise ValueError('Unexpected pilot plan version, schedule, or execution mode')
        expected = dict(chain=CHAIN, gln=GLN, subchain_id=SUBCHAIN, store_id=STORE, legacy_key=KEY,
                        canonical_id=CANONICAL, region=REGION)
        if data['cohort'] != [expected] or len(data['reference_cases']) != 1:
            raise ValueError('Unexpected fixed pilot cohort')
        reference = data['reference_cases'][0]
        if reference['barcode'] != BARCODE or type(reference['quantity']) is not int or reference['quantity'] != QUANTITY:
            raise ValueError('Unexpected fixed pilot reference case')
        first, last = (date.fromisoformat(data[field]) for field in ('first_date', 'last_date'))
        if (last-first).days != 13:
            raise ValueError('A pilot must cover precisely fourteen days')
        baseline = data['baseline_heads']
        if set(baseline) != {'mezol-retailer-prices', 'mezol-ashkelon-feed', 'MeZol'} or not all(
            isinstance(value, str) and re.fullmatch(r'[a-f0-9]{40}', value) for value in baseline.values()
        ):
            raise ValueError('Expected three pinned Git heads')
        limits = data['limits']
        if (type(limits['request_count_per_slot']) is not int or not 1 <= limits['request_count_per_slot'] <= 32
                or type(limits['download_bytes_per_slot']) is not int
                or not 1 <= limits['download_bytes_per_slot'] <= 20_000_000
                or type(limits['min_domain_interval_seconds']) not in (int, float)
                or not 1.1 <= limits['min_domain_interval_seconds'] <= 30):
            raise ValueError('Invalid one-branch collection limits')
        slots = []
        for offset in range(14):
            day = first+timedelta(days=offset)
            for hour in map(time.fromisoformat, data['slot_times']):
                local = datetime.combine(day, hour, ZONE)
                start = instant(local)
                slots.append(Slot(local.strftime('%Y%m%d-%H%M'), start, start+timedelta(hours=1), day.isoformat()))
        restart = data.get('restart')
        if 'restart' in data:
            if (not isinstance(restart, dict) or not stamp(restart.get('created_at'))
                    or stamp(restart['created_at']) >= slots[0].start
                    or not re.fullmatch('[a-f0-9]{40}', str(restart.get('implementation_head')))
                    or any(not re.fullmatch('[a-f0-9]{64}', str(restart.get(key)))
                           for key in ('prior_plan_sha256', 'prior_status_sha256'))):
                raise ValueError('Invalid prospective restart binding')
        return cls(sha256(payload).hexdigest(), baseline, limits, tuple(slots), restart)
