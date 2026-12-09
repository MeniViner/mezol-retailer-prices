"""Resolve the nominal Israel-local slot for a scheduled or recovery run."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

ZONE = ZoneInfo('Asia/Jerusalem')


def resolve(schedule, requested, known, now):
    local = now.astimezone(ZONE)
    if schedule:
        if requested or schedule not in known:
            raise ValueError('Invalid scheduled slot')
        hour, minute = map(int, schedule.split(':'))
        instant = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if instant > local:
            instant -= timedelta(days=1)
        return instant.strftime('%Y%m%d%H:%M')
    if requested:
        instant = datetime.strptime(requested, '%Y%m%d%H:%M').replace(tzinfo=ZONE)
        if (instant.strftime('%Y%m%d%H:%M') != requested or requested[8:] not in known
                or not local-timedelta(days=2) <= instant <= local):
            raise ValueError('Invalid recovery slot')
    return requested or None
