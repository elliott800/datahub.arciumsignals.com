"""Trading sessions for hooks that should only run while a market is open (a hook's `session` param).

    us_regular   NYSE/Nasdaq regular hours, 09:30-16:00 America/New_York, Monday-Friday, closed on NYSE holidays
                 (early closes at 13:00 on the listed half days)

seconds_until_open(session) is 0 while the session is open (or for no / an unknown session), else the seconds
to the next open, so the scheduler can sleep a hook until then instead of fetching unchanged data.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
OPEN, CLOSE, HALF_CLOSE = time(9, 30), time(16, 0), time(13, 0)

# NYSE full-day closures and 13:00 early closes (published calendars). Extend each year.
HOLIDAYS = {date(y, m, d) for y, m, d in (
    (2026, 1, 1), (2026, 1, 19), (2026, 2, 16), (2026, 4, 3), (2026, 5, 25), (2026, 6, 19), (2026, 7, 3),
    (2026, 9, 7), (2026, 11, 26), (2026, 12, 25),
    (2027, 1, 1), (2027, 1, 18), (2027, 2, 15), (2027, 3, 26), (2027, 5, 31), (2027, 6, 18), (2027, 7, 5),
    (2027, 9, 6), (2027, 11, 25), (2027, 12, 24),
)}
HALF_DAYS = {date(2026, 11, 27), date(2026, 12, 24), date(2027, 11, 26)}


def _trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in HOLIDAYS


def _close(d: date) -> time:
    return HALF_CLOSE if d in HALF_DAYS else CLOSE


def is_open(session: str | None, now: datetime | None = None) -> bool:
    return seconds_until_open(session, now) == 0


def seconds_until_open(session: str | None, now: datetime | None = None) -> int:
    if session != 'us_regular':
        return 0
    t = (now or datetime.now(NY)).astimezone(NY)
    d = t.date()
    if _trading_day(d) and OPEN <= t.time() < _close(d):
        return 0
    if not (_trading_day(d) and t.time() < OPEN):          # after today's close or not a trading day
        d += timedelta(days=1)
        while not _trading_day(d):
            d += timedelta(days=1)
    nxt = datetime.combine(d, OPEN, tzinfo=NY)
    return max(1, int((nxt - t).total_seconds()))
