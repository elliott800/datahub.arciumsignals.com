"""Trading sessions for hooks that should only run while a market is open (a hook's `session` param).

    us_regular   NYSE/Nasdaq regular hours, 09:30-16:00 America/New_York, Monday-Friday, closed on NYSE holidays
                 (early closes at 13:00 on the listed half days)
    us_close     once per trading day, at the end of the US session: AFTER_CLOSE after the close (16:15, or 13:15
                 on half days). A hook is due from then until the next session opens, so one that missed it (the
                 hub was down) still records that day's end-of-day data before the next open.
    rome_midnight  once a day at 00:00 Europe/Rome (Vatican time): after the US close and before the next US open,
                 inside the futures' daily break. Always due; after a run the next is the next 00:00 Rome.

seconds_until_open(session) is 0 while a hook may run (the session is open; for us_close, its end-of-day window;
always for no / an unknown session), else the seconds until it may, so the scheduler sleeps the hook until then.
seconds_until_next(session) is how long after a run the next one is due: None for a session with no fixed time
(the hook's interval applies), the next trading day's end of day for us_close.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
ROME = ZoneInfo('Europe/Rome')
OPEN, CLOSE, HALF_CLOSE = time(9, 30), time(16, 0), time(13, 0)
AFTER_CLOSE = timedelta(minutes=15)            # quotes settle after the closing auction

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


def _next_trading_day(d: date) -> date:
    d += timedelta(days=1)
    while not _trading_day(d):
        d += timedelta(days=1)
    return d


def _end_of_day(d: date) -> datetime:
    return datetime.combine(d, _close(d), tzinfo=NY) + AFTER_CLOSE


def _eod_day(t: datetime) -> date | None:
    """The trading day whose end-of-day window (close + AFTER_CLOSE until the next open) t is in, or None."""
    d = t.date()
    while not _trading_day(d):                  # the last trading day at or before t
        d -= timedelta(days=1)
    if t < _end_of_day(d):
        return None
    return d if t < datetime.combine(_next_trading_day(d), OPEN, tzinfo=NY) else None


def _next_end_of_day(t: datetime) -> datetime:
    """The first end-of-day time after t that is not t's own window."""
    d = t.date() if _trading_day(t.date()) else _next_trading_day(t.date())
    while _end_of_day(d) <= t:
        d = _next_trading_day(d)
    return _end_of_day(d)


def seconds_until_open(session: str | None, now: datetime | None = None) -> int:
    if session == 'us_close':
        t = (now or datetime.now(NY)).astimezone(NY)
        return 0 if _eod_day(t) else max(1, int((_next_end_of_day(t) - t).total_seconds()))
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


def last_rome_midnight(now: datetime | None = None) -> datetime:
    """The most recent 00:00 Rome at or before `now` (tz-aware)."""
    t = (now or datetime.now(ROME)).astimezone(ROME)
    return datetime.combine(t.date(), time(0, 0), tzinfo=ROME)


def next_rome_midnight(now: datetime | None = None) -> datetime:
    """The next 00:00 Rome after `now` (a calendar day on, so summer-time changes keep it at midnight)."""
    return datetime.combine(last_rome_midnight(now).date() + timedelta(days=1), time(0, 0), tzinfo=ROME)


def seconds_until_next(session: str | None, now: datetime | None = None) -> int | None:
    """After a run: the seconds until the next one is due (None: the hook's interval applies)."""
    if session == 'rome_midnight':
        t = now or datetime.now(ROME)
        return max(60, int((next_rome_midnight(t) - t.astimezone(ROME)).total_seconds()))
    if session != 'us_close':
        return None
    t = (now or datetime.now(NY)).astimezone(NY)
    day = _eod_day(t)
    nxt = _end_of_day(_next_trading_day(day)) if day else _next_end_of_day(t)
    return max(60, int((nxt - t).total_seconds()))
