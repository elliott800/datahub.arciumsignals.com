"""Data-rate ladder and default polling cadence for time-bar hooks."""
from __future__ import annotations

# Finest -> coarsest. Spot data is kept down to the minute and no finer: seconds bars (S5..S30) are
# never recorded (RATE_SECONDS still knows them, so older series can be read and trimmed).
ALL_DATA_RATES = [
    'M1', 'M2', 'M4', 'M5', 'M10', 'M15', 'M30',
    'H1', 'H2', 'H3', 'H4', 'H6', 'H8', 'H12',
    'D', 'W', 'M',
]

RATE_SECONDS = {
    'S5': 5, 'S10': 10, 'S15': 15, 'S30': 30,
    'M1': 60, 'M2': 120, 'M4': 240, 'M5': 300, 'M10': 600, 'M15': 900, 'M30': 1800,
    'H1': 3600, 'H2': 7200, 'H3': 10800, 'H4': 14400, 'H6': 21600, 'H8': 28800, 'H12': 43200,
    'D': 86400, 'W': 604800, 'M': 2592000,
}


def rate_seconds(data_rate: str) -> int:
    try:
        return RATE_SECONDS[str(data_rate).upper()]
    except KeyError:
        raise ValueError(f'unknown data_rate {data_rate!r}; expected one of {ALL_DATA_RATES}') from None


def periods_needed(data_rate: str, elapsed, cap: int, pad: int = 5) -> int:
    """Bars to request from a 'last N periods' source to cover `elapsed` (timedelta)."""
    n = int(elapsed.total_seconds() // rate_seconds(data_rate)) + pad
    return max(2, min(n, cap))


def default_interval_seconds(data_rate: str) -> int:
    """Check about twice per bar, never faster than 10s, never slower than hourly."""
    return int(max(10, min(rate_seconds(data_rate) / 2, 3600)))


# Seconds per year a market is open, for projecting how many bars a year adds.
FX_OPEN_SECONDS_PER_YEAR = 5 * 86400 * 52.18          # Sun 17:00 -> Fri 17:00 New York
CALENDAR_BARS_PER_YEAR = {'D': 261.0, 'W': 52.18, 'M': 12.0}


def fx_bars_per_year(data_rate: str) -> float:
    """Bars per year for a market trading ~24x5 (forex)."""
    rate = str(data_rate).upper()
    if rate in CALENDAR_BARS_PER_YEAR:
        return CALENDAR_BARS_PER_YEAR[rate]
    return FX_OPEN_SECONDS_PER_YEAR / rate_seconds(rate)
