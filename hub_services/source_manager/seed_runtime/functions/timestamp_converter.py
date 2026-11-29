#timestamp_converter.py
from datetime import datetime, timezone
import re

def to_utc_iso8601(ts: str) -> str:
    """
    Parse an ISO 8601 timestamp string and return an ISO 8601 UTC timestamp.
    Examples accepted: "2023-04-13T15:30:00Z", "2023-04-13T15:30:00+02:00",
    "2023-04-13T15:30:00.123456-07:00", "20230413T153000Z", "2023-04-13 15:30:00".
    Returned format: "YYYY-MM-DDTHH:MM:SS.ssssssZ" (microseconds omitted if zero).
    """
    ts = ts.strip()

    # Accept space between date and time
    ts = ts.replace(" ", "T")

    # If no timezone info, assume local offset naive -> treat as naive UTC
    # (modify if you want to assume system local timezone instead)
    # Normalize common ISO variants for fromisoformat
    # Python's fromisoformat doesn't accept a trailing 'Z' so replace it with +00:00
    if ts.endswith("Z"):
        ts = ts[:-1] + "+00:00"

    # Handle basic compact form like YYYYMMDDTHHMMSS by inserting separators if needed
    compact_match = re.fullmatch(r"(\d{8}T\d{6}(?:\.\d{1,6})?)([+-]\d{2}:?\d{2})?", ts)
    if compact_match and "-" not in ts:
        d, tz = compact_match.groups()
        ts = f"{d[:4]}-{d[4:6]}-{d[6:8]}T{d[9:11]}:{d[11:13]}:{d[13:15]}"
        if "." in d:
            frac = d.split(".", 1)[1]
            ts += "." + frac
        if tz:
            # ensure colon in tz
            tz = tz if ":" in tz else tz[:3] + ":" + tz[3:]
            ts += tz

    # Use fromisoformat for most ISO variants (Python 3.7+)
    try:
        dt = datetime.fromisoformat(ts)
    except Exception:
        # Fallback: try common formats
        fmts = [
            "%Y-%m-%dT%H:%M:%S.%f%z",
            "%Y-%m-%dT%H:%M:%S%z",
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S%z",
            "%Y-%m-%d %H:%M:%S",
        ]
        for f in fmts:
            try:
                dt = datetime.strptime(ts, f)
                break
            except Exception:
                dt = None
        if dt is None:
            raise ValueError(f"Unrecognized timestamp format: {ts!r}")

    # If naive (no tzinfo), treat as UTC. Change this behavior if you prefer local timezone.
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    # Convert to UTC
    dt_utc = dt.astimezone(timezone.utc)

    # Format: drop microseconds if zero, append 'Z'
    if dt_utc.microsecond:
        out = dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    else:
        out = dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return out
