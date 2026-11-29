"""
tick_recorder: every OANDA price tick, with its order-book depth, for tick bars.

OANDA's pricing stream sends one PRICE message per quote change: up to ~7 bid and ~6 ask levels,
each with the liquidity available at that price. This process keeps that stream open for the
configured instruments and appends every tick to a compressed daily file per instrument:

    data/ticks/<connection>/<INSTRUMENT>/<YYYY-MM-DD>.csv.gz      (UTC days)
    columns: ts_us, bid1, bid1_liq, ask1, ask1_liq, ..., bidN, bidN_liq, askN, askN_liq, tradeable

Each flush appends one complete gzip member, so a crash loses at most one flush interval and the
file stays readable (gzip readers concatenate members). Ticks don't go into Postgres: 28 pairs make
millions of rows a day, far past the warehouse budget; compressed files cost ~20-30 bytes a tick.
hub_services/common/ticks.py reads them back and builds tick bars.

OANDA keeps no tick history, so ticks exist only from when this process started.

    python hub_services/tick_recorder/tick_recorder.py            run (pm2: <site>-tick-recorder)
    python hub_services/tick_recorder/tick_recorder.py --seconds 30   run briefly, flush, exit
"""
from __future__ import annotations

import argparse
import gzip
import os
import queue
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(_HERE)))

from hub_services.common import paths  # noqa: E402
from hub_services.common.daemon import TimedTask, WarehouseDaemon  # noqa: E402

FX_28 = ['EUR_USD', 'GBP_USD', 'AUD_USD', 'NZD_USD', 'USD_CAD', 'USD_CHF', 'USD_JPY',
         'EUR_GBP', 'EUR_AUD', 'EUR_NZD', 'EUR_CAD', 'EUR_CHF', 'EUR_JPY',
         'GBP_AUD', 'GBP_NZD', 'GBP_CAD', 'GBP_CHF', 'GBP_JPY',
         'AUD_NZD', 'AUD_CAD', 'AUD_CHF', 'AUD_JPY',
         'NZD_CAD', 'NZD_CHF', 'NZD_JPY', 'CAD_CHF', 'CAD_JPY', 'CHF_JPY']

DATA_ROOT = os.path.join(os.path.dirname(os.path.dirname(_HERE)), 'data', 'ticks')


def columns(depth: int) -> list[str]:
    cols = ['ts_us']
    for i in range(1, depth + 1):
        cols += [f'bid{i}', f'bid{i}_liq', f'ask{i}', f'ask{i}_liq']
    return cols + ['tradeable']


def parse_time_us(s: str) -> int:
    """OANDA's RFC3339 time with nanoseconds -> integer microseconds since the epoch (UTC)."""
    whole, _, frac = s.rstrip('Z').partition('.')
    base = datetime.strptime(whole, '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)
    return int(base.timestamp()) * 1_000_000 + int((frac + '000000')[:6])


def tick_row(msg: dict, depth: int) -> list:
    """One PRICE message -> a row of `columns(depth)` (missing levels left empty)."""
    row: list = [parse_time_us(msg['time'])]
    bids, asks = msg.get('bids') or [], msg.get('asks') or []
    for i in range(depth):
        b = bids[i] if i < len(bids) else None
        a = asks[i] if i < len(asks) else None
        row += [b['price'] if b else '', b.get('liquidity', '') if b else '',
                a['price'] if a else '', a.get('liquidity', '') if a else '']
    return row + [1 if msg.get('tradeable', True) else 0]


def day_path(root: str, connection: str, instrument: str, ts_us: int) -> str:
    day = datetime.fromtimestamp(ts_us / 1e6, tz=timezone.utc).strftime('%Y-%m-%d')
    return os.path.join(root, connection, instrument, f'{day}.csv.gz')


def append_rows(root: str, connection: str, instrument: str, rows: list[list], depth: int) -> int:
    """Append rows (already time-ordered) to their UTC-day files as one gzip member per file."""
    by_file: dict[str, list[list]] = {}
    for r in rows:
        by_file.setdefault(day_path(root, connection, instrument, r[0]), []).append(r)
    for path, rs in by_file.items():
        os.makedirs(os.path.dirname(path), exist_ok=True)
        header = not os.path.exists(path)
        text = (','.join(columns(depth)) + '\n' if header else '') + \
            ''.join(','.join(str(v) for v in r) + '\n' for r in rs)
        with open(path, 'ab') as f:
            f.write(gzip.compress(text.encode('ascii'), compresslevel=6))
    return len(rows)


class TickRecorder(WarehouseDaemon):
    process_name = 'tick_recorder'
    settings_path = os.path.join(_HERE, 'tick_recorder.settings')
    default_settings = {
        'connection': 'oanda_practice',
        'credentials': 'hub.settings:oanda',
        'instruments': FX_28,
        'depth': 7,
        'flush_seconds': 30,
        'keep_days': 365,
        'reconnect_max_seconds': 60,
        'poll_tick_seconds': 1.0,
    }

    def on_start(self) -> None:
        self._queue: queue.Queue = queue.Queue()
        self._buffers: dict[str, list] = {}
        self._stats = {'ticks_total': 0, 'ticks_last_flush': 0, 'connected': False, 'reconnects': 0,
                       'last_tick': None, 'files_pruned': 0}
        self._stream_stop = threading.Event()
        self._thread = threading.Thread(target=self._stream_forever, name='oanda-stream', daemon=True)
        self._thread.start()

    def on_reload(self) -> None:
        # New instruments or credentials: drop the stream; the thread reconnects with the new settings.
        self._stream_stop.set()

    def build_tasks(self) -> list[TimedTask]:
        from hub_services.common import bots
        every = float(self.settings.get('flush_seconds', 30))
        bots.register('oanda-tick-recorder', 'collector', 'Streams live OANDA prices for the tracked instruments and '
                      'writes the ticks to the warehouse', self.process_name, f'stream, written every {int(every)} s',
                      int(every))
        bots.register('tick-prune-bot', 'maintenance', 'Removes tick files older than keep_days', self.process_name,
                      'every 6 h', 6 * 3600)
        return [TimedTask('flush', every, bots.task_bot_wrap('oanda-tick-recorder', self.flush, every, log_run=False)),
                TimedTask('prune', 6 * 3600.0, bots.task_bot_wrap('tick-prune-bot', self.prune, 6 * 3600.0))]

    def summary(self) -> dict:
        s = dict(getattr(self, '_stats', {}))
        s['instruments'] = len(self.settings.get('instruments') or [])
        return s

    # ── stream thread ──────────────────────────────────────────────────────
    def _stream_forever(self) -> None:
        from oandapyV20 import API
        import oandapyV20.endpoints.pricing as pricing
        backoff = 1.0
        while not self._stopping:
            self._stream_stop.clear()
            try:
                creds = paths.resolve_ref(self.settings['credentials'])
                env = 'live' if 'fxtrade' in creds.get('base_url', '') else 'practice'
                api = API(access_token=creds['api_key'], environment=env, request_params={'timeout': 30})
                req = pricing.PricingStream(creds['account_id'],
                                            params={'instruments': ','.join(self.settings['instruments'])})
                self._stats['connected'] = True
                backoff = 1.0
                for msg in api.request(req):
                    if msg.get('type') == 'PRICE':
                        self._queue.put(msg)
                    if self._stopping or self._stream_stop.is_set() or self.paused:
                        break
                    backoff = 1.0
            except Exception as exc:
                self.last_error = f'stream: {type(exc).__name__}: {exc}'
                self.log(self.last_error)
            self._stats['connected'] = False
            if self._stopping:
                break
            while self.paused and not self._stopping:
                time.sleep(1)
            self._stats['reconnects'] += 1
            time.sleep(backoff)
            backoff = min(backoff * 2, float(self.settings.get('reconnect_max_seconds', 60)))

    # ── tasks ──────────────────────────────────────────────────────────────
    def flush(self) -> None:
        depth = int(self.settings.get('depth', 7))
        while True:
            try:
                msg = self._queue.get_nowait()
            except queue.Empty:
                break
            try:
                self._buffers.setdefault(msg['instrument'], []).append(tick_row(msg, depth))
            except (KeyError, ValueError) as exc:
                self.last_error = f'bad tick: {exc}'
        n = 0
        for instrument, rows in self._buffers.items():
            if rows:
                rows.sort(key=lambda r: r[0])
                n += append_rows(DATA_ROOT, self.settings['connection'], instrument, rows, depth)
                self._stats['last_tick'] = datetime.fromtimestamp(rows[-1][0] / 1e6, tz=timezone.utc).isoformat()
        self._buffers = {}
        self._stats['ticks_total'] += n
        self._stats['ticks_last_flush'] = n

    def prune(self) -> None:
        keep = int(self.settings.get('keep_days', 365))
        cutoff = (datetime.now(timezone.utc) - timedelta(days=keep)).strftime('%Y-%m-%d')
        base = os.path.join(DATA_ROOT, self.settings['connection'])
        for root, _dirs, files in os.walk(base):
            for f in files:
                if f.endswith('.csv.gz') and f[:10] < cutoff:
                    os.remove(os.path.join(root, f))
                    self._stats['files_pruned'] += 1


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--seconds', type=float, default=0, help='run this long, flush and exit (testing)')
    args = ap.parse_args()
    rec = TickRecorder()
    if args.seconds:
        threading.Timer(args.seconds, rec._request_stop).start()
    try:
        rec.run()
    finally:
        if hasattr(rec, '_queue'):
            rec.flush()


if __name__ == '__main__':
    main()
