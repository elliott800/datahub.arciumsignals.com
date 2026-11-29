"""A slow on_start() keeps the heartbeat going, so the watchdog leaves it alone.

    python -m pytest hub_services/common/test_daemon_start.py -q
"""
import time

from hub_services.common import daemon


def test_slow_start_keeps_beating(monkeypatch):
    beats = []
    monkeypatch.setattr(daemon.ipc, 'touch_state', lambda name, **kw: beats.append((name, kw['summary'])))

    class Slow(daemon.WarehouseDaemon):
        process_name = 'slow_service'
        settings_path = None
        default_settings = {}

        def _load_settings(self):
            return {}

        def on_start(self):
            time.sleep(0.35)

    Slow()._start_with_heartbeat(every=0.05)
    n = len(beats)
    assert n >= 4 and all(b == ('slow_service', {'starting': True}) for b in beats)
    time.sleep(0.15)
    assert len(beats) == n            # the beat stops once on_start returns
