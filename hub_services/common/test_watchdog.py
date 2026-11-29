"""Watchdog restart rules, with the heartbeat table and pm2 faked.

    python -m pytest -q hub_services/common/test_watchdog.py
"""
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from hub_services.common import watchdog as wd  # noqa: E402


class FakeRun:
    def __init__(self):
        self.calls = []

    def __call__(self, cmd, **kw):
        self.calls.append(cmd)
        return type('R', (), {'returncode': 0, 'stdout': '', 'stderr': ''})()


def make(states, monkeypatch, procs=('source-manager', 'tick-recorder', 'seed-warehouse')):
    w = wd.Watchdog.__new__(wd.Watchdog)
    wd.Watchdog.__init__(w, '/var/www/datahub.example.com/app')
    w.processes, w.domain, w.pm2 = list(procs), 'datahub.example.com', '/usr/bin/pm2'
    w._states = lambda: states
    run = FakeRun()
    monkeypatch.setattr(wd.subprocess, 'run', run)
    return w, run


def beat(seconds_ago, paused=False, summary=None):
    return {'last_tick_at': datetime.now(timezone.utc) - timedelta(seconds=seconds_ago), 'paused': paused,
            'status': 'paused' if paused else 'running', 'summary': summary or {}, 'last_error': 'secret detail'}


def test_restarts_only_stale_unpaused_services(monkeypatch):
    w, run = make({'source_manager': beat(54000), 'tick_recorder': beat(5), 'seed_warehouse': beat(9999, paused=True)}, monkeypatch)
    out = w.check()
    assert run.calls == [['/usr/bin/pm2', 'restart', 'datahub.example.com-source-manager']]
    by = {s['process']: s for s in out['services']}
    assert by['source-manager']['status'] == 'stale' and by['source-manager']['seconds_since_tick'] >= 54000
    assert by['tick-recorder']['status'] == 'running'
    assert by['seed-warehouse']['status'] == 'paused'


def test_a_service_that_never_reported_is_restarted(monkeypatch):
    w, run = make({}, monkeypatch, procs=('tick-recorder',))
    out = w.check()
    assert out['services'][0]['status'] == 'stale' and out['services'][0]['seconds_since_tick'] is None
    assert run.calls == [['/usr/bin/pm2', 'restart', 'datahub.example.com-tick-recorder']]


def test_cooldown_stops_restart_storms(monkeypatch):
    w, run = make({'source_manager': beat(600)}, monkeypatch, procs=('source-manager',))
    w.check()
    w.check()
    assert len(run.calls) == 1
    assert len(w.status()['watchdog']['recent_restarts']) == 1


def test_report_only_without_pm2(monkeypatch):
    w, run = make({'source_manager': beat(600)}, monkeypatch, procs=('source-manager',))
    w.pm2 = None
    w.check()
    assert run.calls == [] and w.status()['watchdog']['restarting'] is False


def test_status_never_exposes_errors_or_unknown_summary_keys(monkeypatch):
    w, _ = make({'source_manager': beat(1, summary={'hooks_enabled': 900, 'hooks_error': 3, 'credentials': 'x'})},
                monkeypatch, procs=('source-manager',))
    w.check()
    s = w.status()
    assert 'secret detail' not in str(s) and 'credentials' not in str(s)
    assert s['services'][0]['summary'] == {'hooks_enabled': 900, 'hooks_error': 3}


def test_database_down_is_reported_not_raised(monkeypatch):
    w, run = make({}, monkeypatch)

    def boom():
        raise ConnectionError('no db')
    w._states = boom
    assert w.check()['error'] == 'database: ConnectionError' and run.calls == []


def test_site_domain_from_server_layout(monkeypatch):
    monkeypatch.delenv('name', raising=False)
    assert wd.site_domain('/var/www/datahub.arciumsignals.com/app') == 'datahub.arciumsignals.com'
    assert wd.site_domain('C:/code/datahub') is None
