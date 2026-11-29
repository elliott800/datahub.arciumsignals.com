"""A revisable key rewrites a stored point whose value changed; other keys never overwrite.

    python -m pytest hub_services/source_manager/test_records_store_revise.py -q
"""
from hub_services.source_manager import records_store


class FakeConn:
    def __init__(self):
        self.sql = []

    def execute(self, sql, params):
        self.sql.append(sql)

        class R:
            def fetchall(self_inner):
                return [{'ts': params[1]}]
        return R()


def test_revise_updates_changed_values_only_when_asked():
    c = FakeConn()
    records_store._insert_values(c, 7, [('2026-10-01', 735.0)], revise=True)
    records_store._insert_values(c, 7, [('2026-10-01', 735.0)])
    assert 'DO UPDATE SET value = EXCLUDED.value' in c.sql[0] and 'IS DISTINCT FROM' in c.sql[0]
    assert 'DO NOTHING' in c.sql[1]
