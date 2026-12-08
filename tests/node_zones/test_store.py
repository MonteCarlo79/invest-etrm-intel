import json
from datetime import date
from pathlib import Path

from services.node_zones import store

ROOT = Path(__file__).resolve().parents[2]


class Res:
    def __init__(self, rows=()):
        self.rows = rows

    def mappings(self):
        return self

    def fetchall(self):
        return self.rows


class Conn:
    def __init__(self, log, rows):
        self.log, self.rows = log, rows

    def execute(self, stmt, params=None):
        self.log.append((str(stmt), params))
        return Res(self.rows)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Eng:
    def __init__(self, rows=()):
        self.log, self.rows = [], rows

    def begin(self):
        return Conn(self.log, self.rows)

    connect = begin


def test_upsert_sql_and_params():
    eng = Eng()
    rows = [{"node_name": "A站", "zone_type": "平衡", "play": "现货套利", "grade": "B",
             "signals": {"price_gap": 1.5}, "basis": {"play": "inferred"},
             "override": None, "flags": ["分区受限"], "unknowns": ["接入容量"]}]
    n = store.upsert_profiles(eng, "山东", date(2026, 12, 6), rows)
    assert n == 1
    assert not any("CREATE" in s for s, _ in eng.log)      # no runtime DDL
    sql, p = eng.log[-1]
    assert "ON CONFLICT (province, node_name, asof_date) DO UPDATE" in sql
    assert p[0]["province"] == "山东" and p[0]["asof_date"] == date(2026, 12, 6)
    assert p[0]["window_days"] == 90 and p[0]["grade"] == "B"
    assert json.loads(p[0]["flags"]) == ["分区受限"]
    assert "平衡" in p[0]["zone_type"]
    assert p[0]["override"] == "null"
    assert json.loads(p[0]["signals"]) == {"price_gap": 1.5}


def test_previous_grades_and_latest():
    eng = Eng([{"node_name": "A站", "grade": "A"}, {"node_name": "B站", "grade": None}])
    assert store.previous_grades(eng, "山东", date(2026, 12, 6)) == {"A站": "A"}
    sql, p = eng.log[-1]
    assert "asof_date <" in sql and p["before"] == date(2026, 12, 6)
    store.latest(eng, "山东")
    assert "max(asof_date)" in eng.log[-1][0]


def test_latest_asof_by_province():
    eng = Eng([{"province": "山东", "asof": date(2026, 12, 6)}, {"province": "山西", "asof": date(2026, 11, 29)}])
    assert store.latest_asof_by_province(eng) == {"山东": date(2026, 12, 6), "山西": date(2026, 11, 29)}
    assert "GROUP BY province" in eng.log[-1][0]
