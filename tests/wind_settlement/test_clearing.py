# -*- coding: utf-8 """Tests for the exchange daily-clearing parser (日清算)."""
from __future__ import annotations

from pathlib import Path

import pytest

CLEARING_FILE = (
    Path(__file__).resolve().parents[2]
    / "data/raw/零碳46交易数据&月度复盘/零碳46交易数据（2026年1~7月）/日清算202601~202608.xlsx"
)


@pytest.fixture(scope="module")
def clearing():
    from services.wind_settlement.clearing import parse_clearing_file

    return parse_clearing_file(CLEARING_FILE)


class TestParse:
    def test_row_count(self, clearing):
        assert len(clearing) == 25632

    def test_datetime_combined(self, clearing):
        """日期 + 时刻 combine into 15-min timestamps (00:00 = 24:00 convention)."""
        assert clearing["datetime"].min() == pd.Timestamp("2026-01-01 00:00")
        assert clearing["datetime"].is_monotonic_increasing
        assert not clearing["datetime"].duplicated().any()
        # 96 intervals per day
        per_day = clearing.groupby(clearing["datetime"].dt.date).size()
        assert (per_day == 96).all()

    def test_interval_identity(self, clearing):
        """电能电费 = 计量×RT + 合约×(合约价 − ref): backed-out ref must be
        finite wherever contract volume exists."""
        d = clearing[clearing["contract_mwh"] > 0]
        ref = d["contract_price"] - (d["energy_fee"] - d["metered_mwh"] * d["rt_nodal_price"]) / d["contract_mwh"]
        assert ref.notna().all()
        jan = d[d["datetime"] < "2026-02-01"]
        jan_ref = (ref[jan.index] * d["contract_mwh"]).sum() / jan["contract_mwh"].sum()
        # Jan effective ref ≈ 呼包以东 341.8 (±10%)
        assert jan_ref == pytest.approx(341.8, rel=0.10)


class TestMonthlyAggregate:
    def test_metered_matches_bill(self, clearing):
        from services.wind_settlement.clearing import monthly_metered

        m = monthly_metered(clearing)
        # bill volumes (rm_settlement_items book 6)
        bill = {"2026-01": 94713.0, "2026-02": 75831.7, "2026-03": 69240.9,
                "2026-04": 72529.7, "2026-05": 83282.8, "2026-06": 61116.0,
                "2026-07": 47804.8}
        for month, vol in bill.items():
            assert m.loc[month, "metered_mwh"] == pytest.approx(vol, rel=0.001)

    def test_curve_min_is_interval_min(self, clearing):
        """曲线合理度取小值 = min(合约电量, 计量电量) per interval."""
        d = clearing.dropna(subset=["contract_mwh", "metered_mwh", "curve_min"])
        expect = d[["contract_mwh", "metered_mwh"]].min(axis=1)
        assert (d["curve_min"] - expect).abs().max() < 0.01


import pandas as pd  # noqa: E402  (module-level for fixture type hints)


class TestUpsertLoad:
    """load_clearing.load(): DO UPDATE on revised overlapping days (scratch DB on the local replica; skipped if absent)."""

    @pytest.fixture(params=["psycopg2", "psycopg"])
    def engine(self, request):
        driver = request.param
        pytest.importorskip(driver)
        psycopg2 = pytest.importorskip("psycopg2")
        from sqlalchemy import create_engine, text

        try:
            admin = psycopg2.connect(host="localhost", port=5433, user="postgres", dbname="postgres", connect_timeout=3)
        except Exception:
            pytest.skip("local replica not running")
        admin.autocommit = True
        cur = admin.cursor()
        cur.execute("DROP DATABASE IF EXISTS test_wind_clearing")
        cur.execute("CREATE DATABASE test_wind_clearing")
        eng = create_engine(f"postgresql+{driver}://postgres@localhost:5433/test_wind_clearing")
        ddl = (Path(__file__).resolve().parents[2] / "db/ddl/marketdata/wind_daily_clearing.sql").read_text()
        with eng.begin() as c:
            c.execute(text("CREATE SCHEMA marketdata"))
            for stmt in ddl.split(";"):
                if stmt.strip():
                    c.execute(text(stmt))
        yield eng
        eng.dispose()
        cur.execute("DROP DATABASE test_wind_clearing")
        admin.close()

    def _write(self, path, rows):
        import openpyxl

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(["日期", "时间"] + ["c"] * 13)
        for d, t, mwh, fee in rows:
            ws.append([d, t, mwh, 0, fee, 0, 300, 5, 250, 0, 0, 0, 0, 4, 4])
        wb.save(path)

    def test_insert_then_revise_overlap(self, engine, tmp_path):
        from sqlalchemy import text

        from services.wind_settlement.load_clearing import load

        a, b = tmp_path / "a.xlsx", tmp_path / "b.xlsx"
        self._write(a, [("2026-09-24", "00:15", 5.0, 100.0), ("2026-09-24", "00:30", 6.0, 120.0)])
        r1 = load(engine, a)
        assert r1 == {"rows": 2, "inserted": 2, "revised": 0, "unchanged": 0}
        # revised: 00:30 value changed; 00:15 identical; 00:45 new
        self._write(b, [("2026-09-24", "00:15", 5.0, 100.0), ("2026-09-24", "00:30", 7.0, 150.0),
                        ("2026-09-24", "00:45", 8.0, 160.0)])
        r2 = load(engine, b)
        assert r2 == {"rows": 3, "inserted": 1, "revised": 1, "unchanged": 1}
        with engine.connect() as c:
            vals = dict(c.execute(text("SELECT to_char(datetime,'HH24:MI'), metered_mwh FROM marketdata.wind_daily_clearing")).fetchall())
        assert vals == {"00:15": 5.0, "00:30": 7.0, "00:45": 8.0}

    def test_trades_copy_rows_both_drivers(self, engine):
        """load_trades._copy_rows (COPY staging) runs on psycopg2 and psycopg3."""
        from sqlalchemy import text

        from services.wind_settlement.load_trades import _copy_rows

        root = Path(__file__).resolve().parents[2]
        with engine.begin() as c:
            for stmt in (root / "db/ddl/marketdata/wind_trades.sql").read_text().split(";"):
                if stmt.strip():
                    c.execute(text(stmt))
        row = {"asset": "A", "month": "2026-10-01", "channel": "跨省", "row_no": 1, "trade_type": "t",
               "mode": None, "period": None, "energy_kind": "正常", "consumer_unit": None,
               "generator_unit": None, "volume_mwh": 10.5, "energy_price": 200.0, "energy_fee": None,
               "env_value": None, "all_in_price": None, "source_file": "f.xlsx"}
        _copy_rows(engine, [row])
        _copy_rows(engine, [row])  # idempotent: ON CONFLICT DO NOTHING
        with engine.connect() as c:
            assert c.execute(text("SELECT count(*), sum(volume_mwh) FROM marketdata.wind_trades")).fetchone() == (1, 10.5)
