# tests/bess_map/test_run_all_provinces_progress.py
"""Regression for the audit.province_progress skip (2026-12-02):
- run_all_provinces skipped any file whose max timestamp was <= the stored last_ts,
  so historical LingFeng backfills and old-file uploads were silently not ingested.
- update_province_progress used ON CONFLICT DO NOTHING, so last_ts never advanced
  past the first-ever import (广东/青海 stuck at 2026-07-06).
Price upserts are idempotent, so an older file must always be ingested."""
import sys
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services" / "bess_map"))
import run_all_provinces as rap  # noqa: E402


def _write_xlsx(path: Path) -> None:
    pd.DataFrame({"日期": ["2026-01-01"] * 4, "时点": [15, 30, 45, 100],
                  "广东全省现货价格（元/MWh）-修正后实时价格-发电侧": [300.0] * 4,
                  "广东全省现货价格（元/MWh）-修正后日前价格-发电侧": [310.0] * 4}).to_excel(path, index=False)


@contextmanager
def _fake_conn(*_a, **_k):
    yield object()


def test_old_file_is_ingested_even_if_progress_is_newer(tmp_path):
    _write_xlsx(tmp_path / "广东.xlsx")
    runs, updates = [], []
    future = pd.Timestamp("2030-01-01", tz="Asia/Shanghai")
    argv = ["run_all_provinces.py", "--indir", str(tmp_path), "--auto-cols", "--upload-db",
            "--env", "none", "--outdir", str(tmp_path / "out")]
    with patch.object(sys, "argv", argv), \
         patch.object(rap, "get_db_dsn", return_value="postgresql://x"), \
         patch.object(rap.psycopg, "connect", _fake_conn), \
         patch.object(rap, "get_province_progress", return_value={("广东", 0.0): future}), \
         patch.object(rap, "update_province_progress", side_effect=lambda c, p, d, t: updates.append((p, t))), \
         patch.object(rap.runpy, "run_path", side_effect=lambda *a, **k: runs.append(sys.argv[:])):
        rap.main()
    assert len(runs) == 1, "file older than stored progress must still be ingested"
    assert updates and updates[0][0] == "广东"


def test_progress_update_advances_last_ts():
    executed = []

    class Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, params=None): executed.append(sql)

    class Conn:
        def cursor(self): return Cur()
        def commit(self): pass

    rap.update_province_progress(Conn(), "广东", 0.0, pd.Timestamp("2026-11-29", tz="Asia/Shanghai"))
    sql = next(" ".join(q.split()).upper() for q in executed if "INSERT" in q.upper())
    assert "DO NOTHING" not in sql
    assert "DO UPDATE" in sql and "GREATEST" in sql


def test_update_claims_legacy_null_duration_row():
    """Live table: PK on province alone + 29 legacy rows with duration_h NULL. Inserting
    (province, 0.0) hit province_progress_pkey (UniqueViolation) after every successful upsert.
    The legacy row must be claimed (NULL -> duration) before the upsert."""
    executed = []

    class Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, params=None): executed.append((" ".join(sql.split()).upper(), params))

    class Conn:
        def cursor(self): return Cur()
        def commit(self): pass

    rap.update_province_progress(Conn(), "宁夏", 0.0, pd.Timestamp("2026-11-30", tz="Asia/Shanghai"))
    assert executed[0][0].startswith("UPDATE AUDIT.PROVINCE_PROGRESS SET DURATION_H")
    assert "DURATION_H IS NULL" in executed[0][0] and executed[0][1] == (0.0, "宁夏")
    assert executed[1][0].startswith("INSERT INTO AUDIT.PROVINCE_PROGRESS")
