# tests/bess_map/test_invalid_date_rows.py
"""LingFeng's 蒙东 export (2026-10/11) contains rows whose 日期 is the string "Invalid Date".
The strict pd.to_datetime in parse_datetime_from_date_timepoint raised on them and the whole
file was skipped — 蒙东 lost ~59 days. Such rows must be dropped, the valid rows kept."""
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services" / "bess_map"))
from utils import load_prices_from_xlsx  # noqa: E402


def test_invalid_date_rows_are_dropped(tmp_path):
    rows = [{"日期": "2026/10/15", "时点": f"{h:02d}00", "实时价格": 100 + h, "日前价格": 200 + h} for h in range(1, 25)]
    rows.insert(5, {"日期": "Invalid Date", "时点": "0600", "实时价格": 0, "日前价格": 0})
    p = tmp_path / "蒙东.xlsx"
    pd.DataFrame(rows).to_excel(p, index=False)
    out = load_prices_from_xlsx(str(p), "实时价格", "日前价格")
    assert len(out) == 24
    assert out["rt"].min() == 101 and out["rt"].max() == 124
