# tests/bess_map/test_auto_cols_da_selection.py
"""Regression for DA column selection in _guess_cols_from_header (2026-11-30 audit):
- 广东 4-column layout: the old "longest name, then lexical" rule picked
  '修正后实时价格-用电侧' as DA ('实' sorts before '日'). DA must prefer a 日前
  column on the same 发电侧/用电侧 side as RT.
- Single price series: DA used to be a copy of RT (fake DA for 山东 2026-09..11,
  青海). With no DA column, DA must be empty ("" = no DA), not RT."""
import sys
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services" / "bess_map"))
from run_all_provinces import _guess_cols_from_header  # noqa: E402
from utils import load_prices_from_xlsx  # noqa: E402

_GD = [
    "日期", "时点",
    "广东全省现货价格（元/MWh）-修正后实时价格-发电侧",
    "广东全省现货价格（元/MWh）-修正后日前价格-发电侧",
    "广东全省现货价格（元/MWh）-修正后日前价格-用电侧",
    "广东全省现货价格（元/MWh）-修正后实时价格-用电侧",
    "竞价空间（B类机组）-实时",
]


def _header(cols):
    return patch("pandas.read_excel", return_value=pd.DataFrame(columns=cols))


def test_guangdong_da_is_day_ahead_same_side_as_rt():
    with _header(_GD):
        rt, da = _guess_cols_from_header(Path("广东.xlsx"), "广东")
    assert rt == "广东全省现货价格（元/MWh）-修正后实时价格-发电侧"
    assert da == "广东全省现货价格（元/MWh）-修正后日前价格-发电侧"


def test_single_price_series_gives_no_da():
    cols = ["日期", "时点", "青海现货价格（元/MWh）-实时价格", "竞价空间（MW）-实时"]
    with _header(cols):
        rt, da = _guess_cols_from_header(Path("青海.xlsx"), "青海")
    assert rt == "青海现货价格（元/MWh）-实时价格"
    assert da == ""


def test_shandong_2026_layout_rt_from_settlement_point_and_no_da():
    cols = ["日期", "时点",
            "山东全省现货价格（元/MWh）-实时数据（临时数据）",
            "山东全省现货价格（元/MWh）-中长期结算点电价",
            "竞价空间（MW）-实时"]
    with _header(cols):
        rt, da = _guess_cols_from_header(Path("山东.xlsx"), "山东")
    # 2026: 结算点电价 tracks RT (verified vs exchange daily report rt_avg)
    assert rt == "山东全省现货价格（元/MWh）-中长期结算点电价"
    assert da == ""


def test_shandong_2025_layout_keeps_settlement_point_as_da():
    cols = ["日期", "时点",
            "山东全省现货价格（元/MWh）-实时数据",
            "山东全省现货价格（元/MWh）-中长期结算点电价"]
    with _header(cols):
        rt, da = _guess_cols_from_header(Path("山东.xlsx"), "山东")
    assert rt == "山东全省现货价格（元/MWh）-实时数据"
    assert da == "山东全省现货价格（元/MWh）-中长期结算点电价"


def test_loader_without_da_column_gives_nan_da(tmp_path):
    f = tmp_path / "x.xlsx"
    pd.DataFrame({"日期": ["2026/01/01"] * 4, "时点": ["0015", "0030", "0045", "0100"],
                  "P": [100.0, 110.0, 120.0, 130.0]}).to_excel(f, index=False)
    out = load_prices_from_xlsx(str(f), rt_col="P", da_col="")
    assert np.isfinite(out["rt"]).all()
    assert out["da"].isna().all()
