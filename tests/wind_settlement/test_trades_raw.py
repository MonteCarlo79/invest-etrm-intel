# -*- coding: utf-8 -*-
"""Tests for the raw per-session 省内 成交单 parser (trades_raw.py)."""
from __future__ import annotations

import openpyxl
import pytest

from services.wind_settlement.trades_raw import (
    load_sessions, monthly_totals, parse_session_file, summarise_session,
)


def _write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["日期", "时间", "电力", "电价"])
    for r in rows:
        ws.append(list(r))
    wb.save(path)


def test_mwh_is_mw_times_quarter_hour_and_strings_parse(tmp_path):
    f = tmp_path / "月度挂牌交易(20260801-20260831).xlsx"
    _write(f, [("2026-08-01", "00:15", "40", "250"), ("2026-08-01", "24:00", "20", "300")])
    df = parse_session_file(f)
    assert list(df["mwh"]) == [10.0, 5.0]
    assert set(df["product"]) == {"月度挂牌交易"}
    assert set(df["window_start"]) == {"20260801"}
    s = summarise_session(df).iloc[0]
    assert s["volume_mwh"] == pytest.approx(15.0)
    assert s["energy_price"] == pytest.approx((10 * 250 + 5 * 300) / 15)


def test_negative_mw_nets_out(tmp_path):
    f = tmp_path / "月内融合交易(20261002-20261010).xlsx"
    _write(f, [("2026-10-02", "00:15", "40", "100"), ("2026-10-02", "00:30", "-20", "100")])
    s = summarise_session(parse_session_file(f)).iloc[0]
    assert s["volume_mwh"] == pytest.approx(5.0)


def test_annual_product_sliced_by_folder_month_not_summed(tmp_path):
    """The same annual file in the Aug and Sep folders yields one slice per month."""
    name = "年度挂牌(20260101-20261231).xlsx"
    rows = [("2026-08-01", "00:15", "4", "200"), ("2026-09-01", "00:15", "8", "200")]
    for folder in ("成交单_原始表_8月", "成交单-原始表_9月"):
        _write(tmp_path / folder / "省内成交" / name, rows)
    summary, _ = load_sessions(tmp_path)
    tot = monthly_totals(summary).set_index("delivery_month")["volume_mwh"]
    assert tot["2026-08"] == pytest.approx(1.0)
    assert tot["2026-09"] == pytest.approx(2.0)
    assert len(summary) == 2


def test_bad_filename_raises(tmp_path):
    f = tmp_path / "bad.xlsx"
    _write(f, [("2026-08-01", "00:15", "1", "1")])
    with pytest.raises(ValueError):
        parse_session_file(f)
