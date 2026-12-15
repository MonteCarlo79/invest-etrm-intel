"""山东 滨州 storage result-file parsers. Synthetic workbooks shaped like the posted files
(2026-12 samples: DA .xls sheet 独立储能 with text cells; FM/intraday/status .xlsx)."""
import logging
from datetime import date, datetime

import openpyxl
import pytest

from services.shandong_storage import results as R

UNIT = "滨州远凌新能源有限责任公司"
DA_HDR = ["机组名称", "时刻", "出力", "电量", "电价", "标签", "开停"]
FM_HDR = ["机组名称", "时刻", "是否中标", "出清价格（元MWh）", None]


def lab(minute: int) -> str:
    return f"{minute // 60:02d}:{minute % 60:02d}"


def da_rows(units=(UNIT, UNIT + "(发电)", UNIT + "(用电)"), slots=None):
    out = [DA_HDR]
    for u in units:
        for s in range(1, (slots or {}).get(u, 96) + 1):
            mw = -95 if s % 3 else 100
            out.append([u, lab(15 * s), str(mw), f"{mw * 0.125:.2f}", "118", "储能" if u == UNIT else "", "开机"])
    return out


def fm_rows(units=(UNIT, UNIT + "(发电)", UNIT + "(用电)"), won=None):
    out = [FM_HDR]
    for u in units:
        for h in range(1, 25):
            w = (won or {}).get((u, h))
            out.append([u, f"{h}:00", "中标" if w else "", w or "", None])
    return out


def test_kind_of_strips_suffix():
    assert R.kind_of("调频市场日内出清结果 (2).xlsx") == "fm_id"
    assert R.kind_of("发电侧日前交易结果查询(1).xls") == "da"
    assert R.kind_of("调频市场日前出清结果.xlsx") == "fm_da"
    assert R.kind_of("日内机组计划出清数据.xlsx") == "id_plan"
    assert R.kind_of("日前充放电填充模板.xlsx") == "status"
    assert R.kind_of("滨州北海储能充放电状态缺省参数.xlsx") == "status_default"
    assert R.kind_of("关于滨州储能调频的说明.pdf") is None
    assert R.kind_of("发电侧日前交易结果查询.pdf") is None


def test_parse_da_slots_and_components():
    rows = da_rows()
    out = R.parse_da(rows)
    assert set(out[0]) == {"asset_code", "component", "slot", "time_label", "mw", "mwh", "price", "label", "on_off"}
    assert {c: sum(r["component"] == c for r in out) for c in ("net", "gen", "load")} == {"net": 96, "gen": 96, "load": 96}
    net = [r for r in out if r["component"] == "net"]
    assert (net[0]["slot"], net[0]["time_label"], net[-1]["slot"], net[-1]["time_label"]) == (1, "00:15", 96, "24:00")
    assert sum(r["mwh"] for r in net) == pytest.approx(sum(float(r[3]) for r in rows[1:] if r[0] == UNIT))
    assert net[0]["mw"] == -95.0 and net[0]["price"] == 118.0 and net[0]["label"] == "储能" and net[0]["on_off"] == "开机"
    assert {r["asset_code"] for r in out} == {"binzhou"}


def test_parse_da_drops_incomplete_component(caplog):
    with caplog.at_level(logging.WARNING):
        out = R.parse_da(da_rows(slots={UNIT + "(发电)": 95}))
    assert {r["component"] for r in out} == {"net", "load"}
    assert "gen" in caplog.text and "95" in caplog.text


def test_unknown_unit_skipped(caplog):
    with caplog.at_level(logging.WARNING):
        out = R.parse_da(da_rows(units=("其他储能有限公司", UNIT)))
    assert len(out) == 96 and {r["component"] for r in out} == {"net"}
    assert "其他储能有限公司" in caplog.text


def test_parse_id_plan_minutes():
    rows = [["机组名称", "时刻", "出清计划", None]] + [[UNIT, lab(m), "-50" if m < 600 else "0", None]
                                                    for m in range(480, 1441, 15)]
    out = R.parse_id_plan(rows)
    assert len(out) == 65 and set(out[0]) == {"asset_code", "minute_of_day", "time_label", "plan_mw"}
    assert (out[0]["minute_of_day"], out[0]["time_label"], out[0]["plan_mw"]) == (480, "08:00", -50.0)
    assert (out[-1]["minute_of_day"], out[-1]["time_label"]) == (1440, "24:00")


def test_parse_fm_hours_and_award():
    out = R.parse_fm(fm_rows(won={(UNIT, 3): "1.00"}))
    assert len(out) == 72 and set(out[0]) == {"asset_code", "component", "hour", "won", "price"}
    by = {(r["component"], r["hour"]): r for r in out}
    assert (by["net", 3]["won"], by["net", 3]["price"]) == (True, 1.0)
    assert (by["net", 4]["won"], by["net", 4]["price"]) == (False, None)
    assert sorted({r["hour"] for r in out}) == list(range(1, 25))


def test_parse_status_24():
    states = ["不充不放"] * 8 + ["仅充电"] * 4 + ["不充不放"] * 6 + ["仅放电"] * 4 + ["不充不放"] * 2
    rows = [["日前充放电默认填充模板", None], ["时刻点", "运行状态"]] + [[h, s] for h, s in zip(range(1, 25), states)]
    assert R.parse_status(rows) == states
    assert R.parse_status(rows[:-1]) is None


def test_read_rows_xlsx_and_xls(tmp_path, monkeypatch):
    wb = openpyxl.Workbook()
    for r in fm_rows(units=(UNIT,)):
        wb.active.append(r)
    p = tmp_path / "调频市场日前出清结果.xlsx"
    wb.save(p)
    rows = R.read_rows(p)
    assert rows[0][:4] == FM_HDR[:4] and len(rows) == 25

    class Sheet:
        nrows = 2

        def row_values(self, i):
            return [DA_HDR, [UNIT, "00:15", "0", "0", "-80", "储能", "停机"]][i]

    class Book:
        def sheet_by_index(self, i):
            return Sheet()

    seen = []
    monkeypatch.setattr(R.xlrd, "open_workbook", lambda path: seen.append(path) or Book())
    assert R.read_rows(tmp_path / "发电侧日前交易结果查询.xls")[1][4] == "-80" and seen


def test_trading_day_rules():
    assert R.trading_day("da", datetime(2026, 12, 5, 20, 25)) == date(2026, 12, 6)
    assert R.trading_day("fm_da", datetime(2026, 12, 11, 23, 42)) == date(2026, 12, 12)
    assert R.trading_day("da", datetime(2026, 12, 6, 9, 0)) == date(2026, 12, 6)
    assert R.trading_day("id_plan", datetime(2026, 12, 5, 15, 1)) == date(2026, 12, 5)
    assert R.trading_day("fm_id", datetime(2026, 12, 10, 8, 43)) == date(2026, 12, 10)
    assert R.trading_day("status", datetime(2026, 12, 9, 10, 0)) == date(2026, 12, 10)
    assert R.trading_day("status_default", datetime(2026, 12, 9, 10, 0)) == date(2026, 12, 10)
    with pytest.raises(ValueError):
        R.trading_day("pdf", datetime(2026, 12, 9, 10, 0))
