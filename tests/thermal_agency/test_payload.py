"""thermal_agency.payload: 魏桥 bids (OCR'd; two reads must agree) and exchange clearing are parsed, checked per
dataset and unit-day, later runs win, and the writer replaces each unit-day it ships. Fixtures are synthetic."""
import base64
import csv
import json
from datetime import date

import pandas as pd

from services.thermal_agency.payload import (build, clearing_day, parse_bids, parse_clearing, ship,
                                             validate_bids, validate_clearing, writer_script)

SEG_MW = [198.0, 222.0, 282.0, 342.0, 402.0, 462.0, 522.0, 546.0, 570.0, 660.0]
SEG_PX = [-80.0, 790.0, 800.0, 810.0, 820.0, 830.0, 840.0, 850.0, 860.0, 1300.0]
COLS = ["运行日", "机组", "版本", "段", "出力MW", "报价元/MWh", "热态启动", "温态启动", "冷态启动", "file",
        "额定MW", "最小技术MW", "ocr_agree"]
LABELS = [f"{s * 15 // 60:02d}:{s * 15 % 60:02d}" for s in range(1, 97)]  # 00:15 … 24:00
POSTED, TODAY = date(2026, 12, 14), date(2026, 12, 14)


def bid_rows(unit="#6", day="2026-12-13", version=1, mw=SEG_MW, px=SEG_PX, agree=None):
    agree = agree or [1] * len(mw)
    return [{"运行日": day, "机组": unit, "版本": version, "段": i + 1, "出力MW": m, "报价元/MWh": p,
             "热态启动": 494031.1, "温态启动": 721829.13, "冷态启动": 1056940.7, "file": f"{day}_{unit}_报价.png",
             "额定MW": 660, "最小技术MW": 198, "ocr_agree": a}
            for i, (m, p, a) in enumerate(zip(mw, px, agree))]


def bids_csv(folder, rows, name="bids.csv"):
    path = folder / name
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        w.writerows(rows)
    return path


def clearing_xlsx(folder, name, units, mw=202.08, mwh=47.539, price=-5.7, slots=96):
    rows = [{"机组名称": f"测试电厂{u}机组", "时刻": LABELS[s], "出力": mw, "电量": mwh, "电价": price,
             "标签": None, "开停": "开机"} for u in units for s in range(slots)]
    path = folder / name
    pd.DataFrame(rows).to_excel(path, sheet_name="直调火电", index=False)
    return path


def make_run(root, run_id, files, posted="2026-12-14T18:00:00+08:00", backfill=False):
    d = root / run_id
    (d / "files").mkdir(parents=True)
    lines = []
    for kind, src in files:
        (d / "files" / src.name).write_bytes(src.read_bytes())
        lines.append(json.dumps({"name": src.name, "kind": kind, "posted_at": posted, "path": f"files/{src.name}",
                                 "backfill": backfill}, ensure_ascii=False))
    (d / "manifest.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (d / "READY").write_text("")
    return d


def test_clearing_day_from_file_name():
    assert clearing_day("12.13可靠性机组组合出清结果.xls", date(2026, 12, 14)) == date(2026, 12, 13)
    assert clearing_day("12.31可靠性机组组合出清结果.xls", date(2027, 1, 1)) == date(2026, 12, 31)
    assert clearing_day("出清结果.xls", date(2026, 12, 14)) is None


def test_parse_clearing_reads_96_slots_per_unit(tmp_path):
    rows = parse_clearing(clearing_xlsx(tmp_path, "12.13可靠性机组组合出清结果.xlsx", ["#4", "#5"]),
                          date(2026, 12, 13), "r1")
    assert len(rows) == 192 and {r["unit"] for r in rows} == {"#4", "#5"}
    assert (rows[0]["slot"], rows[0]["time_label"]) == (1, "00:15")
    assert (rows[95]["slot"], rows[95]["time_label"]) == (96, "24:00")


def test_bids_keep_the_highest_version(tmp_path):
    rows = parse_bids(bids_csv(tmp_path, bid_rows(version=1) + bid_rows(version=2, px=[p + 1 for p in SEG_PX])), "r1")
    good, rejected = validate_bids(rows, POSTED, False, TODAY)
    assert rejected == {} and len(good) == 10 and {r["version"] for r in good} == {2}


def test_bids_with_an_ocr_disagreement_reject_the_unit_day(tmp_path):
    agree = [1] * 10
    agree[3] = 0
    rows = parse_bids(bids_csv(tmp_path, bid_rows(agree=agree) + bid_rows(unit="#5")), "r1")
    good, rejected = validate_bids(rows, POSTED, False, TODAY)
    assert rejected == {"bids #6 2026-12-13": "OCR 两次识别不一致"}
    assert {r["unit"] for r in good} == {"#5"} and len(good) == 10


def test_bid_checks(tmp_path):
    def reason(**kw):
        rows = parse_bids(bids_csv(tmp_path, bid_rows(**kw)), "r1")
        return validate_bids(rows, POSTED, False, TODAY)[1].get("bids #6 2026-12-13")
    assert reason() is None
    assert reason(mw=[198.0, 222.0, 222.0] + SEG_MW[3:]) == "出力未严格递增"
    assert reason(px=SEG_PX[:9] + [7800.0]) == "报价超出 [-100, 1500]"
    assert reason(mw=SEG_MW[:9] + [700.0]) == "出力超出 [198, 660]"
    assert reason(px=[-80.0, 800.0, 790.0] + SEG_PX[3:]) == "报价下降"


def test_clearing_checks(tmp_path):
    def reason(**kw):
        rows = parse_clearing(clearing_xlsx(tmp_path, "12.13可靠性机组组合出清结果.xlsx", ["#4"], **kw),
                              date(2026, 12, 13), "r1")
        return validate_clearing(rows, POSTED, False, TODAY)[1].get("clear #4 2026-12-13")
    assert reason() is None
    assert reason(slots=95) == "点数 95 ≠ 96"
    assert reason(mwh=60.0) == "电量与出力不符"
    assert reason(mw=0.0, mwh=1.0) == "电量与出力不符"
    assert reason(price=1600.0) == "电价超出 [-100, 1500]"


def test_dates_outside_the_window(tmp_path):
    def reason(day, backfill):
        rows = parse_bids(bids_csv(tmp_path, bid_rows(day=day)), "r1")
        return validate_bids(rows, POSTED, backfill, TODAY)[1].get(f"bids #6 {day}")
    assert reason("2026-11-01", False) == "日期超出窗口"
    assert reason("2026-11-01", True) is None
    assert reason("2029-12-13", True) == "日期超出窗口"


def test_clearing_loads_when_that_days_bids_are_rejected(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    agree = [1] * 10
    agree[0] = 0
    run = make_run(tmp_path, "20261214-1400", [("bids", bids_csv(src, bid_rows(agree=agree))),
                                                ("clearing", clearing_xlsx(src, "12.13可靠性机组组合出清结果.xlsx", ["#6"]))])
    p = build([run], today=TODAY)
    assert p["bids"] == [] and len(p["clear"]) == 96 and {r["unit"] for r in p["clear"]} == {"#6"}
    assert p["rejected"] == {"20261214-1400": {"bids #6 2026-12-13": "OCR 两次识别不一致"}}


def test_later_run_wins_per_unit_day(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    a = make_run(tmp_path, "20261214-0630", [("clearing", clearing_xlsx(src, "12.13可靠性机组组合出清结果.xlsx", ["#5"]))])
    b = make_run(tmp_path, "20261214-1400", [("clearing", clearing_xlsx(src, "12.13可靠性机组组合出清结果.xlsx", ["#5"],
                                                                        mw=300.0, mwh=70.6))])
    p = build([b, a], today=TODAY)  # given out of order on purpose
    rows = [r for r in p["clear"] if r["unit"] == "#5"]
    assert len(rows) == 96 and {r["mw"] for r in rows} == {300.0} and {r["run_id"] for r in rows} == {"20261214-1400"}


def test_writer_script_replaces_each_unit_day():
    s = writer_script("bucket", "zones/thermal_agency_x.json")
    assert "DELETE FROM marketdata.thermal_clear_96 WHERE plant_code" in s
    assert "DELETE FROM marketdata.thermal_bid_daily WHERE plant_code" in s
    assert len(base64.b64encode(s.encode())) < 7000


def test_ship_returns_none_when_nothing_to_load():
    assert ship({"bids": [], "clear": [], "rejected": {}, "stats": {}}, "x") is None
