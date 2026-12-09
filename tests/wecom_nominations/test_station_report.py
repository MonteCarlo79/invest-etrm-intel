"""场站日报 parser (电价日报 / 运营统计).

Fixtures are synthetic workbooks built here in the real layouts (verified 2026-12-09 against 934 group files)
with made-up numbers. Real station files are not committed.
"""
import datetime as dt
from datetime import date

import openpyxl
import pytest

from services.wecom_nominations import station_report as sr

T = [dt.time(h, m) for h in range(24) for m in (0, 15, 30, 45)]


def _template(name, day, header, curve, charge=42.1742, discharge=None, aux=0.385,
              revenue=3446559.5, side_table=False, faults=()):
    """「储能日报」 sheet rows. `header` = labels for the columns after the time column (None = blank cell);
    `curve(i)` = the numbers for row i."""
    rows = [["储能日报", None, "日期" if side_table else None, "充放电" if side_table else None],
            [], ["运行部分"],
            ["电站名称", name, "日期", day],
            ["值班人员", "张三", "综合站用电 （万kWh）", aux],
            ["日充电量 （万kWh）", charge, "日放电量 （万kWh）", discharge],
            ["充/放电次数 （次）", "2充2放", "日充放电转换率 （%）", 0.87],
            [], ["收益部分"], ["当日价差收益", revenue, "当日放电量", 1.0], [],
            [None] + list(header)]
    rows += [[T[i]] + list(curve(i)) for i in range(96)]
    rows += [[], ["故障明细"], ["故障名称"]] + [[f] for f in faults] + [["/"]]
    return rows


def _book(tmp_path, sheets, fname="book.xlsx"):
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for title, rows in sheets:
        ws = wb.create_sheet(title)
        for r in rows:
            ws.append(r)
    p = tmp_path / fname
    wb.save(p)
    return p


def _one(rows, code):
    hits = [r for r in rows if r["asset_code"] == code]
    assert len(hits) == 1, [r["asset_code"] for r in rows]
    return hits[0]


def test_labelled_template(tmp_path):
    curve = lambda i: (100.0 if i % 2 else -80.0, 99.0 if i % 2 else -79.0, 300.0 + i, 1.0)
    p = _book(tmp_path, [("巴盟大储", _template("景怡查干哈达储能电站", "2026.12.04",
                                                ["申报曲线", "实际充放曲线", "节点电价", "实际与申报偏差"], curve,
                                                discharge=118.8, faults=["4号箱变2PCS入口温度高"]))])
    r = _one(sr.parse_station_report(p), "bameng")
    assert r["report_date"] == date(2026, 12, 4)
    assert r["discharge_mwh"] == pytest.approx(1188.0) and r["charge_mwh"] == pytest.approx(421.742)   # = curve 48×99×0.25
    assert r["aux_mwh"] == pytest.approx(3.85) and r["conversion_pct"] == pytest.approx(87.0)
    assert r["spread_revenue_yuan"] == pytest.approx(3446559.5) and r["cycles_text"] == "2充2放"
    assert r["faults"] == ["4号箱变2PCS入口温度高"]
    pts = r["points"]
    assert len(pts) == 96 and pts[0] == {"slot": 1, "nominated_mw": -80.0, "actual_mw": -79.0, "node_price": 300.0}
    assert pts[95]["slot"] == 96 and pts[95]["node_price"] == 395.0


def test_multi_unit_columns_summed(tmp_path):
    hdr = ["申报曲线1、2、3、4", "申报曲线5、6、7、8", "实际充放曲线1、2、3、4", "实际充放曲线5、6、7、8", "节点电价", "实际与申报偏差"]
    p = _book(tmp_path, [("Sheet1", _template("旭纯哈乐储能电站", "2026.12.06", hdr,
                                              lambda i: (0, 188, 31.17, 29.89, 376.1, -1)))])
    p1 = _one(sr.parse_station_report(p), "wuchuan")["points"][0]
    assert p1["nominated_mw"] == pytest.approx(188.0) and p1["actual_mw"] == pytest.approx(61.06)


def test_rizhi_qianchuqing_counts_as_nominated(tmp_path):
    hdr = ["曲线\n（日前出清）3、5", "曲线\n（日前出清）1、2、4、6", "实际充放曲线", "节点电价", "实际与申报偏差"]
    p = _book(tmp_path, [("阿拉善大储", _template("景敖乌珠日储能电站", "2026-12.07", hdr,
                                                  lambda i: (119.9, 279.8, 394.52, 400, -5)))])
    p1 = _one(sr.parse_station_report(p), "alashan")["points"][0]
    assert (p1["nominated_mw"], p1["actual_mw"], p1["node_price"]) == (pytest.approx(399.7), 394.52, 400.0)


def test_blank_headers_before_price_take_template_order(tmp_path):
    p = _book(tmp_path, [("谷山梁", _template("裕昭沙子坝储能电站", dt.datetime(2026, 9, 30),
                                              [None, None, "节点电价", "实际与申报偏差"], lambda i: (239, 150.01, 380, -88.99)))])
    p1 = _one(sr.parse_station_report(p), "gushanliang")["points"][0]
    assert (p1["nominated_mw"], p1["actual_mw"], p1["node_price"]) == (239.0, 150.01, 380.0)


def test_only_deviation_labelled_with_empty_column(tmp_path):
    # 悦杭独贵 layout: [申报, (empty), 实际, 节点电价, 偏差]; only 偏差 has a header.
    p = _book(tmp_path, [("9", _template("悦杭独贵储能电站", "2026.09.09",
                                         [None, None, None, None, "实际与申报偏差"], lambda i: (40, None, 40.56, 380, 0.56)))])
    p1 = _one(sr.parse_station_report(p), "hangjinqi")["points"][0]
    assert (p1["nominated_mw"], p1["actual_mw"], p1["node_price"]) == (40.0, 40.56, 380.0)


def test_date_from_station_row_not_side_table(tmp_path):
    p = _book(tmp_path, [("阿拉善大储", _template("景敖乌珠日储能电站", "2026.09.29",
                                                  ["申报曲线", "实际充放曲线", "节点电价"], lambda i: (1, 1, 1),
                                                  side_table=True))])
    assert _one(sr.parse_station_report(p), "alashan")["report_date"] == date(2026, 9, 29)


def test_empty_template_sheets_skipped(tmp_path):
    empty = [["储能日报"], [], ["运行部分"], ["电站名称", "悦杭独贵储能电站", "日期"]]
    p = _book(tmp_path, [("谷山梁", _template("裕昭沙子坝储能电站", "2026.09.30", ["申报", "实际充放", "节点电价"],
                                              lambda i: (1, 1, 1))),
                         ("杭锦旗", empty)])
    assert {r["asset_code"] for r in sr.parse_station_report(p)} == {"gushanliang"}


def test_foreign_station_sheets_ignored(tmp_path):
    # 远景乌拉特's workbook embeds a summary sheet and stale copies of other stations' sheets.
    summary = [["内蒙储能电站运营情况"], ["乌拉特400"], ["序号", "日期", "日均毛利"]]
    p = _book(tmp_path, [("内蒙储能项目报告", summary),
                         ("乌拉特400", _template("远景乌拉特储能电站", "2026-11-30", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1))),
                         ("巴盟4000", _template("景怡查干哈达储能电站", "2026.02.08", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1)))],
              fname="远景乌拉特储能电站电价日报2026-11-30(1).xlsx")
    rows = sr.parse_station_report(p)
    assert [(r["asset_code"], r["report_date"]) for r in rows] == [("wulate", date(2026, 11, 30))]


def test_short_curve_block_keeps_daily_row(tmp_path):
    rows = _template("景蓝乌尔图储能电站", "2026.11.01", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1),
                     discharge=66.7231)
    del rows[30]                      # drop one time row → 95 rows
    r = _one(sr.parse_station_report(_book(tmp_path, [("苏右", rows)])), "suyou")
    assert r["points"] == [] and r["discharge_mwh"] == pytest.approx(667.231)


# ── Task 2: storage shapes ────────────────────────────────────────────────────

def _rec(code="suyou", day=date(2026, 12, 4), mtime=1.0, n=96, src="a.xlsx"):
    return {"asset_code": code, "report_date": day, "source_file": src, "source_mtime": mtime,
            "charge_mwh": 1.0, "discharge_mwh": 2.0, "aux_mwh": 0.1, "conversion_pct": 87.0,
            "cycles_text": "2充2放", "spread_revenue_yuan": 5.0, "faults": ["x"],
            "points": [{"slot": i + 1, "nominated_mw": 1.0, "actual_mw": 1.0, "node_price": 300.0} for i in range(n)]}


def test_dedupe_latest_wins():
    rows = sr.dedupe_reports([_rec(mtime=1.0, src="old.xlsx"), _rec(mtime=5.0, src="new(2).xlsx"),
                              _rec(code="bameng")])
    assert sorted((r["asset_code"], r["source_file"]) for r in rows) == [("bameng", "a.xlsx"), ("suyou", "new(2).xlsx")]


def test_to_db_rows_shapes():
    daily, points = sr.to_db_rows([_rec(), _rec(code="bameng", n=0)])
    assert set(daily[0]) == {"asset_code", "report_date", "charge_mwh", "discharge_mwh", "aux_mwh",
                             "conversion_pct", "cycles_text", "spread_revenue_yuan", "faults", "source_file"}
    assert daily[0]["report_date"] == "2026-12-04" and daily[0]["faults"] == '["x"]'
    assert len(points) == 96 and set(points[0]) == {"asset_code", "report_date", "slot", "nominated_mw",
                                                    "actual_mw", "node_price"}


def test_ddl_file_matches_module():
    from pathlib import Path
    ddl = (Path(__file__).resolve().parents[2] / "db/ddl/marketdata/bess_station_report.sql").read_text()
    assert ddl.strip() == sr.DDL.strip()


def test_collect_station_reports_scans_client_reports(tmp_path):
    from services.wecom_nominations import run_daily as rd
    d = tmp_path / "苏右" / "client-reports"
    d.mkdir(parents=True)
    tpl = _template("景蓝乌尔图储能电站", "2026.12.04", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1))
    _book(d.parent.parent, [("苏右", tpl)], fname="苏右/client-reports/【12月04日】景蓝乌尔图储能电站运营统计.xlsx")
    _book(d.parent.parent, [("苏右", tpl)], fname="苏右/client-reports/【12月04日】景蓝乌尔图储能电站运营统计(1).xlsx")
    (tmp_path / "苏右" / "plan.xlsx").write_bytes(b"not a report")          # outside client-reports: ignored
    reps = rd.collect_station_reports(tmp_path)
    assert [(r["asset_code"], r["report_date"]) for r in reps] == [("suyou", date(2026, 12, 4))]
    assert reps[0]["source_mtime"] > 0


# ── Final-review fixes ────────────────────────────────────────────────────────

def test_trailing_subtotal_columns_ignored(tmp_path):
    # 阿拉善 09-29..11-18 layout: 收益 | 收益合 | 实际充放合 | 均价 to the right of 偏差.
    hdr = ["申报曲线", "实际充放曲线", "节点电价", "实际与申报偏差", "收益", "收益合", "实际充放合", "均价"]
    curve = lambda i: (100, 100, 300, 0, 7500, 99999 if i == 0 else None, 9999 if i == 0 else None, 300)
    rows = _template("景敖乌珠日储能电站", "2026.10.01", hdr, curve, discharge=0.25 * 100 * 96 / 10)
    r = _one(sr.parse_station_report(_book(tmp_path, [("阿拉善大储", rows)])), "alashan")
    assert r["points"][0]["actual_mw"] == 100.0 and r["points"][0]["node_price"] == 300.0


def test_curve_dropped_when_far_from_meter(tmp_path):
    # curve discharge = 100 MW × 96 × 0.25 = 2400 MWh; meter says 1000 MWh → curve not stored
    rows = _template("景蓝乌尔图储能电站", "2026.11.20", ["申报", "实际充放", "节点电价"],
                     lambda i: (100, 100, 300), discharge=100.0)
    r = _one(sr.parse_station_report(_book(tmp_path, [("苏右", rows)])), "suyou")
    assert r["points"] == [] and r["discharge_mwh"] == pytest.approx(1000.0)


def test_curve_kept_when_close_to_meter(tmp_path):
    rows = _template("景蓝乌尔图储能电站", "2026.11.20", ["申报", "实际充放", "节点电价"],
                     lambda i: (100, 100, 300), discharge=230.0)          # 2300 vs 2400 MWh
    assert len(_one(sr.parse_station_report(_book(tmp_path, [("苏右", rows)])), "suyou")["points"]) == 96


def test_dedupe_prefers_file_whose_name_date_matches():
    good = {**_rec(mtime=1.0, src="【12月04日】裕昭沙子坝储能电站运营统计.xlsx"), "file_date": date(2026, 12, 4)}
    copy = {**_rec(mtime=9.0, src="【12月05日】裕昭沙子坝储能电站运营统计 - 副本(1).xlsx"), "file_date": date(2026, 12, 5)}
    assert [r["source_file"] for r in sr.dedupe_reports([good, copy])] == [good["source_file"]]


def test_file_date_from_name():
    assert sr.file_date("【12月05日】裕昭沙子坝储能电站运营统计 - 副本(1).xlsx", 2026) == date(2026, 12, 5)
    assert sr.file_date("景敖乌珠日储能电站电价日报2026-12.07.xlsx", 2026) == date(2026, 12, 7)
    assert sr.file_date("旭纯哈乐储能电站电价日报2026.12.06 .xlsx", 2026) == date(2026, 12, 6)
    assert sr.file_date("plan.xlsx", 2026) is None


def test_blank_value_cell_does_not_take_next_label(tmp_path):
    rows = _template("景蓝乌尔图储能电站", "2026.11.20", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1))
    rows[6] = ["充/放电次数 （次）", None, "日充放电转换率 （%）", 0.87]
    r = _one(sr.parse_station_report(_book(tmp_path, [("苏右", rows)])), "suyou")
    assert r["cycles_text"] is None and r["conversion_pct"] == pytest.approx(87.0)


def test_collect_skips_unclassified(tmp_path):
    from services.wecom_nominations import run_daily as rd
    tpl = _template("景蓝乌尔图储能电站", "2026.12.04", ["申报", "实际充放", "节点电价"], lambda i: (1, 1, 1))
    (tmp_path / "_unclassified" / "client-reports").mkdir(parents=True)
    _book(tmp_path, [("x", tpl)], fname="_unclassified/client-reports/x.xlsx")
    assert rd.collect_station_reports(tmp_path) == []


def test_writer_replaces_points_per_station_day(monkeypatch):
    from services.wecom_nominations import run_daily as rd
    seen = {}
    monkeypatch.setattr(rd, "_s3_put", lambda tmp, key: None)
    monkeypatch.setattr(rd, "_launch_writer", lambda w: seen.setdefault("w", w))
    rd.ship_station_reports([_rec()], "t")
    assert "DELETE FROM marketdata.bess_station_96" in seen["w"]
    compile(seen["w"], "writer", "exec")
