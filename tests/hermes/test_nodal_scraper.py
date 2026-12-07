"""Fengxing nodal scraper: province list, Beijing date, partial-day detection, patrol line."""
from datetime import date, datetime, timedelta, timezone

import pytest

from services.hermes import nodal_scraper as ns
from services.hermes import data_patrol as dp


def _rows(day: str, nodes: int, prov: str = "甘肃") -> list[dict]:
    return [{"node_name": f"{prov}.n{i}", "metric_time": f"{day} 00:15:00+08",
             "time_order_96": 1, "market_name": prov, "avg_node_price": 100.0}
            for i in range(nodes)]


class _Drive:
    """Fake OneDrive keyed by path; missing paths raise like Graph's 404."""
    def __init__(self, files: dict | None = None):
        self.files, self.uploads = dict(files or {}), []

    def read_file_by_path(self, path):
        if path not in self.files:
            raise FileNotFoundError(path)
        return ns._rows_to_csv_bytes(self.files[path])

    def upload_file(self, folder_path, filename, content):
        self.uploads.append(f"{folder_path}/{filename}")


def test_default_provinces_cover_subscription():
    p = ns._DEFAULT_PROVINCES
    assert len(p) == 19 and "浙江" not in p
    for name in ("安徽", "辽宁", "河北南网", "湖北", "黑龙江", "江西", "吉林", "青海", "蒙西"):
        assert name in p


def test_cst_today_is_beijing_date(monkeypatch):
    class _DT(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 5, 23, 30, tzinfo=timezone.utc).astimezone(tz)
    monkeypatch.setattr(ns, "datetime", _DT)
    assert ns._cst_today() == date(2026, 12, 6)   # 23:30 UTC = 07:30 CST next day


def test_scrape_daily_fetches_last_three_beijing_days(monkeypatch):
    seen = []
    monkeypatch.setattr(ns, "_cst_today", lambda: date(2026, 12, 6))
    monkeypatch.setattr(ns, "scrape_date",
                        lambda d, *a, **k: seen.append(d) or [])
    ns.scrape_daily(onedrive=None, api_key="k")
    assert seen == [date(2026, 12, 3), date(2026, 12, 4), date(2026, 12, 5)]


def test_patrol_problems_recorded_for_d_minus_2(monkeypatch):
    monkeypatch.setattr(ns, "_cst_today", lambda: date(2026, 12, 7))
    monkeypatch.setattr(ns, "scrape_date", lambda d, *a, **k: [
        {"province": "蒙西", "date": d, "status": "empty" if d == date(2026, 12, 6) else "ok",
         "rows": 0, "msg": ""}])
    recorded = {}
    monkeypatch.setattr(ns, "_record_last_run", lambda pg, res, day: recorded.update(day=day, res=res))
    ns.scrape_daily(onedrive=None, api_key="k", pg_url="pg")
    assert recorded["day"] == date(2026, 12, 5)
    assert ns.problems_for(recorded["res"], recorded["day"]) == []   # empty D-1 is not a problem


def test_daily_file_path():
    assert ns._onedrive_path("甘肃", date(2026, 12, 4)) == (
        "etrm/bess-platform/data/nodal/甘肃", "甘肃_2026-12-04.csv")


def test_partial_day_flagged(monkeypatch):
    prev = "etrm/bess-platform/data/nodal/甘肃/甘肃_2026-12-03.csv"
    import services.fengxing.nodal_price as fx
    monkeypatch.setattr(fx, "_fetch_day", lambda d, k, p: _rows("2026-12-04", 3))
    drive = _Drive({prev: _rows("2026-12-03", 479)})
    out = ns.scrape_date(date(2026, 12, 4), drive, "k", provinces=["甘肃"])
    assert drive.uploads == ["etrm/bess-platform/data/nodal/甘肃/甘肃_2026-12-04.csv"]
    assert out[0]["status"] == "partial"
    assert out[0]["nodes"] == 3 and out[0]["usual_nodes"] == 479
    assert "partial" in ns.format_summary(out)


def test_full_day_ok_and_no_previous_file_not_partial(monkeypatch):
    import services.fengxing.nodal_price as fx
    monkeypatch.setattr(fx, "_fetch_day", lambda d, k, p: _rows("2026-12-01", 5))
    out = ns.scrape_date(date(2026, 12, 1), _Drive(), "k", provinces=["甘肃"])
    assert out[0]["status"] == "ok"   # no previous day's file to compare with


def test_empty_province_reported(monkeypatch):
    import services.fengxing.nodal_price as fx
    monkeypatch.setattr(fx, "_fetch_day", lambda d, k, p: [])
    out = ns.scrape_date(date(2026, 12, 4), _Drive(), "k", provinces=["浙江"])
    assert out[0]["status"] == "empty"
    probs = ns.problems_for(out, date(2026, 12, 4))
    assert probs == [{"province": "浙江", "status": "empty", "nodes": None,
                      "usual_nodes": None, "msg": "API returned 0 rows"}]


def test_patrol_line_and_alert():
    probs = [{"province": "甘肃", "status": "partial", "nodes": 3, "usual_nodes": 479},
             {"province": "浙江", "status": "empty"}]
    assert dp.nodal_problem_text(probs) == "甘肃 部分(3/479节点) · 浙江 无数据"
    report = dp.PatrolReport(sources=[], kb_summaries=[], ingest_ops=None)
    assert not report.has_alerts
    report.nodal_problems, report.nodal_date = probs, "2026-12-05"
    assert report.has_alerts
    body = dp.build_summary_card(report)["elements"][0]["text"]["content"]
    assert "⚠️ 节点电价 2026-12-05: 甘肃 部分(3/479节点) · 浙江 无数据" in body


def test_refetch_merges_only_that_days_file(monkeypatch):
    path = "etrm/bess-platform/data/nodal/甘肃/甘肃_2026-12-04.csv"
    import services.fengxing.nodal_price as fx
    monkeypatch.setattr(fx, "_fetch_day", lambda d, k, p: _rows("2026-12-04", 479))
    drive = _Drive({path: _rows("2026-12-04", 3)})
    out = ns.scrape_date(date(2026, 12, 4), drive, "k", provinces=["甘肃"])
    assert out[0]["rows"] == 476          # 3 already in the day file, 476 new
