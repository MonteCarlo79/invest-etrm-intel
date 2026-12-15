"""滨州 bid derivation from chat messages. Synthetic messages paraphrasing the observed
12-05 → 12-11 timeline (energy bids, efficiency corrections, the 12-08 switch to 调频)."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from services.shandong_storage import bids as B

CST = ZoneInfo("Asia/Shanghai")
S_DEFAULT = ["不充不放"] * 10 + ["仅充电"] * 4 + ["不充不放"] * 4 + ["仅放电"] * 4 + ["不充不放"] * 2
S_TEMPLATE = ["不充不放"] * 8 + ["仅充电"] * 6 + ["不充不放"] * 3 + ["仅放电"] * 4 + ["不充不放"] * 3


def ts(s: str) -> datetime:
    return datetime.strptime("2026-" + s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)


def m(when: str, sender: str, text: str, kind: str = "text", recalled: bool = False) -> dict:
    t = ts(when)
    return {"id": str((int(t.timestamp()) << 32) | 7), "time": t.isoformat(), "sender": sender, "self": False,
            "kind": kind, "text": text, "file_name": "", "file_size": "", "recall_notice": False,
            "recalled": recalled, "edits": []}


def st(when: str, sender: str, kind: str, states: list) -> dict:
    return {"posted_at": ts(when).isoformat(), "sender": sender, "kind": kind, "states": states,
            "message_id": m(when, sender, "")["id"]}


def one(rows: list[dict]) -> dict:
    assert len(rows) == 1, rows
    return rows[0]


@pytest.fixture(autouse=True)
def _default_cutoff(monkeypatch):
    monkeypatch.delenv("SHANDONG_BID_CUTOFF", raising=False)


def test_classify_patterns():
    assert B.classify("明日申报电能量\n申报充电-80，放电60\n储能转换效率94%") == {
        "mode": "energy", "charge": -80.0, "discharge": 60.0, "efficiency": 94.0, "fm_price": None, "no_change": False}
    assert B.classify("明天申报策略调整，明日申报调频\n申报价格2元") == {
        "mode": "fm", "charge": None, "discharge": None, "efficiency": None, "fm_price": 2.0, "no_change": False}
    assert B.classify("储能转换率先填93%")["efficiency"] == 93.0
    assert B.classify("根据最新供需预测，上午申报无需更改")["no_change"] is True
    assert B.classify("好的") is None


def test_energy_bid_with_same_day_efficiency_correction():
    fix = m("12-06 14:39:57", "高婷婷", "明日申报电能量\n申报充电-80，放电60\n储能转换效率93%，  把上午申报的储能转换效率改到93%")
    row = one(B.derive([m("12-06 10:45:22", "高婷婷", "明日申报电能量\n申报充电-80，放电60\n储能转换效率94%"),
                        m("12-06 10:47:53", "用户174271", "", "image"), fix,
                        m("12-06 14:48:57", "用户174271", "", "image"),
                        m("12-06 14:49:51", "高婷婷", "OK")], []))
    assert (row["asset_code"], row["trading_day"], row["bid_date"]) == ("binzhou", "2026-12-07", "2026-12-06")
    assert (row["mode"], row["charge"], row["discharge"], row["efficiency"]) == ("energy", -80.0, 60.0, 93.0)
    assert (row["freq_bid"], row["freq_price"]) == (False, None)
    assert row["submitted_at"] == "2026-12-06T14:48:57+08:00"
    assert row["effective_message_ids"] == [fix["id"]] and "改到93%" in row["raw_text"]
    assert (row["cutoff"], row["cutoff_provisional"], row["unlisted_sender"]) == ("17:00", True, False)


def test_switch_energy_to_fm_same_day():
    row = one(B.derive([m("12-08 10:37:45", "高婷婷", "明日申报电能量\n申报充电-80，放电80\n储能转换效率93%"),
                        m("12-08 11:20:49", "用户174271", "", "image"),
                        m("12-08 14:43:54", "高婷婷", "明天申报策略调整，明日申报调频\n申报价格2元"),
                        m("12-08 14:52:24", "用户174271", "", "image"),
                        m("12-08 14:52:25", "用户174271", "已提交")], []))
    assert (row["trading_day"], row["mode"], row["freq_bid"], row["freq_price"]) == ("2026-12-09", "fm", True, 2.0)
    assert (row["charge"], row["discharge"], row["efficiency"]) == (None, None, 93.0)
    assert row["submitted_at"] == "2026-12-08T14:52:24+08:00"
    assert sum("applied" in e["flags"] for e in row["messages"]) == 2      # the losing energy bid stays visible


DAY_1209 = [m("12-09 10:34:52", "高婷婷", "明日申报调频\n申报价格10.9元"),
            m("12-09 10:36:50", "用户174271", "", "image"),
            m("12-09 10:37:58", "高婷婷", "储能转换率先填93%"),
            m("12-09 10:38:42", "用户174271", "", "image"),
            m("12-09 14:36:35", "高婷婷", "明日申报调频\n申报价格2元"),
            m("12-09 14:41:54", "用户174271", "", "image")]


def test_fm_correction_last_before_cutoff_wins():
    row = one(B.derive(DAY_1209, []))
    assert (row["trading_day"], row["mode"], row["freq_price"], row["efficiency"]) == ("2026-12-10", "fm", 2.0, 93.0)
    assert row["submitted_at"] == "2026-12-09T14:41:54+08:00"


def test_late_message_flagged():
    late = m("12-09 17:30:00", "高婷婷", "明日申报调频\n申报价格5元")
    row = one(B.derive(DAY_1209 + [late], []))
    assert row["freq_price"] == 2.0
    entry = next(e for e in row["messages"] if e["id"] == late["id"])
    assert "late" in entry["flags"] and "applied" not in entry["flags"]


def test_unlisted_sender_flagged():
    other = m("12-10 11:00:00", "zhiqiang hou", "明日申报调频 申报价格3元")
    row = one(B.derive([m("12-10 10:55:09", "高婷婷", "明日申报调频\n申报价格1元"), other], []))
    assert (row["freq_price"], row["unlisted_sender"]) == (1.0, True)
    assert next(e for e in row["messages"] if e["id"] == other["id"])["flags"] == ["unlisted"]
    alone = one(B.derive([dict(other, id=str(int(other["id"]) + (86400 << 32)),
                               time="2026-12-11T11:00:00+08:00")], []))
    assert (alone["trading_day"], alone["mode"], alone["unlisted_sender"]) == ("2026-12-12", None, True)


def test_no_change_kept_not_applied():
    keep = m("12-10 14:41:11", "高婷婷", "申报策略无需修改")
    row = one(B.derive([m("12-10 10:55:09", "高婷婷", "明日申报调频\n申报价格1元"),
                        m("12-10 10:58:17", "用户174271", "已提交"), keep,
                        m("12-10 14:41:27", "用户174271", "👌")], []))
    assert (row["mode"], row["freq_price"], row["submitted_at"]) == ("fm", 1.0, "2026-12-10T10:58:17+08:00")
    assert next(e for e in row["messages"] if e["id"] == keep["id"])["flags"] == ["no_change"]


def test_status_template_then_default():
    rows = B.derive([m("12-08 10:37:45", "高婷婷", "明日申报电能量\n申报充电-80，放电80\n储能转换效率93%"),
                     m("12-10 10:55:09", "高婷婷", "明日申报调频\n申报价格1元")],
                    [st("12-06 11:18:46", "高婷婷", "status_default", S_DEFAULT),
                     st("12-08 10:38:01", "高婷婷", "status", S_TEMPLATE),
                     st("12-10 18:00:00", "高婷婷", "status", S_TEMPLATE)])          # after the cutoff: ignored
    by = {r["trading_day"]: r for r in rows}
    assert sorted(by) == ["2026-12-07", "2026-12-09", "2026-12-11"]
    assert (by["2026-12-09"]["status_source"], by["2026-12-09"]["status_24h"]) == ("template", S_TEMPLATE)
    assert (by["2026-12-11"]["status_source"], by["2026-12-11"]["status_24h"]) == ("default", S_DEFAULT)
    assert (by["2026-12-07"]["mode"], by["2026-12-07"]["status_source"]) == (None, "default")


def test_recalled_message_ignored():
    gone = m("12-09 10:34:52", "高婷婷", "明日申报调频\n申报价格10.9元", recalled=True)
    row = one(B.derive([gone, m("12-09 10:40:00", "高婷婷", "明日申报调频\n申报价格2元")], []))
    assert row["freq_price"] == 2.0
    assert next(e for e in row["messages"] if e["id"] == gone["id"])["flags"] == ["recalled"]


def test_cutoff_env_override(monkeypatch):
    monkeypatch.setenv("SHANDONG_BID_CUTOFF", "14:30")
    row = one(B.derive(DAY_1209, []))
    assert (row["freq_price"], row["cutoff"], row["cutoff_provisional"]) == (10.9, "14:30", True)
    assert row["submitted_at"] == "2026-12-09T10:38:42+08:00"
