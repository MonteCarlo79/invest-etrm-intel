# tests/hermes/test_weekly_brief_delivery.py
"""Weekly market & opportunity brief — Hermes card, vault note, sending. All fakes."""
import json
from datetime import date

import psycopg2
import pytest

from services.hermes import weekly_brief as wb
from services.knowledge_pool import vault_writer


def _stages(**over):
    base = {k: {"status": "ok", "reason": None, "asof": "2026-12-05"}
            for k in ("snapshot", "signals", "trading", "investment", "brief")}
    base["extract"] = {"status": "skipped", "reason": "Stage 2", "asof": None}
    base["score"] = {"status": "skipped", "reason": "Stage 4", "asof": None}
    base.update(over)
    return base


def _sig(i, prov="山东"):
    return {"card_id": i, "kind": "signal", "province": prov, "asset_type": "market",
            "scan_key": "price_level_rt", "advice": None, "thesis": f"命题{i}",
            "evidence": {"week_value_yuan_mwh": 210.0, "percentile": 5.0}, "status": "new"}


def _trade(i):
    return {"card_id": 100 + i, "kind": "trading", "province": "山东", "asset_type": "retail",
            "scan_key": "retail_spot_share", "advice": "执行", "thesis": None,
            "evidence": {"gap_yuan_mwh": 170.0}, "status": "carried"}


def _inv(i, prov="蒙西"):
    return {"irr": 0.12, "irr_status": "ok", "province": prov, "asset_type": "bess",
            "duration_h": 4.0, "rank": i, "irr_prev": 0.10, "irr_change_pp": 2.0,
            "hurdle": 0.08}


def _row(**over):
    row = {
        "iso_week": "2026-W49", "week_start": date(2026, 11, 28), "week_end": date(2026, 12, 4),
        "stages": _stages(), "sent_at": None,
        "content": {
            "week": {"iso": "2026-W49", "start": "2026-11-28", "end": "2026-12-04"},
            "signals": [_sig(1)], "trading": [_trade(1)],
            "investment": {"top": [_inv(1)], "movers": [_inv(1)],
                           "dropped": [{**_inv(2, "某省"), "irr": 0.05, "irr_prev": 0.09}]},
            "assumptions": {"defaults": {"hurdle_rate_pct": 8}, "overrides": {},
                            "source": "vault", "note_asof": "2026-12-01T00:00:00+00:00"},
            "asof": {"prices": "2026-12-04", "fundamentals": "2026-12-03", "snapshot": "2026-12-05"},
            "skips": [], "cards": {"saved": 2, "carried": 1},
        },
    }
    row.update(over)
    return row


def _text(card):
    return json.dumps(card, ensure_ascii=False)


def test_card_sections_and_caps():
    row = _row()
    row["content"]["signals"] = [_sig(i) for i in range(12)]
    card = wb.build_card(row)
    assert card["header"]["title"]["content"] == "📊 市场与机会周报 2026-W49（2026-11-28–2026-12-04）"
    body = card["elements"][0]["text"]["content"]
    order = [body.index(s) for s in ("本周信号", "交易机会", "投资机会", "投资假设", "数据截至 / 失败阶段")]
    assert order == sorted(order)
    assert "另 4 条见笔记" in body
    assert body.count("命题") == 8
    assert "本周跌出" in body and "某省" in body
    assert "https://www.pjh-etrm.ai/deal-structurer/" in _text(card)
    assert "svc.sh start deal-structurer" in _text(card)


def test_card_shows_failed_stage():
    row = _row(stages=_stages(investment={"status": "failed", "reason": "MemoryError", "asof": None}))
    row["content"]["investment"] = {"top": [], "movers": [], "dropped": []}
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "⚠️ investment：MemoryError" in body
    inv_section = body[body.index("投资机会"):body.index("投资假设")]
    assert "无" not in inv_section.replace("无记录", "")  # no "nothing to report"


def test_card_shows_default_assumption_source():
    row = _row()
    row["content"]["assumptions"] = {"defaults": {}, "overrides": {}, "source": "default",
                                     "note_asof": None}
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "假设来源：默认值（未读取到笔记）" in body


def test_note_links_only_dossier_provinces():
    note = wb.render_note(_row())
    assert note.startswith("---\n")
    assert "note_type: weekly_brief" in note and "week: 2026-W49" in note
    assert "review_status: draft" in note
    assert "[[provinces/山东]]" in note
    assert "[[provinces/某省]]" not in note and "某省" in note


class _Cur:
    def __init__(self, conn): self.c = conn
    def execute(self, sql, params=None): self.c.calls.append((" ".join(sql.split()), params))
    def fetchone(self):
        sql = self.c.calls[-1][0]
        if "WHERE week_end" in sql:
            return self.c.window_row
        return self.c.newest_row
    def __enter__(self): return self
    def __exit__(self, *a): return False


class _Conn:
    def __init__(self, window_row=None, newest_row=None):
        self.window_row, self.newest_row = window_row, newest_row
        self.calls, self.commits, self.closed, self.rollbacks = [], 0, False, 0
    def cursor(self): return _Cur(self)
    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1
    def close(self): self.closed = True


def _tuple(row):
    return (row["iso_week"], None, row["week_start"], row["week_end"],
            row["stages"], row["content"], row["sent_at"])


class _Feishu:
    def __init__(self, fail_card=False):
        self.cards, self.texts, self.fail_card = [], [], fail_card
    def send_card(self, open_id, card):
        if self.fail_card:
            raise RuntimeError("boom")
        self.cards.append((open_id, card))
    def send_text(self, open_id, text): self.texts.append((open_id, text))


@pytest.fixture
def env(monkeypatch):
    e = {"uploads": [], "upload_ok": True}

    def _upload(area, filename, text, **kw):
        e["uploads"].append((area, filename, text))
        if e["upload_ok"]:
            vault_writer.last_error = None
            return {"path": f"{area}/{filename}", "etag": "x"}
        vault_writer.last_error = "HTTPError: 401"
        return None

    monkeypatch.setattr(vault_writer, "_upload_item", _upload)
    return e


def _patch_conn(monkeypatch, conn):
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: conn)


def test_missing_brief_sends_notice(monkeypatch, env):
    old = _row(week_end=date(2026, 11, 20), iso_week="2026-W47",
               stages=_stages(snapshot={"status": "failed", "reason": "OOM", "asof": None}))
    conn = _Conn(window_row=None, newest_row=_tuple(old))
    _patch_conn(monkeypatch, conn)
    fs = _Feishu()
    res = wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert fs.cards == [] and len(fs.texts) == 1
    assert fs.texts[0][1].startswith("⚠️ 本周市场与机会周报未生成（")
    assert "snapshot" in fs.texts[0][1] and "OOM" in fs.texts[0][1]
    assert conn.closed and res
    # no rows at all
    conn2 = _Conn()
    _patch_conn(monkeypatch, conn2)
    fs2 = _Feishu()
    wb.send_weekly_brief("postgresql://x", fs2, "ou_1")
    assert fs2.texts[0][1] == "⚠️ 本周市场与机会周报未生成（无记录）"


def test_note_written_and_sent_at_set(monkeypatch, env):
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    fs = _Feishu()
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert env["uploads"][0][:2] == ("briefs", "2026-W49-市场与机会周报.md")
    assert len(fs.cards) == 1 and fs.cards[0][0] == "ou_1"
    assert any("UPDATE reports.weekly_brief SET sent_at" in c[0] for c in conn.calls)
    assert conn.commits >= 1 and conn.closed
    assert "笔记写入失败" not in _text(fs.cards[0][1])


def test_note_failure_does_not_block_send(monkeypatch, env):
    env["upload_ok"] = False
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    fs = _Feishu()
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert "⚠️ 笔记写入失败：HTTPError: 401" in _text(fs.cards[0][1])
    assert any("sent_at" in c[0] for c in conn.calls)


def test_card_exception_falls_back_to_text_and_sets_sent_at(monkeypatch, env):
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    fs = _Feishu(fail_card=True)
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert len(fs.texts) == 1 and "2026-W49" in fs.texts[0][1]
    assert any("sent_at" in c[0] for c in conn.calls)


def test_send_failure_leaves_sent_at_unset_and_never_raises(monkeypatch, env):
    class _Dead(_Feishu):
        def send_text(self, open_id, text): raise RuntimeError("down")
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    res = wb.send_weekly_brief("postgresql://x", _Dead(fail_card=True), "ou_1")
    assert not any(c[0].startswith("UPDATE") for c in conn.calls)
    assert conn.closed and isinstance(res, str)


class _Resp:
    def __init__(self, status=200, body=None):
        self.status, self.body = status, body or {"code": 0}
    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status}")
    def json(self): return self.body


class _RawFeishu(_Feishu):
    def __init__(self, resp):
        super().__init__()
        self.resp, self.posts = resp, []
    def _request_with_token_retry(self, method, url, **kw):
        self.posts.append((method, url, kw))
        return self.resp
    def send_card(self, open_id, card):  # swallowing, like the real client
        raise AssertionError("must use the raw request path")


@pytest.mark.parametrize("resp", [_Resp(400), _Resp(200, {"code": 99991})])
def test_rejected_card_falls_back_to_text_and_sets_sent_at(monkeypatch, env, resp):
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    fs = _RawFeishu(resp)
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert fs.posts and fs.posts[0][2]["json"]["msg_type"] == "interactive"
    assert len(fs.texts) == 1 and "2026-W49" in fs.texts[0][1]
    assert any(c[0].startswith("UPDATE") for c in conn.calls)


def test_accepted_card_via_raw_path_sends_no_text(monkeypatch, env):
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    fs = _RawFeishu(_Resp(200))
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert fs.texts == [] and any(c[0].startswith("UPDATE") for c in conn.calls)


def test_db_connect_failure_sends_notice(monkeypatch, env):
    def _boom(*a, **k): raise RuntimeError("connection refused " + "x" * 400)
    monkeypatch.setattr(psycopg2, "connect", _boom)
    fs = _Feishu()
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    t = fs.texts[0][1]
    assert t.startswith("⚠️ 本周市场与机会周报未生成（") and "connection refused" in t
    assert len(t) <= 215


def test_idle_transaction_rolled_back_after_read(monkeypatch, env):
    conn = _Conn(window_row=_tuple(_row()))
    _patch_conn(monkeypatch, conn)
    wb.send_weekly_brief("postgresql://x", _Feishu(), "ou_1")
    assert conn.rollbacks >= 1


def test_skipped_stage_and_skips_rendered():
    row = _row(stages=_stages(signals={"status": "skipped", "reason": "not requested", "asof": None}))
    row["content"]["skips"] = [{"province": "山东", "scan_key": "price_level_rt",
                                "reason": "5/7 days of data in week"}]
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "⏭ signals：not requested" in body and "本周无新信号" not in body
    assert "跳过 1 个省份/指标" in body and "5/7 days" not in body
    note = wb.render_note(row)
    assert "5/7 days of data in week" in note and "[[provinces/山东]]" in note


# ── final review fixes ───────────────────────────────────────────────────────

def test_ok_stage_with_reason_renders_warning_line():
    """I-1: an ok stage with a reason shows ⚠️ <reason> inside its section."""
    row = _row(stages=_stages(
        signals={"status": "ok", "reason": "2 scan/candidate error(s)", "asof": "2026-12-04"},
        investment={"status": "ok", "reason": "1 scan/candidate error(s)", "asof": "2026-12-05"}))
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    sig = body[body.index("本周信号"):body.index("交易机会")]
    assert "⚠️ 2 scan/candidate error(s)" in sig and "命题1" in sig
    inv = body[body.index("投资机会"):body.index("投资假设")]
    assert "⚠️ 1 scan/candidate error(s)" in inv
    trade = body[body.index("交易机会"):body.index("投资机会")]
    assert "⚠️" not in trade


def test_failed_signals_stage_never_reads_as_no_signal():
    """I-1: the runner marks an all-errors stage failed → the card shows the failure."""
    row = _row(stages=_stages(signals={"status": "failed",
                                       "reason": "3 scan/candidate error(s)", "asof": None}))
    row["content"]["signals"] = []
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "⚠️ signals：3 scan/candidate error(s)" in body and "本周无新信号" not in body


def test_already_sent_row_sends_notice_not_card(monkeypatch, env):
    """I-2: the newest in-window row was already sent → notice, no second card, no update."""
    from datetime import datetime, timezone
    sent = _row(sent_at=datetime(2026, 12, 7, 1, 30, tzinfo=timezone.utc))
    conn = _Conn(window_row=_tuple(sent))
    _patch_conn(monkeypatch, conn)
    fs = _Feishu()
    res = wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert fs.cards == [] and env["uploads"] == []
    assert fs.texts[0][1] == ("⚠️ 本周市场与机会周报未生成（最新为 2026-W49，"
                              "已于 2026-12-07 09:30 发送）")
    assert not any(c[0].startswith("UPDATE") for c in conn.calls) and res


def test_stale_row_outside_seven_days_sends_notice(monkeypatch, env):
    """I-2: cutoff is today_cst − 7 days; a row older than that is missing."""
    from datetime import datetime, timedelta
    today = datetime.now(wb._CST).date()
    stale = _row(week_end=today - timedelta(days=8), iso_week="2026-W48")

    class _CutoffConn(_Conn):
        def cursor(self):
            conn = self

            class C(_Cur):
                def fetchone(self):
                    sql, params = conn.calls[-1]
                    if "WHERE week_end" in sql:
                        return _tuple(stale) if stale["week_end"] >= params[0] else None
                    return None
            return C(self)

    conn = _CutoffConn()
    _patch_conn(monkeypatch, conn)
    fs = _Feishu()
    wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    window = [p for s, p in conn.calls if "WHERE week_end" in s][0]
    assert window == (today - timedelta(days=7),)
    assert fs.cards == [] and fs.texts[0][1] == "⚠️ 本周市场与机会周报未生成（无记录）"


def test_investment_movers_first_then_top_then_dropped():
    """M-1."""
    body = wb.build_card(_row())["elements"][0]["text"]["content"]
    inv = body[body.index("投资机会"):body.index("投资假设")]
    assert inv.index("周环比变动") < inv.index("达标排名") < inv.index("本周跌出")


def test_carried_scan_date_titles_asof_direction_and_thesis_cap():
    """M-2, M-3, M-4."""
    row = _row()
    long = "长" * 70
    row["content"]["signals"] = [dict(_sig(1), thesis=long, direction="low")]
    row["content"]["trading"] = [dict(_trade(1), scan_date="2026-11-30")]
    row["stages"]["signals"]["asof"] = "2026-12-04"
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "本周信号（数据截至 2026-12-04）" in body
    assert "投资机会（数据截至 2026-12-05）" in body
    assert "山东 · price_level_rt 偏低" in body
    assert "（沿用 2026-11-30）" in body
    assert ("长" * 60 + "…") in body and ("长" * 61) not in body
    note = wb.render_note(row)
    assert long in note


def test_card_shows_hours_and_unverified_line():
    """Task 2 (renewable volume): wind/solar lines carry hours; out-of-band cells
    are held back in a 发电小时数待校准 line (card capped at 6, note lists all)."""
    row = _row()
    wind = {**_inv(1, "蒙西"), "asset_type": "wind", "duration_h": 0.0, "full_load_hours": 2512.4}
    row["content"]["investment"]["top"] = [wind, _inv(2)]
    hu = [{"province": f"省{i}", "asset_type": "wind" if i % 2 else "solar",
           "full_load_hours": 100.0 + i, "band": [1000, 3800]} for i in range(8)]
    row["content"]["investment"]["hours_unverified"] = hu
    row["content"]["assumptions"]["notes"] = ["山东 风电：机制电量 60% 未填电价，按 0 计"]
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    inv = body[body.index("投资机会"):body.index("投资假设")]
    assert "蒙西 wind 0h IRR 12.0%（门槛 8.0%） 周环比 +2.0pp · 2512 h" in inv
    assert "蒙西 bess 4h IRR 12.0%" in inv and "4h IRR 12.0%（门槛 8.0%） 周环比 +2.0pp · " not in inv
    line = next(l for l in inv.split("\n") if l.startswith("发电小时数待校准："))
    assert "省0 光伏 100 h" in line and "省1 风电 101 h" in line and "省5 风电 105 h" in line
    assert "省6" not in line and "等 8 个" in line
    note = wb.render_note(row)
    for i in range(8):
        assert f"省{i}" in note
    assert "山东 风电：机制电量 60% 未填电价，按 0 计" in note


def test_card_method_changed_line_and_note_list():
    row = _row()
    row["content"]["investment"]["method_changed"] = [
        {"province": "蒙西", "asset_type": "wind"}, {"province": "青海", "asset_type": "solar"}]
    body = wb.build_card(row)["elements"][0]["text"]["content"]
    assert "ℹ️ 风电/光伏发电量口径本周更新，周环比暂不比较（2 个）" in body
    assert "口径更新的格子" not in body
    note = wb.render_note(row)
    assert "周环比暂不比较（2 个）" in note and "蒙西]] 风电" in note and "青海]] 光伏" in note
    assert "周环比暂不比较" not in wb.build_card(_row())["elements"][0]["text"]["content"]


def test_card_without_hours_unverified_has_no_line():
    body = wb.build_card(_row())["elements"][0]["text"]["content"]
    assert "发电小时数待校准" not in body


def test_hours_entry_tags_parametric_profile():
    from services.hermes import weekly_brief as wbm
    assert wbm._hours_entry({"province": "贵州", "asset_type": "wind", "full_load_hours": 3067,
                             "reason": "parametric"}) == "贵州 风电 3067 h（通用曲线）"
    assert wbm._hours_entry({"province": "山东", "asset_type": "solar", "full_load_hours": 358,
                             "reason": "band"}) == "山东 光伏 358 h"
