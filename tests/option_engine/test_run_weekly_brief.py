# tests/option_engine/test_run_weekly_brief.py
from datetime import date
from pathlib import Path

import subprocess

import pytest

from services.option_engine import run_weekly_brief as wb

ROOT = Path(__file__).resolve().parents[2]
RUN_DATE = date(2026, 12, 7)          # Monday -> brief week 2026-11-28..12-04, 2026-W49

SIG = {"kind": "signal", "province": "山东", "asset_type": "market",
       "scan_key": "price_level_rt",
       "evidence": {"direction": "low", "week_value_yuan_mwh": 210.0,
                    "percentile": 5.0, "window": "x"}}


def _row(cid, kind, prov, at, key, evidence, thesis=None):
    return {"id": cid, "kind": kind, "province": prov, "asset_type": at,
            "thesis": thesis, "evidence_json": evidence,
            "signature": f"{kind}|{prov}|{at}|{key}"}


CARD_ROWS = {
    11: _row(11, "signal", "山东", "market", "price_level_rt",
             {"direction": "low", "week_value_yuan_mwh": 210.0, "percentile": 5.0,
              "window": "x"}, thesis="山东现货走低"),
    12: _row(12, "signal", "山西", "market", "intraday_spread",
             {"week_value_yuan_mwh": 600.0, "percentile": 95.0}),
    21: _row(21, "trading", "山东", "retail", "retail_spot_share",
             {"week_rt_yuan_mwh": 210.0, "contract_yuan_mwh": 380.0, "gap_yuan_mwh": 170.0,
              "advice": "执行", "thresholds": {"a": 1}}),
    31: _row(31, "trading", "广东", "bess", "da_rt_basis", {"z": 2.4}),
}


@pytest.fixture
def stubs(monkeypatch):
    calls = {"written": [], "process": [], "sweeps": []}
    calls["screen"] = []

    def screen(cmd, **k):
        calls["screen"].append((cmd, k))
        return subprocess.CompletedProcess(cmd, 0, stdout="  OK ...\nscreen done: 80 valued, 36 skipped\n",
                                           stderr="")
    monkeypatch.setattr(wb.subprocess, "run", screen)
    monkeypatch.setattr(wb, "_scalar", lambda eng, sql: "2026-12-06")
    monkeypatch.setattr(wb.scans_signals, "scan_signals",
                        lambda eng, d: ([dict(SIG)], [{"province": "河北", "scan_key": "price_level_rt",
                                                        "reason": "5/7 days of data in week"}]))
    monkeypatch.setattr(wb.scans_signals, "read_spot_daily", lambda eng, since: None)
    monkeypatch.setattr(wb.scans_signals, "weekly_rt_from_daily", lambda *a: {"山东": 210.0})
    monkeypatch.setattr(wb.scans_signals, "read_retail_contract_price", lambda eng, we: {"山东": 380.0})
    monkeypatch.setattr(wb.scans_signals, "read_bess_fleet", lambda eng: {})

    def process(eng, sweep, scan, cands, kwargs, client=None, scan_date=None):
        calls["process"].append((sweep, scan, len(cands)))
        if scan == "signals":
            return {"saved": 1, "carried": 1, "skipped": 0, "errors": [],
                    "card_ids": [11], "carried_ids": [12]}
        return {"saved": 1, "carried": 0, "skipped": 0, "errors": [],
                "card_ids": [21], "carried_ids": []}
    monkeypatch.setattr(wb.scout, "process_candidates", process)

    def sweep(eng, name, client=None, provinces=None, scan_date=None):
        calls["sweeps"].append(name)
        if name == "trading":
            return {"saved": 0, "carried": 1, "skipped": 0, "errors": [], "scans_ran": 3,
                    "card_ids": [], "carried_ids": [31]}
        return {"saved": 2, "carried": 0, "skipped": 0, "errors": [], "scans_ran": 3,
                "card_ids": [41, 42], "carried_ids": []}
    monkeypatch.setattr(wb.scout, "run_sweep", sweep)
    monkeypatch.setattr(wb, "_read_cards",
                        lambda eng, ids: [CARD_ROWS[i] for i in ids if i in CARD_ROWS])
    monkeypatch.setattr(wb, "load_from_db", lambda eng: {
        "defaults": {"hurdle_rate_pct": 8}, "overrides": {}, "note_asof": "2026-12-01",
        "source": "vault"})
    monkeypatch.setattr(wb.scans_investment, "read_cells_two_asof", lambda eng: ([], []))
    monkeypatch.setattr(wb.scans_investment, "compute_irr_rank", lambda l, p, a: {
        "ranked": [
            {"province": "山东", "asset_type": "bess", "duration_h": 2.0, "irr": 0.12,
             "hurdle": 0.08, "irr_change_pp": 1.5, "rank": 1},
            {"province": "山西", "asset_type": "bess", "duration_h": 2.0, "irr": 0.05,
             "hurdle": 0.08, "irr_change_pp": -0.2, "rank": 2},
        ],
        "candidates": [], "dropped": [{"province": "甘肃", "asset_type": "solar"}],
        "unknown": []})
    monkeypatch.setattr(wb, "_asof", lambda eng: {"prices": "2026-12-04",
                                                   "fundamentals": "2026-12-05",
                                                   "snapshot": "2026-12-07"})
    monkeypatch.setattr(wb, "_write_brief", lambda eng, row: calls["written"].append(row))
    monkeypatch.setattr(wb, "_stage_zones", lambda eng, ctx: {"reason": None, "asof": "2026-12-06"})
    return calls


def test_failed_stage_does_not_stop_later_stages(stubs, monkeypatch):
    monkeypatch.setattr(wb.subprocess, "run", lambda cmd, **k: subprocess.CompletedProcess(
        cmd, -9, stdout="", stderr="loading\nKilled\n"))
    row = wb.run(None, RUN_DATE, client=None)
    st = row["stages"]
    assert st["snapshot"]["status"] == "failed"
    assert st["snapshot"]["reason"] == "exit -9 (OOM?): Killed"
    assert st["signals"]["status"] == "ok" and st["trading"]["status"] == "ok"
    assert st["investment"]["status"] == "ok"
    assert row["content"]["investment"]["top"]
    assert st["brief"]["status"] == "ok"
    assert len(stubs["written"]) == 1 and stubs["written"][0]["iso_week"] == "2026-W49"


def test_snapshot_exit_137_flagged_oom(stubs, monkeypatch):
    monkeypatch.setattr(wb.subprocess, "run", lambda cmd, **k: subprocess.CompletedProcess(
        cmd, 137, stdout="", stderr=""))
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["snapshot"]["reason"] == "exit 137 (OOM?)"


def test_snapshot_success_runs_child_with_counts(stubs):
    row = wb.run(None, RUN_DATE, client=None)
    snap = row["stages"]["snapshot"]
    assert snap == {"status": "ok", "reason": "cells ok=80 skipped=36", "asof": "2026-12-06"}
    cmd, kw = stubs["screen"][0]
    assert cmd[1:] == ["-m", "services.option_engine.run_option_batch", "--screen",
                       "--paths", "200"]
    assert kw["timeout"] == 5400 and kw["capture_output"] is True


def test_snapshot_zero_cells_written_fails(stubs, monkeypatch):
    monkeypatch.setattr(wb.subprocess, "run", lambda cmd, **k: subprocess.CompletedProcess(
        cmd, 0, stdout="screen done: 0 valued, 116 skipped\n", stderr=""))
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["snapshot"] == {"status": "failed",
                                         "reason": "0 cells written, 116 skipped", "asof": None}


def test_snapshot_no_counts_and_asof_not_advanced_fails(stubs, monkeypatch):
    monkeypatch.setattr(wb.subprocess, "run", lambda cmd, **k: subprocess.CompletedProcess(
        cmd, 0, stdout="", stderr=""))
    monkeypatch.setattr(wb, "_scalar", lambda eng, sql: "2020-01-01")   # same before and after
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["snapshot"]["status"] == "failed"
    assert "did not advance" in row["stages"]["snapshot"]["reason"]


def test_card_read_failure_downgrades_stage(stubs, monkeypatch):
    def boom(eng, ids):
        raise RuntimeError("db gone")
    monkeypatch.setattr(wb, "_read_cards", boom)
    row = wb.run(None, RUN_DATE, client=None)
    st = row["stages"]
    assert st["signals"]["status"] == "failed" and st["signals"]["reason"].startswith("card read:")
    assert st["trading"]["status"] == "failed" and "db gone" in st["trading"]["reason"]
    assert row["content"]["signals"] == [] and st["brief"]["status"] == "ok"


def test_brief_includes_carried_cards(stubs):
    row = wb.run(None, RUN_DATE, client=None)
    c = row["content"]
    sig = {e["card_id"]: e for e in c["signals"]}
    assert set(sig) == {11, 12}
    assert sig[11]["status"] == "new" and sig[11]["thesis"] == "山东现货走低"
    assert sig[12]["status"] == "carried" and sig[12]["scan_key"] == "intraday_spread"
    assert set(sig[11]["evidence"]) == {"week_value_yuan_mwh", "percentile"}   # numbers only
    tr = {e["card_id"]: e for e in c["trading"]}
    assert set(tr) == {21, 31}
    assert tr[21]["advice"] == "执行" and tr[21]["status"] == "new"
    assert tr[31]["status"] == "carried"
    assert "thresholds" not in tr[21]["evidence"] and len(tr[21]["evidence"]) <= 8
    assert c["cards"] == {"saved": 4, "carried": 2}
    assert stubs["sweeps"] == ["trading", "investment"]


def test_all_errors_stage_is_failed(stubs, monkeypatch):
    """Final review I-1: errors and nothing saved or carried → failed with the reason."""
    def process(eng, sweep, scan, cands, kwargs, client=None, scan_date=None):
        return {"saved": 0, "carried": 0, "skipped": 2,
                "errors": [{"candidate": "a", "error": "x"}, {"candidate": "b", "error": "y"}],
                "card_ids": [], "carried_ids": []}
    monkeypatch.setattr(wb.scout, "process_candidates", process)

    def sweep(eng, name, client=None, provinces=None, scan_date=None):
        return {"saved": 0, "carried": 0, "skipped": 0, "errors": [{"scan": "s", "error": "e"}],
                "scans_ran": 0, "card_ids": [], "carried_ids": []}
    monkeypatch.setattr(wb.scout, "run_sweep", sweep)
    row = wb.run(None, RUN_DATE, client=None)
    st = row["stages"]
    assert st["signals"] == {"status": "failed", "reason": "2 scan/candidate error(s)", "asof": None}
    assert st["trading"] == {"status": "failed", "reason": "3 scan/candidate error(s)", "asof": None}
    # investment: sweep errors only warn — the independently computed IRR table still renders
    assert st["investment"]["status"] == "ok"
    assert st["investment"]["reason"] == "1 scan/candidate error(s)"
    assert row["content"]["investment"]["top"]
    assert st["brief"]["status"] == "ok"


def test_partial_errors_stage_stays_ok_with_reason(stubs, monkeypatch):
    def process(eng, sweep, scan, cands, kwargs, client=None, scan_date=None):
        return {"saved": 1, "carried": 0, "skipped": 1, "errors": [{"candidate": "a", "error": "x"}],
                "card_ids": [11], "carried_ids": []}
    monkeypatch.setattr(wb.scout, "process_candidates", process)
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["signals"]["status"] == "ok"
    assert row["stages"]["signals"]["reason"] == "1 scan/candidate error(s)"


def test_entry_carries_scan_date_and_direction(stubs, monkeypatch):
    rows = dict(CARD_ROWS)
    rows[11] = dict(rows[11], scan_date=date(2026, 12, 7))
    monkeypatch.setattr(wb, "_read_cards",
                        lambda eng, ids: [rows[i] for i in ids if i in rows])
    row = wb.run(None, RUN_DATE, client=None)
    sig = {e["card_id"]: e for e in row["content"]["signals"]}
    assert sig[11]["scan_date"] == "2026-12-07" and sig[11]["direction"] == "low"
    assert sig[12]["scan_date"] is None and sig[12]["direction"] is None
    assert "direction" not in sig[11]["evidence"]


def test_extract_and_score_marked_skipped(stubs):
    row = wb.run(None, RUN_DATE, client=None)
    st = row["stages"]
    assert list(st) == ["extract", "snapshot", "signals", "trading", "investment", "zones",
                       "score", "brief"]
    assert st["extract"] == {"status": "skipped", "reason": "Stage 2", "asof": None}
    assert st["score"] == {"status": "skipped", "reason": "Stage 4", "asof": None}


def test_content_has_asof_and_assumptions(stubs):
    row = wb.run(None, RUN_DATE, client=None)
    c = row["content"]
    assert c["week"] == {"iso": "2026-W49", "start": "2026-11-28", "end": "2026-12-04"}
    assert c["asof"] == {"prices": "2026-12-04", "fundamentals": "2026-12-05",
                         "snapshot": "2026-12-07"}
    assert c["assumptions"]["source"] == "vault" and c["assumptions"]["note_asof"] == "2026-12-01"
    assert c["assumptions"]["defaults"]["hurdle_rate_pct"] == 8
    inv = c["investment"]
    assert [r["province"] for r in inv["top"]] == ["山东"]
    assert [r["province"] for r in inv["movers"]] == ["山东"]
    assert inv["dropped"][0]["province"] == "甘肃"
    assert c["skips"][0]["reason"] == "5/7 days of data in week"
    assert row["stages"]["signals"]["asof"] == "2026-12-04"
    assert row["stages"]["investment"]["asof"] == "2026-12-07"


def test_investment_passes_hours_unverified_and_assumption_notes(stubs, monkeypatch):
    """Task 2 (renewable volume): out-of-band cells and validation notes reach the brief."""
    hu = [{"province": "冀北", "asset_type": "wind", "full_load_hours": 3.2, "band": [1000, 3800]}]
    monkeypatch.setattr(wb.scans_investment, "compute_irr_rank", lambda l, p, a: {
        "ranked": [], "candidates": [], "dropped": [], "unknown": [], "hours_unverified": hu})
    monkeypatch.setattr(wb, "load_from_db", lambda eng: {
        "defaults": {}, "overrides": {}, "note_asof": None, "source": "vault",
        "notes": ["山东 风电：机制电量比例 60% 未填电价，按 0 计"]})
    c = wb.run(None, RUN_DATE, client=None)["content"]
    assert c["investment"]["hours_unverified"] == hu
    assert c["assumptions"]["notes"] == ["山东 风电：机制电量比例 60% 未填电价，按 0 计"]


def test_investment_passes_method_changed(stubs, monkeypatch):
    mc = [{"province": "蒙西", "asset_type": "wind"}]
    monkeypatch.setattr(wb.scans_investment, "compute_irr_rank", lambda l, p, a: {
        "ranked": [], "candidates": [], "dropped": [], "unknown": [], "hours_unverified": [],
        "method_changed": mc})
    c = wb.run(None, RUN_DATE, client=None)["content"]
    assert c["investment"]["method_changed"] == mc


def test_snapshot_failed_investment_still_reports(stubs, monkeypatch):
    def hang(cmd, **k):
        raise subprocess.TimeoutExpired(cmd, k["timeout"])
    monkeypatch.setattr(wb.subprocess, "run", hang)
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["snapshot"] == {"status": "failed",
                                         "reason": "timeout after 5400 s", "asof": None}
    assert row["stages"]["investment"]["status"] == "ok"
    assert [r["province"] for r in row["content"]["investment"]["top"]] == ["山东"]


def test_default_run_date_is_cst(stubs, monkeypatch):
    from datetime import datetime as real_dt

    class FakeDT(real_dt):
        @classmethod
        def now(cls, tz=None):
            # Fri 2026-12-11 20:00 UTC = Sat 2026-12-12 04:00 CST: the CST date
            # closes week W50 (ends Fri 12-11); a UTC date would give W49.
            return real_dt(2026, 12, 11, 20, 0, tzinfo=wb.timezone.utc).astimezone(tz)
    monkeypatch.setattr(wb, "datetime", FakeDT)
    row = wb.run(None, None, client=None)
    assert row["iso_week"] == "2026-W50" and row["content"]["week"]["end"] == "2026-12-11"


def test_main_exit_1_when_row_not_written(stubs, monkeypatch):
    def fail(eng, row):
        raise RuntimeError("db down")
    monkeypatch.setattr(wb, "_write_brief", fail)
    monkeypatch.setattr(wb, "_engine", lambda: None)
    assert wb.main(["--date", "2026-12-07"]) == 1


def test_main_exit_0_when_row_written(stubs, monkeypatch):
    monkeypatch.setattr(wb, "_engine", lambda: None)
    monkeypatch.setattr(wb, "is_llm_available", lambda: False)
    assert wb.main(["--date", "2026-12-07"]) == 0


def test_write_brief_upsert_keeps_sent_at(monkeypatch):
    executed = []

    class Conn:
        def execute(self, stmt, params=None):
            executed.append((str(stmt), params))

    class Eng:
        def begin(self):
            class Ctx:
                def __enter__(s):
                    return Conn()

                def __exit__(s, *a):
                    return False
            return Ctx()
    wb._write_brief(Eng(), {"iso_week": "2026-W49", "generated_at": None,
                            "week_start": date(2026, 11, 28), "week_end": date(2026, 12, 4),
                            "stages": {}, "content": {}})
    upsert = executed[-1][0]
    assert "ON CONFLICT (iso_week) DO UPDATE SET" in upsert
    assert "sent_at" not in upsert
    assert any("CREATE TABLE IF NOT EXISTS reports.weekly_brief" in s for s, _ in executed)


def test_kind_migration_sql_present():
    sql = (ROOT / "db/ddl/marketdata/option_opportunity_cards_kind_migration.sql").read_text(
        encoding="utf-8")
    assert "SET lock_timeout = '5s';" in sql
    assert sql.index("lock_timeout") < sql.index("ALTER TABLE")
    assert "DROP CONSTRAINT IF EXISTS option_opportunity_cards_kind_check" in sql
    assert "ADD CONSTRAINT option_opportunity_cards_kind_check" in sql
    assert "'signal'" in sql


def test_cards_ddl_has_no_alter_but_inline_signal():
    """store.ensure_table runs this file before every save — no ALTER (lock
    churn); fresh tables still get 'signal' via the inline CHECK."""
    sql = (ROOT / "db/ddl/marketdata/option_opportunity_cards.sql").read_text(encoding="utf-8")
    assert "ALTER" not in sql.upper()
    assert "kind IN ('permit','mna','trading','signal')" in sql


def test_dockerfile_copies_ddl():
    df = (ROOT / "apps/deal_structurer/Dockerfile").read_text(encoding="utf-8")
    assert ("COPY db/ddl/marketdata/option_opportunity_cards.sql "
            "./db/ddl/marketdata/option_opportunity_cards.sql") in df
    assert "COPY db/ddl/reports/weekly_brief.sql ./db/ddl/reports/weekly_brief.sql" in df
    assert ("COPY db/ddl/marketdata/option_opportunity_cards_kind_migration.sql "
            "./db/ddl/marketdata/option_opportunity_cards_kind_migration.sql") in df
    ignore = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert "!db/ddl/marketdata/option_opportunity_cards.sql" in ignore
    assert "!db/ddl/reports/weekly_brief.sql" in ignore      # db/ is excluded from the context
    assert "!db/ddl/marketdata/option_opportunity_cards_kind_migration.sql" in ignore


def test_run_sweep_returns_card_and_carried_ids(monkeypatch):
    from services.option_engine.scout import scout
    monkeypatch.setattr(scout.scans_trading, "scan_da_rt_basis", lambda eng, **k: [
        {"kind": "trading", "province": "山东", "asset_type": "bess", "scan_key": "a", "evidence": {"z": 2}},
        {"kind": "trading", "province": "山西", "asset_type": "bess", "scan_key": "b", "evidence": {"z": 2}}])
    monkeypatch.setattr(scout.scans_trading, "scan_nodal_pf_outliers", lambda eng, **k: [])
    monkeypatch.setattr(scout.scans_trading, "scan_interconnector_windows", lambda eng, **k: [])
    monkeypatch.setattr(scout.store, "recent_same_signature", lambda eng, sig, **k:
                        {"id": 9, "evidence_json": {"z": 2}} if "山西" in sig else None)
    monkeypatch.setattr(scout.store, "mark_carried", lambda eng, cid: None)
    monkeypatch.setattr(scout.store, "save_card", lambda eng, card: 5)
    monkeypatch.setattr(scout, "validate_candidate", lambda eng, c: ("pending", {}))
    out = scout.run_sweep(None, "trading", client=None)
    assert out["card_ids"] == [5] and out["carried_ids"] == [9]


# ── zones stage ──────────────────────────────────────────────────────────────

import pandas as pd  # noqa: E402

REAL_ZONES = wb._stage_zones      # captured at import, before the fixture stubs it


def _prof(name, zt, grade, rank, night=0.0):
    return {"node_name": name, "zone_type": zt, "play": "p", "grade": grade,
            "signals": {"value_rank_pct": rank, "spread_2h_yuan_mwh": 123.456, "midday_gap": -1.234,
                        "evening_gap": 2.0, "night_gap": night}}


def _zone_env(monkeypatch, provinces, fail=(), profiles=None, prev=None, latest=None):
    stored = []
    monkeypatch.setattr(wb.nz_store, "table_exists", lambda eng: True)
    monkeypatch.setattr(wb.zone_rules, "load_rules", lambda eng: {"min_days": 60, "window_days": 90})
    monkeypatch.setattr(wb.zone_rules, "load_overrides", lambda eng, p: [])
    monkeypatch.setattr(wb.nz_signals, "list_provinces", lambda eng, md, wd=90: provinces)

    def read(eng, prov, end, wd, rules):
        if prov in fail:
            raise RuntimeError("timeout")
        return {"end": date(2026, 12, 6) if prov == "山东" else date(2026, 12, 5)}
    monkeypatch.setattr(wb.nz_signals, "read_province", read)
    monkeypatch.setattr(wb.nz_signals, "finalize_signals", lambda parts, rules: pd.DataFrame())
    monkeypatch.setattr(wb.nz_classify, "classify_province",
                        lambda sig, rules, is_m, ov: profiles)
    monkeypatch.setattr(wb.nz_store, "previous_grades", lambda eng, p, d: prev or {})
    monkeypatch.setattr(wb.nz_store, "latest_asof_by_province", lambda eng: latest or {})
    monkeypatch.setattr(wb.nz_store, "upsert_profiles",
                        lambda eng, p, d, rows, wd=90: stored.append((p, d, len(rows))) or len(rows))
    return stored


def test_zones_stage_content_shape(stubs, monkeypatch):
    profiles = [_prof("a", "平衡", "B", 60.0), _prof("b", "平衡", "A", 90.0),
                _prof("c", "平衡", "A", 95.55), _prof("d", "数据不足", None, None),
                _prof("e", "送出受限", "C", 5.0, night=-30.0), _prof("f", "送出受限", "C", 6.0, night=-50.0)]
    stored = _zone_env(monkeypatch, ["山东", "山西"], profiles=profiles, prev={"a": "A", "b": "A"})
    ctx = {"skips": []}
    res = REAL_ZONES(None, ctx)
    assert res == {"reason": None, "asof": "2026-12-06"}
    assert stored == [("山东", date(2026, 12, 6), 6), ("山西", date(2026, 12, 5), 6)]
    n = ctx["nodes"]["山东"]
    assert n["counts"] == {"平衡": 3, "数据不足": 1, "送出受限": 2}
    assert [e["node_name"] for e in n["top"]] == ["c", "b", "a", "f", "e"]   # ungraded "d" excluded
    assert n["top"][0] == {"node_name": "c", "zone_type": "平衡", "play": "p", "grade": "A",
                           "value_rank_pct": 95.5, "spread_2h_yuan_mwh": 123.5, "midday_gap": -1.2,
                           "evening_gap": 2.0, "night_gap": 0.0, "basis": "inferred"}
    assert [e["node_name"] for e in n["bottom"]] == ["f", "e"]
    assert [e["node_name"] for e in n["changed"]] == ["a"]
    assert n["changed"][0]["prev_grade"] == "A"
    assert n["grades"] == {"A": 2, "B": 1, "C": 2}
    assert n["window_days"] == 90 and n["asof"] == "2026-12-06"
    assert ctx["nodes"]["山西"]["asof"] == "2026-12-05"
    assert n["top"][0]["basis"] == "inferred"


def test_zones_failure_isolated(stubs, monkeypatch):
    profiles = [_prof("a", "平衡", "B", 60.0)]
    stored = _zone_env(monkeypatch, ["山东", "山西"], fail=("山西",), profiles=profiles)
    st, ctx = {}, {"skips": []}
    wb._run_stage(st, "zones", lambda: REAL_ZONES(None, ctx))
    assert st["zones"] == {"status": "ok", "reason": "1 province(s) failed", "asof": "2026-12-06"}
    assert [s[0] for s in stored] == ["山东"] and list(ctx["nodes"]) == ["山东"]
    assert ctx["skips"][0]["province"] == "山西" and "timeout" in ctx["skips"][0]["reason"]
    # all fail → stage failed, brief still written
    _zone_env(monkeypatch, ["山东", "山西"], fail=("山东", "山西"), profiles=profiles)
    monkeypatch.setattr(wb, "_stage_zones", REAL_ZONES)
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["zones"] == {"status": "failed", "reason": "all 2 province(s) failed",
                                      "asof": None}
    assert row["stages"]["signals"]["status"] == "ok" and row["stages"]["brief"]["status"] == "ok"
    assert row["content"]["nodes"] == {} and len(stubs["written"]) == 1


def test_dockerfile_copies_node_zones():
    df = (ROOT / "apps/deal_structurer/Dockerfile").read_text(encoding="utf-8")
    assert "COPY services/node_zones/ ./services/node_zones/" in df
    assert ("COPY db/ddl/marketdata/node_zone_profile.sql "
            "./db/ddl/marketdata/node_zone_profile.sql") in df
    ignore = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert "!services/node_zones/" in ignore
    assert "!db/ddl/marketdata/node_zone_profile.sql" in ignore


def test_zones_runs_after_investment_default():
    assert wb.DEFAULT_STAGES[-1] == "zones" and wb.STAGE_ORDER.index("zones") == \
        wb.STAGE_ORDER.index("investment") + 1


def test_zones_missing_table_fails_without_ddl(stubs, monkeypatch):
    class Eng:
        def __init__(self):
            self.sql = []

        def connect(self):
            outer = self

            class C:
                def __enter__(s):
                    return s

                def __exit__(s, *a):
                    return False

                def execute(s, stmt, params=None):
                    outer.sql.append(str(stmt))

                    class R:
                        def scalar(self):
                            return None
                    return R()
            return C()

        def begin(self):
            raise AssertionError("no DDL/writes expected")
    eng = Eng()
    st = {}
    wb._run_stage(st, "zones", lambda: REAL_ZONES(eng, {"skips": []}))
    assert st["zones"] == {"status": "failed", "asof": None, "reason":
                           "node_zone_profile table missing — apply db/ddl/marketdata/node_zone_profile.sql"}
    assert eng.sql and all("to_regclass" in q for q in eng.sql)


def test_zones_budget_skips_remaining(stubs, monkeypatch):
    stored = _zone_env(monkeypatch, ["山东", "山西", "河北"], profiles=[_prof("a", "平衡", "B", 60.0)])
    ticks = iter([0, 10, 4000, 4000])
    monkeypatch.setattr(wb.time, "monotonic", lambda: next(ticks))
    ctx = {"skips": []}
    res = REAL_ZONES(None, ctx)
    assert [s[0] for s in stored] == ["山东"]
    assert res["reason"] == "2 province(s) failed"
    assert [(s["province"], s["reason"]) for s in ctx["skips"]] == [
        ("山西", "budget exceeded"), ("河北", "budget exceeded")]


def test_run_with_real_zones_stage(stubs, monkeypatch):
    _zone_env(monkeypatch, ["山东"], profiles=[_prof("a", "平衡", "A", 80.0)])
    monkeypatch.setattr(wb, "_stage_zones", REAL_ZONES)
    row = wb.run(None, RUN_DATE, client=None)
    assert row["stages"]["zones"] == {"status": "ok", "reason": None, "asof": "2026-12-06"}
    assert row["content"]["nodes"]["山东"]["counts"] == {"平衡": 1}
    assert row["content"]["nodes"]["山东"]["top"][0]["node_name"] == "a"


def test_zone_entry_basis_owner_note():
    p = _prof("a", "平衡", "A", 90.0)
    assert wb._zone_entry({**p, "override": {"match": "a", "type": "平衡"}})["basis"] == "owner_note"
    assert wb._zone_entry({**p, "override": {"rejected": "x"}})["basis"] == "inferred"


def test_zones_bottom_includes_wind_rich_night_gap_ascending(stubs, monkeypatch):
    profiles = [_prof("e", "送出受限", "C", 5.0, night=-30.0), _prof("w", "风电富集", "C", 6.0, night=-60.0),
                _prof("s", "光伏富集", "B", 50.0, night=-90.0)]
    _zone_env(monkeypatch, ["山东"], profiles=profiles)
    ctx = {"skips": []}
    REAL_ZONES(None, ctx)
    assert [e["node_name"] for e in ctx["nodes"]["山东"]["bottom"]] == ["w", "e"]


def test_zones_province_order_stalest_first(stubs, monkeypatch):
    seen = []
    stored = _zone_env(monkeypatch, ["山东", "山西", "广东", "湖南"], profiles=[_prof("a", "平衡", "A", 9.0)],
                       latest={"山东": date(2026, 11, 29), "山西": date(2026, 11, 22), "湖南": date(2026, 11, 29)})
    REAL_ZONES(None, {"skips": []})
    assert [s[0] for s in stored] == ["广东", "山西", "山东", "湖南"]
