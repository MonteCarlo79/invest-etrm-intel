# services/option_engine/run_weekly_brief.py
"""Weekly market & opportunity brief runner (Stage 1, Task 5).

    python -m services.option_engine.run_weekly_brief [--date 2026-12-07]

One pass, stages in order: extract (Stage 2, skipped) → snapshot
(batch.run_screen in a run_option_batch --screen child process) → signals
(deterministic weekly signal cards) → trading
(signal-driven action cards + the existing trading sweep) → investment
(investment sweep + IRR ranking table) → zones
(node zone profiles → marketdata.node_zone_profile) → score (Stage 4, skipped)
→ brief (upsert ``reports.weekly_brief`` by iso_week).

Every stage records ``{"status": "ok"|"failed"|"skipped", "reason", "asof"}``;
a failed stage never stops later stages (Global Constraints). Only the brief
stage's failure (row not written) makes ``main`` exit 1. The Hermes delivery
job (Task 6) reads the row and sends the Feishu card; this module never
touches Feishu.

Engine from PGURL (fallback DB_DSN). The LLM client is built in ``run`` only
when none is passed and ``is_llm_available()``; without one, cards save
without a thesis (scout's llm_unavailable path).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from sqlalchemy import text  # noqa: E402

from services.option_engine.scout import (  # noqa: E402
    scans_investment, scans_signals, scout, store,
)
from services.node_zones import classify as nz_classify  # noqa: E402
from services.node_zones import signals as nz_signals  # noqa: E402
from services.node_zones import store as nz_store  # noqa: E402
from shared import zone_rules  # noqa: E402
from shared.anthropic_client import is_llm_available, make_client  # noqa: E402
from shared.investment_assumptions import load_from_db  # noqa: E402

log = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DDL_PATH = _REPO_ROOT / "db" / "ddl" / "reports" / "weekly_brief.sql"

# Snapshot screen runs as a child process (OOM / hang isolation).
SCREEN_TIMEOUT_S = 5400
SCREEN_CMD = [sys.executable, "-m", "services.option_engine.run_option_batch",
              "--screen", "--paths", "200"]
_SCREEN_DONE_RE = re.compile(r"screen done: (\d+) valued, (\d+) skipped")
_SNAPSHOT_ASOF_SQL = "SELECT max(asof_date) FROM marketdata.option_value_snapshot"

DEFAULT_STAGES = ("snapshot", "signals", "trading", "investment", "zones")
STAGE_ORDER = ("extract", "snapshot", "signals", "trading", "investment", "zones",
               "score", "brief")
MAX_SKIPS = 50
MAX_EVIDENCE_KEYS = 8
MOVER_PP = 1.0
TOP_N = 10
ZONE_TOP_N = 5
ZONES_BUDGET_S = 3600
ZONE_CHANGED_MAX = 10
MENGXI = "蒙西"
_GRADE_ORDER = {"A": 0, "B": 1, "C": 2}
_ENTRY_NUM = ("value_rank_pct", "spread_2h_yuan_mwh", "midday_gap", "evening_gap", "night_gap")

_UPSERT = text("""
    INSERT INTO reports.weekly_brief
        (iso_week, generated_at, week_start, week_end, stages, content)
    VALUES (:iso_week, :generated_at, :week_start, :week_end,
            CAST(:stages AS jsonb), CAST(:content AS jsonb))
    ON CONFLICT (iso_week) DO UPDATE SET
        generated_at = EXCLUDED.generated_at,
        week_start   = EXCLUDED.week_start,
        week_end     = EXCLUDED.week_end,
        stages       = EXCLUDED.stages,
        content      = EXCLUDED.content
""")


def _engine():
    url = os.environ.get("PGURL") or os.environ.get("DB_DSN")
    if not url:
        raise SystemExit("PGURL (or DB_DSN) env var required — source config/.env first")
    from sqlalchemy import create_engine
    return create_engine(url, connect_args={"connect_timeout": 10})


# ── DB helpers (monkeypatched in tests) ──────────────────────────────────────

def ensure_table(eng) -> None:
    """Apply the DDL (store.ensure_table pattern: strip comments, split on ;)."""
    raw = _DDL_PATH.read_text(encoding="utf-8")
    bare = "\n".join(line.split("--", 1)[0] for line in raw.splitlines())
    with eng.begin() as conn:
        for stmt in bare.split(";"):
            if stmt.strip():
                conn.execute(text(stmt))


def _write_brief(eng, row: dict) -> None:
    ensure_table(eng)
    params = {
        "iso_week": row["iso_week"],
        "generated_at": row["generated_at"],
        "week_start": row["week_start"],
        "week_end": row["week_end"],
        "stages": json.dumps(store._json_safe(row["stages"]), ensure_ascii=False),
        "content": json.dumps(store._json_safe(row["content"]), ensure_ascii=False),
    }
    with eng.begin() as conn:
        conn.execute(_UPSERT, params)


def _read_cards(eng, ids: list[int]) -> list[dict]:
    """Card rows for ``ids`` (saved this run or the prior card a carry points
    at), in ``ids`` order."""
    if not ids:
        return []
    with eng.connect() as conn:
        rows = conn.execute(text(
            "SELECT id, kind, province, asset_type, thesis, evidence_json, signature, scan_date "
            "FROM marketdata.option_opportunity_cards "
            "WHERE id = ANY(CAST(:ids AS bigint[]))"),
            {"ids": [int(i) for i in ids]}).mappings().fetchall()
    by_id = {r["id"]: dict(r) for r in rows}
    return [by_id[i] for i in ids if i in by_id]


def _scalar(eng, sql: str):
    try:
        with eng.connect() as conn:
            v = conn.execute(text(sql)).scalar()
        return None if v is None else str(v)
    except Exception as exc:
        log.warning("asof query failed: %s", exc)
        return None


def _asof(eng) -> dict:
    """Data-as-of dates; None on any failure (never raises)."""
    return {
        "prices": _scalar(eng, "SELECT max(report_date) FROM public.spot_daily"),
        "fundamentals": _scalar(
            eng, "SELECT (max(datetime) AT TIME ZONE 'Asia/Shanghai')::date "
                 "FROM marketdata.spot_fundamentals_hourly"),
        "snapshot": _scalar(eng, _SNAPSHOT_ASOF_SQL),
    }


# ── content shaping ──────────────────────────────────────────────────────────

def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _compact_evidence(ev) -> dict:
    out = {}
    for k, v in (ev or {}).items():
        if _is_num(v) and v == v and v not in (float("inf"), float("-inf")):
            out[k] = v
            if len(out) >= MAX_EVIDENCE_KEYS:
                break
    return out


def _entry(row: dict, status: str) -> dict:
    ev = row.get("evidence_json") or {}
    if isinstance(ev, str):
        try:
            ev = json.loads(ev)
        except ValueError:
            ev = {}
    sig = row.get("signature") or ""
    parts = sig.split("|")
    sd = row.get("scan_date")
    if sd is not None and hasattr(sd, "isoformat"):
        sd = sd.isoformat()
    direction = ev.get("direction")
    return {
        "card_id": row.get("id"),
        "kind": row.get("kind"),
        "province": row.get("province"),
        "asset_type": row.get("asset_type"),
        "scan_key": parts[3] if len(parts) >= 4 else None,
        "advice": ev.get("advice"),
        "direction": direction if isinstance(direction, str) else None,
        "thesis": row.get("thesis"),
        "evidence": _compact_evidence(ev),
        "status": status,
        "scan_date": None if sd is None else str(sd)[:10],
    }


def _entries(eng, saved_ids: list, carried_ids: list) -> list[dict]:
    saved = set(saved_ids)
    ids = list(dict.fromkeys(list(saved_ids) + list(carried_ids)))
    return [_entry(r, "new" if r.get("id") in saved else "carried")
            for r in _read_cards(eng, ids)]


# ── stages ───────────────────────────────────────────────────────────────────

class StageFailed(Exception):
    """A stage's own verdict; its message is the stage reason verbatim."""


def _run_stage(stages: dict, name: str, fn) -> None:
    """Record ``{"status","reason","asof"}``; catches everything, never re-raises."""
    try:
        res = fn() or {}
        stages[name] = {"status": "ok", "reason": res.get("reason"),
                        "asof": res.get("asof")}
    except StageFailed as exc:
        log.warning("stage %s failed: %s", name, exc)
        stages[name] = {"status": "failed", "reason": str(exc), "asof": None}
    except Exception as exc:     # MemoryError is an Exception subclass too
        log.warning("stage %s failed: %s", name, exc)
        stages[name] = {"status": "failed",
                        "reason": f"{type(exc).__name__}: {exc}", "asof": None}


def _skipped(reason: str) -> dict:
    return {"status": "skipped", "reason": reason, "asof": None}


def _add_ids(ctx: dict, key: str, res: dict) -> None:
    ctx[key + "_saved"].extend(res.get("card_ids") or [])
    ctx[key + "_carried"].extend(res.get("carried_ids") or [])


def _last_line(s: str | None) -> str:
    lines = [ln.strip() for ln in (s or "").splitlines() if ln.strip()]
    return lines[-1] if lines else ""


def _stage_snapshot(eng, ctx):
    """batch.run_screen in a CHILD process (the existing run_option_batch
    --screen CLI): an OOM SIGKILL or a hang kills only the child, so the
    later stages still run and the brief row is still written."""
    before = _scalar(eng, _SNAPSHOT_ASOF_SQL)
    try:
        proc = subprocess.run(SCREEN_CMD, cwd=str(_REPO_ROOT),
                              timeout=SCREEN_TIMEOUT_S,
                              capture_output=True, text=True)
    except subprocess.TimeoutExpired:
        raise StageFailed(f"timeout after {SCREEN_TIMEOUT_S} s") from None
    snap_asof = _scalar(eng, _SNAPSHOT_ASOF_SQL)
    if proc.returncode != 0:
        oom = " (OOM?)" if proc.returncode in (-9, 137) else ""
        tail = _last_line(proc.stderr)
        raise StageFailed(f"exit {proc.returncode}{oom}"
                           + (f": {tail}" if tail else ""))
    m = _SCREEN_DONE_RE.search(proc.stdout or "")
    if m:
        ok, skipped = int(m.group(1)), int(m.group(2))
        if ok == 0:
            raise StageFailed(f"0 cells written, {skipped} skipped")
        reason = f"cells ok={ok} skipped={skipped}"
    else:
        reason = None
        # No counts in the output: fall back to "did the snapshot advance".
        # batch stamps asof_date = date.today() in the container (UTC), which
        # is a day behind the CST run date at the Sunday 20:00 UTC run — so
        # compare with the pre-run max and the process-local today, not run_date.
        today = date.today().isoformat()
        if snap_asof is None or not (snap_asof >= today
                                     or (before is not None and snap_asof > before)):
            raise StageFailed(f"snapshot asof {snap_asof} did not advance "
                               f"(before {before}, today {today})")
    return {"reason": reason, "asof": snap_asof}


def _zone_entry(p: dict) -> dict:
    sig = p.get("signals") or {}
    ov = p.get("override")
    basis = "owner_note" if ov and "rejected" not in ov else "inferred"

    def num(v):
        return round(float(v), 1) if _is_num(v) and v == v else None
    return {"node_name": p["node_name"], "zone_type": p.get("zone_type"),
            "play": p.get("play"), "grade": p.get("grade"),
            "value_rank_pct": num(sig.get("value_rank_pct")),
            "spread_2h_yuan_mwh": num(sig.get("spread_2h_yuan_mwh")),
            "midday_gap": num(sig.get("midday_gap")),
            "evening_gap": num(sig.get("evening_gap")),
            "night_gap": num(sig.get("night_gap")), "basis": basis}


def _zone_summary(profiles: list[dict], previous: dict, window_days=None, asof=None) -> dict:
    entries = [_zone_entry(p) for p in profiles]
    counts: dict = {}
    for e in entries:
        counts[e["zone_type"]] = counts.get(e["zone_type"], 0) + 1
    top = sorted((e for e in entries if e["grade"] is not None), key=lambda e: (_GRADE_ORDER.get(e["grade"], 3),
                                         -(e["value_rank_pct"] if e["value_rank_pct"] is not None else -1)))
    bottom = sorted((e for e in entries if e["zone_type"] in ("送出受限", "风电富集")),
                    key=lambda e: (e["night_gap"] is None, e["night_gap"] or 0))
    changed = [{**e, "prev_grade": previous[e["node_name"]]} for e in entries
               if e["node_name"] in previous and e["grade"] != previous[e["node_name"]]]
    grades = {g: sum(1 for e in entries if e["grade"] == g) for g in ("A", "B", "C")}
    return {"window_days": int(window_days) if window_days is not None else None,
            "asof": asof.isoformat() if asof is not None else None,
            "counts": counts, "grades": grades, "top": top[:ZONE_TOP_N], "bottom": bottom[:ZONE_TOP_N],
            "changed": changed[:ZONE_CHANGED_MAX]}


def _stage_zones(eng, ctx):
    """Per province: read → finalize → classify → upsert. One province failing is
    a skip; every province failing is a failed stage."""
    if not nz_store.table_exists(eng):
        raise StageFailed("node_zone_profile table missing — apply "
                          "db/ddl/marketdata/node_zone_profile.sql")
    t0 = time.monotonic()
    rules = zone_rules.load_rules(eng)
    provinces = nz_signals.list_provinces(eng, rules["min_days"], rules["window_days"])
    if not provinces:
        raise StageFailed("no province with enough price coverage")
    # stalest first (never-profiled lead, ties by name) so a budget cut rotates the skipped tail
    latest = nz_store.latest_asof_by_province(eng)
    provinces = sorted(provinces, key=lambda p: (latest.get(p) is not None,
                                                 latest.get(p) or date.min, p))
    nodes, asofs, failed = {}, [], 0
    for prov in provinces:
        if time.monotonic() - t0 > ZONES_BUDGET_S:
            failed += 1
            ctx["skips"].append({"province": prov, "scan_key": "zones",
                                 "reason": "budget exceeded"})
            continue
        try:
            parts = nz_signals.read_province(eng, prov, None, rules["window_days"], rules)
            asof = parts.get("end")
            if asof is None:
                raise ValueError("no price data")
            sig = nz_signals.finalize_signals(parts, rules)
            profiles = nz_classify.classify_province(
                sig, rules, prov == MENGXI, zone_rules.load_overrides(eng, prov))
            previous = nz_store.previous_grades(eng, prov, asof)
            nz_store.upsert_profiles(eng, prov, asof, profiles, int(rules["window_days"]))
            nodes[prov] = _zone_summary(profiles, previous, rules["window_days"], asof)
            asofs.append(asof)
        except Exception as exc:
            failed += 1
            log.warning("zones %s failed: %s", prov, exc)
            ctx["skips"].append({"province": prov, "scan_key": "zones",
                                 "reason": f"{type(exc).__name__}: {exc}"})
    if not nodes:
        raise StageFailed(f"all {failed} province(s) failed")
    ctx["nodes"] = nodes
    return {"reason": f"{failed} province(s) failed" if failed else None,
            "asof": max(asofs).isoformat()}


def _stage_signals(eng, ctx):
    cands, skips = scans_signals.scan_signals(eng, ctx["run_date"])
    ctx["signal_candidates"] = cands
    ctx["skips"].extend(skips)
    res = scout.process_candidates(eng, "signals", "signals", cands, {},
                                   client=ctx["client"], scan_date=ctx["run_date"])
    _add_ids(ctx, "signals", res)
    _count(ctx, res)
    return {"reason": _errors_reason(res), "asof": ctx["asof"]["prices"]}


def _stage_trading(eng, ctx):
    ws, we = ctx["week_start"], ctx["week_end"]
    daily = scans_signals.read_spot_daily(eng, ws)
    weekly_rt = scans_signals.weekly_rt_from_daily(daily, ws, we)
    th = dict(scans_signals.DEFAULT_ACTION_THRESHOLDS)
    cards, skips = scans_signals.compute_trading_actions(
        ctx.get("signal_candidates") or [], weekly_rt,
        scans_signals.read_retail_contract_price(eng, we),
        scans_signals.read_bess_fleet(eng), th)
    ctx["skips"].extend(skips)
    res = scout.process_candidates(eng, "trading", "trading_actions", cards,
                                   {"thresholds": th}, client=ctx["client"],
                                   scan_date=ctx["run_date"])
    _add_ids(ctx, "trading", res)
    _count(ctx, res)
    sw = scout.run_sweep(eng, "trading", client=ctx["client"],
                         scan_date=ctx["run_date"])
    _add_ids(ctx, "trading", sw)
    _count(ctx, sw)
    return {"reason": _errors_reason(res, sw), "asof": ctx["asof"]["prices"]}


def _stage_investment(eng, ctx):
    sw = scout.run_sweep(eng, "investment", client=ctx["client"],
                         scan_date=ctx["run_date"])
    _count(ctx, sw)
    assumptions = load_from_db(eng)
    latest, previous = scans_investment.read_cells_two_asof(eng)
    rank = scans_investment.compute_irr_rank(latest, previous, assumptions)
    ranked = rank.get("ranked") or []
    ctx["investment"] = {
        "top": [r for r in ranked
                if r.get("irr") is not None and r.get("hurdle") is not None
                and r["irr"] >= r["hurdle"]][:TOP_N],
        "movers": [r for r in ranked if r.get("irr_change_pp") is not None
                   and abs(r["irr_change_pp"]) >= MOVER_PP],
        "dropped": rank.get("dropped") or [],
        "hours_unverified": rank.get("hours_unverified") or [],
        "method_changed": rank.get("method_changed") or [],
    }
    # The IRR table is computed independently of the sweep, so sweep errors are a
    # warning here (⚠️ line), never a failed stage that would hide the table.
    n = len(sw.get("errors") or [])
    return {"reason": f"{n} scan/candidate error(s)" if n else None,
            "asof": ctx["asof"]["snapshot"]}


def _count(ctx, res: dict) -> None:
    ctx["saved"] += int(res.get("saved") or 0)
    ctx["carried"] += int(res.get("carried") or 0)


def _errors_reason(*results) -> str | None:
    """Reason for a stage with errors; raises StageFailed when nothing was
    saved or carried — an all-errors stage must not read as ``ok``."""
    n = sum(len(r.get("errors") or []) for r in results)
    if not n:
        return None
    reason = f"{n} scan/candidate error(s)"
    if sum(int(r.get("saved") or 0) + int(r.get("carried") or 0) for r in results) == 0:
        raise StageFailed(reason)
    return reason


# ── entry points ─────────────────────────────────────────────────────────────

def run(eng, run_date: date | None = None, client=None,
        stages=DEFAULT_STAGES) -> dict:
    """Run the requested stages and upsert the brief row; returns the row as
    written (``stages["brief"]`` is ``failed`` when the write raised)."""
    run_date = run_date or datetime.now(ZoneInfo("Asia/Shanghai")).date()
    ws, we, iso = scans_signals.brief_week(run_date)
    if client is None and is_llm_available():
        try:
            client = make_client()
        except Exception as exc:
            log.warning("LLM client build failed: %s", exc)
            client = None
    ctx = {"run_date": run_date, "week_start": ws, "week_end": we,
           "client": client, "skips": [], "saved": 0, "carried": 0,
           "signals_saved": [], "signals_carried": [], "nodes": {},
           "trading_saved": [], "trading_carried": [],
           "investment": {"top": [], "movers": [], "dropped": [], "hours_unverified": [],
                          "method_changed": []},
           "asof": {"prices": None, "fundamentals": None, "snapshot": None}}
    st: dict = {"extract": _skipped("Stage 2")}

    fns = {"snapshot": _stage_snapshot, "zones": _stage_zones, "signals": _stage_signals,
           "trading": _stage_trading, "investment": _stage_investment}
    for name in ("snapshot", "signals", "trading", "investment", "zones"):
        if name == "signals":
            # price/fundamental asof once the snapshot stage has (maybe) written
            ctx["asof"] = _asof(eng)
        if name in stages:
            _run_stage(st, name, lambda f=fns[name]: f(eng, ctx))
        else:
            st[name] = _skipped("not requested")
    st["score"] = _skipped("Stage 4")

    try:
        assumptions = load_from_db(eng)
    except Exception:            # load_from_db never raises; belt and braces
        assumptions = {}
    content = {
        "week": {"iso": iso, "start": ws.isoformat(), "end": we.isoformat()},
        "signals": [], "trading": [],
        "investment": ctx["investment"],
        "nodes": ctx["nodes"],
        "assumptions": {"defaults": assumptions.get("defaults"),
                        "overrides": assumptions.get("overrides"),
                        "source": assumptions.get("source"),
                        "note_asof": assumptions.get("note_asof"),
                        "notes": assumptions.get("notes") or []},
        "asof": ctx["asof"],
        "skips": ctx["skips"][:MAX_SKIPS],
        "cards": {"saved": ctx["saved"], "carried": ctx["carried"]},
    }
    for section in ("signals", "trading"):
        try:
            content[section] = _entries(eng, ctx[section + "_saved"],
                                        ctx[section + "_carried"])
        except Exception as exc:
            log.warning("reading %s cards failed: %s", section, exc)
            if st.get(section, {}).get("status") == "ok":
                st[section] = {"status": "failed",
                               "reason": f"card read: {type(exc).__name__}: {exc}",
                               "asof": None}

    generated = datetime.now(timezone.utc)
    st["brief"] = {"status": "ok", "reason": None, "asof": generated.date().isoformat()}
    row = {"iso_week": iso, "generated_at": generated, "week_start": ws,
           "week_end": we, "stages": st, "content": content}
    try:
        _write_brief(eng, row)
    except Exception as exc:
        log.warning("brief write failed: %s", exc)
        st["brief"] = {"status": "failed",
                       "reason": f"{type(exc).__name__}: {exc}", "asof": None}
    return row


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Weekly market & opportunity brief")
    ap.add_argument("--date", default=None, help="run date YYYY-MM-DD (default today)")
    args = ap.parse_args(argv)
    run_date = date.fromisoformat(args.date) if args.date else None
    logging.basicConfig(level=logging.INFO)
    try:
        eng = _engine()
        row = run(eng, run_date)
    except Exception as exc:
        print(f"FATAL: {type(exc).__name__}: {exc}", flush=True)
        return 1
    for name in STAGE_ORDER:
        s = row["stages"].get(name, {})
        print(f"[{name}] {s.get('status')} reason={s.get('reason')} asof={s.get('asof')}",
              flush=True)
    print(f"[brief] {row['iso_week']} cards={row['content']['cards']}", flush=True)
    return 0 if row["stages"]["brief"]["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
