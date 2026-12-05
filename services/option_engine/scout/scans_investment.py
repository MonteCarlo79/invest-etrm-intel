# services/option_engine/scout/scans_investment.py
"""Deterministic investment scans (generative scout, Task 3).

Two SELECT-only scans producing opportunity-card candidates. No LLM in this
module — candidates come only from threshold statistics with the driving
numbers attached as ``evidence`` (spec §5.9: deterministic generate, LLM
explain; thesis drafting is Task 4).

1. ``scan_permit_hunt`` — the spec's headline hunt list: snapshot cells
   (latest per province × asset_type × duration_h, read via
   ``apps.deal_structurer.screen_tab.read_latest_cells`` — import-safe,
   proven) where the STATIC revenue stack does not carry the build but the
   optionality case closes the gap:

   - static test (ruling R1): ``annuitize(intrinsic + policy_net) < capex``
     — intrinsic-plus-policy alone doesn't clear capex;
   - full case: ``annuitize(v) >= capex × 1.05`` (5% margin of safety,
     brief-pinned), ``v = capture_adj if not None else total`` (ruling 3:
     wind/solar cells carry capture_adj = None → total is used and the
     evidence carries a screen-grade note).

   Capex basis per asset class (brief's parameters): renewable cells
   (duration_h = 0) use ``capex_yuan_kw_renewable`` flat per kW; BESS cells
   use ``capex_yuan_kwh_bess × duration_h`` per kW — SCREEN PARITY
   (controller ruling, 2026-10-26 fix round 1): the same 1 kW = duration_h
   kWh conversion as screen_tab's plan-2 margin formula
   ``annuitize(v)/duration_h − capex_yuan_kwh_bess`` (2h @ 600 ¥/kWh →
   1200 ¥/kW capex annuity threshold). An earlier ×2 doubling was a
   plan-side arithmetic defect and was removed.

2. ``scan_underperformance`` — owned-asset sell-or-fix signals from
   ``marketdata.strategy_experiments`` (ruling 2: latest window_end per
   scope only — stale windows don't re-fire; champion-flip/retirement
   detection uses the status transitions visible in the latest window's
   rows):

   (a) scope='bess_capture': a province whose champion row's
       ``mean_capture_rate < 0.55`` (weak monetization environment), or a
       fresh retirement (status 'retired-candidate' in the latest window);
   (b) scope='nodal_agent' (our IM fleet — the province column carries the
       plant name): rows with ``delta_vs_champion < threshold_pp`` (our
       plant materially below the champion strategy).

Structure mirrors scans_trading.py: thin SQL readers + pure compute cores;
the tests pin the cores, the readers are thin enough to audit by eye.

Candidate contract (``store.build_signature`` / ``store.save_card``
compatible)::

    {"kind": "permit"|"mna", "province": <label — plant name for
      nodal_agent>, "asset_type": <row's asset_type; "bess" for
      underperformance>, "scan_key": "permit_hunt"|"underperformance",
     "evidence": {...numbers...}, "signature": store.build_signature(card)}

Seam ruling (Task 5 validator): a permit candidate derived from a
capture-adjusted snapshot cell carries ``candidate["_capture_used"]`` — the
snapshot's capture rate, read from the row's ``mc_params["capture_rate"]``
(the key ``services/option_engine/batch.py`` writes; None for wind/solar and
for BESS without capture data — then the key is omitted and the validator
correctly returns no_evidence). mc_params may arrive as a dict or a JSON
string; both are handled. Underperformance candidates never carry it.
"""
from __future__ import annotations

import json
import logging
import math

from sqlalchemy import text

from apps.deal_structurer.screen_tab import implied_irr, read_latest_cells
from libs.option_value.value_stack import annuitize
from shared.investment_assumptions import for_cell, load_from_db, revenue_mix
from services.option_engine.scout import store

log = logging.getLogger(__name__)

# Brief-pinned thresholds.
_MARGIN_OF_SAFETY = 1.05          # full case must clear capex × 1.05
_WEAK_CHAMPION_CAPTURE = 0.55     # champion capture below this = weak monetization
_STRAT_EXP_LOOKBACK_DAYS = 45     # reader window; the core filters to the per-scope latest

# Dedup priority when several rows of one entity fire in one window (the
# signature is per-entity, so they collapse to one card): a fresh retirement
# outranks a weak champion, which outranks a below-champion plant.
_SIGNAL_PRIO = {"fresh_retirement": 0, "weak_monetization": 1, "below_champion": 2}


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _f(v) -> float | None:
    """float(v), with None and non-finite (NaN/Inf) mapped to None — the
    scans never propagate NaN into thresholds or evidence (screen_tab._f
    pattern)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _card(kind: str, province: str, asset_type: str, scan_key: str,
          evidence: dict) -> dict:
    card = {"kind": kind, "province": province, "asset_type": asset_type,
            "scan_key": scan_key, "evidence": evidence}
    card["signature"] = store.build_signature(card)
    return card


def _capture_from_mc(mc_params) -> float | None:
    """The snapshot's capture rate from mc_params["capture_rate"] (the
    batch's key), tolerating a JSON-string or missing/unparseable mc_params
    (→ None — never fabricated)."""
    mc = mc_params
    if isinstance(mc, str):
        try:
            mc = json.loads(mc)
        except Exception:
            return None
    if not isinstance(mc, dict):
        return None
    return _f(mc.get("capture_rate"))


# ---------------------------------------------------------------------------
# 1. Permit hunt
# ---------------------------------------------------------------------------

def compute_permit_hunt(rows: list[dict], capex_yuan_kwh_bess: float = 600.0,
                        capex_yuan_kw_renewable: float = 5500.0,
                        hurdle: float = 0.08, life_years: int = 15,
                        margin_of_safety: float = _MARGIN_OF_SAFETY) -> list[dict]:
    """Pure core: latest-per-cell snapshot rows → permit candidates.

    A cell fires iff the static stack (intrinsic + policy_net, ruling R1)
    annuitizes BELOW capex and the optionality case (capture_adj, else
    total) annuitizes to at least capex × margin_of_safety. Cells missing
    the inputs needed to classify (intrinsic/policy/value, or a BESS
    duration) are skipped with a log line — never classified on partial
    data. Candidate order follows input row order (deterministic).
    """
    out: list[dict] = []
    for row in rows or []:
        cand = _permit_candidate(row, float(capex_yuan_kwh_bess),
                                 float(capex_yuan_kw_renewable),
                                 float(hurdle), int(life_years),
                                 float(margin_of_safety))
        if cand is not None:
            out.append(cand)
    return out


def _permit_candidate(row: dict, capex_kwh_bess: float, capex_kw_ren: float,
                      hurdle: float, life_years: int,
                      margin_of_safety: float) -> dict | None:
    province = row.get("province")
    asset_type = row.get("asset_type")
    duration_h = _f(row.get("duration_h")) or 0.0
    if asset_type == "bess":
        if duration_h <= 0:
            log.info("permit_hunt %s skipped: BESS cell with duration_h <= 0",
                     province)
            return None
        capex_kw = capex_kwh_bess * duration_h  # screen parity (module docstring)
    else:
        capex_kw = capex_kw_ren

    intr = _f(row.get("intrinsic_yuan_kw"))
    pol = _f(row.get("policy_net_yuan_kw"))
    capture_adj = _f(row.get("capture_adj_yuan_kw"))
    total = _f(row.get("total_yuan_kw"))
    if intr is None or pol is None:
        log.info("permit_hunt %s skipped: intrinsic/policy missing", province)
        return None
    v = capture_adj if capture_adj is not None else total
    if v is None or v <= 0:
        log.info("permit_hunt %s skipped: no positive value case", province)
        return None

    static = intr + pol
    if annuitize(static, hurdle, life_years) >= capex_kw:
        return None  # static clears capex — no optionality gap, not a permit play
    if annuitize(v, hurdle, life_years) < capex_kw * margin_of_safety:
        return None  # optionality does not close the gap with the safety margin

    irr_static = implied_irr(static, capex_kw, life_years)
    irr_full = implied_irr(v, capex_kw, life_years)
    uplift = (
        irr_full - irr_static
        if (irr_full is not None and irr_static is not None)
        else None
    )
    extr = _f(row.get("extrinsic_yuan_kw"))
    evidence = {
        "intrinsic": intr,
        "extrinsic": extr,
        "extrinsic_share": (extr / v) if (extr is not None and v) else None,
        "policy_net": pol,
        "capture_adj": capture_adj,
        "irr_static": irr_static,
        "irr_full": irr_full,
        "irr_uplift": uplift,
        "asof": (None if row.get("asof_date") is None
                 else str(row.get("asof_date"))),
    }
    if capture_adj is None:
        # Ruling 3: wind/solar (and uncalibrated BESS) — total stands in for
        # the capture-adjusted case; the card is screen-grade, not bid-grade.
        evidence["note"] = "screen-grade: capture_adj unavailable — total used"
    card = _card("permit", province, asset_type, "permit_hunt", evidence)
    capture_used = _capture_from_mc(row.get("mc_params"))
    if capture_used is not None:
        card["_capture_used"] = capture_used  # seam ruling: Task 5 validator input
    return card


def scan_permit_hunt(eng, capex_yuan_kwh_bess: float = 600.0,
                     capex_yuan_kw_renewable: float = 5500.0,
                     hurdle: float = 0.08, life_years: int = 15) -> list[dict]:
    """Permit-hunt scan over the latest option-value snapshot (SELECT-only).

    Reads the latest row per (province, asset_type, duration_h) cell via
    screen_tab.read_latest_cells and hands the rows to the pure core.
    Raises when the snapshot table is absent — same contract as
    read_latest_cells (the orchestrator's degradation ladder catches it).
    """
    rows = read_latest_cells(eng)
    return compute_permit_hunt(rows, capex_yuan_kwh_bess=capex_yuan_kwh_bess,
                               capex_yuan_kw_renewable=capex_yuan_kw_renewable,
                               hurdle=hurdle, life_years=life_years)


# ---------------------------------------------------------------------------
# 1b. IRR rank on the owner's assumptions (every snapshot cell)
# ---------------------------------------------------------------------------

_ADVICE_MARGIN_PP = 3.0  # margin over hurdle at/above which advice is 跟进


def _cell_key(row: dict) -> tuple:
    return (row.get("province"), row.get("asset_type"),
            _f(row.get("duration_h")) or 0.0)


_TWO_ASOF_PREV_SQL = """
    SELECT DISTINCT ON (s.province, s.asset_type, s.duration_h) s.*
    FROM marketdata.option_value_snapshot s
    JOIN (SELECT province, asset_type, duration_h, max(asof_date) AS max_asof
          FROM marketdata.option_value_snapshot
          GROUP BY province, asset_type, duration_h) c
      ON s.province = c.province AND s.asset_type = c.asset_type
         AND s.duration_h = c.duration_h
    WHERE s.asof_date <= c.max_asof - CAST(:gap AS integer)
    ORDER BY s.province, s.asset_type, s.duration_h, s.asof_date DESC
"""


def read_cells_two_asof(eng, min_gap_days: int = 5) -> tuple[list[dict], list[dict]]:
    """(latest row per cell, per cell the latest row with asof_date <=
    that cell's own latest asof - min_gap_days). ``previous`` is [] when nothing is that old."""
    latest = read_latest_cells(eng)
    with eng.connect() as conn:
        prev = [dict(r) for r in conn.execute(
            text(_TWO_ASOF_PREV_SQL), {"gap": int(min_gap_days)}).mappings().fetchall()]
    return latest, prev


# Plausible full-load hours (annual MWh per MW), inclusive. A cell outside
# its band is held back as hours_unverified (e.g. installed capacity stored
# in the wrong unit → CF far too low) instead of being ranked on a bad volume.
HOURS_BANDS = {"wind": (1000.0, 3800.0), "solar": (700.0, 2200.0)}


def _cell_value(row: dict) -> tuple[float | None, str]:
    cap = _f(row.get("capture_adj_yuan_kw"))
    if cap is not None:
        return cap, "capture_adj"
    return _f(row.get("total_yuan_kw")), "total"


def _renewable_value(row: dict, assumptions: dict) -> dict:
    """Wind/solar annual value (¥/kW/yr, before opex) on the owner's revenue mix.

    hours = mc_mean_volume_mwh_per_kw × 1000. Merchant (spot) value =
    capture_adj − policy_net when capture_adj is set (value_stack builds
    capture_adj = rate × (intrinsic + extrinsic) + policy_net, so policy_net
    is taken out to avoid counting it twice), else intrinsic + extrinsic.
    spot capture ¥/MWh = merchant ÷ volume; annual = volume × (mech% × mech
    price + mlt% × mlt price + spot% × spot capture) + policy_net. All shares 0
    → annual == total (or capture_adj): today's value.
    Returns {"status", "hours", "annual", "mix", "basis"}; status "ok" |
    "missing" | "hours_unverified"."""
    at = row.get("asset_type")
    vol = _f(row.get("mc_mean_volume_mwh_per_kw"))
    out = {"status": "missing", "hours": None, "annual": None, "mix": None, "basis": None}
    if vol is None or vol <= 0:
        return out
    out["hours"] = hours = vol * 1000.0
    lo, hi = HOURS_BANDS[at]
    if _cf_source(row) == "parametric":
        # generic profile (no usable output/installed data): an assumption, not a measurement
        out.update(status="hours_unverified", reason="parametric")
        return out
    if not lo <= hours <= hi:
        out.update(status="hours_unverified", reason="band")
        return out
    pol = _f(row.get("policy_net_yuan_kw"))
    pol = 0.0 if pol is None else pol
    cap = _f(row.get("capture_adj_yuan_kw"))
    intr, extr = _f(row.get("intrinsic_yuan_kw")), _f(row.get("extrinsic_yuan_kw"))
    if cap is not None:
        merchant, basis = cap - pol, "capture_adj"
    elif intr is not None and extr is not None:
        merchant, basis = intr + extr, "total"
    else:
        return out
    mix = revenue_mix(assumptions, row.get("province"), at)
    mix.pop("notes", None)
    spot_capture = merchant / vol
    mix["spot_capture_yuan_mwh"] = spot_capture
    ms, ls = mix["mechanism_pct"] / 100.0, mix["mlt_pct"] / 100.0
    if ms or ls:
        basis = "revenue_mix"
    adjusted = vol * (ms * mix["mechanism_price"] + ls * mix["mlt_price"]
                      + (1.0 - ms - ls) * spot_capture)
    out.update(status="ok", annual=adjusted + pol, mix=mix, basis=basis)
    return out


def cell_irr_status(row: dict, assumptions: dict) -> tuple[float | None, str]:
    """(IRR, status) of one snapshot cell on the owner's assumptions
    (per-province overrides honoured). capex per kW: BESS
    capex_yuan_kwh_bess x duration_h, solar/wind the per-kW key. Annual value
    minus opex_pct_of_capex x capex; BESS value = capture_adj, else total;
    wind/solar value = the owner's 机制/中长期/spot mix (``_renewable_value``).
    status: ok | no_payback (annual after opex <= 0 or annual x life < capex)
    | above_cap (implied_irr None despite payback: IRR beyond its 100% cap)
    | hours_unverified (wind/solar full-load hours outside HOURS_BANDS)
    | missing (no value/capex/volume, or unknown asset type)."""
    prov = row.get("province")
    at = row.get("asset_type")
    if at == "bess":
        dur = _f(row.get("duration_h")) or 0.0
        if dur <= 0:
            return None, "missing"
        capex = for_cell(assumptions, prov, "capex_yuan_kwh_bess") * dur
        v, _basis = _cell_value(row)
    elif at in ("solar", "wind"):
        capex = for_cell(assumptions, prov, f"capex_yuan_kw_{at}")
        ren = _renewable_value(row, assumptions)
        if ren["status"] != "ok":
            return None, ren["status"]
        v = ren["annual"]
    else:
        return None, "missing"
    if v is None or not capex or capex <= 0:
        return None, "missing"
    annual = v - for_cell(assumptions, prov, "opex_pct_of_capex") / 100.0 * capex
    life = int(for_cell(assumptions, prov, "asset_life_years"))
    if annual <= 0 or annual * life < capex:
        return None, "no_payback"
    irr = implied_irr(annual, capex, life)
    return (irr, "ok") if irr is not None else (None, "above_cap")


def cell_irr(row: dict, assumptions: dict) -> float | None:
    return cell_irr_status(row, assumptions)[0]


def _cf_source(row: dict) -> str | None:
    """mc_params["cf_source"] of a snapshot row (dict or JSON string); None if absent."""
    mc = row.get("mc_params")
    if isinstance(mc, str):
        try:
            mc = json.loads(mc)
        except Exception:
            mc = None
    return mc.get("cf_source") if isinstance(mc, dict) else None


def _method_changed(row: dict) -> bool:
    """Wind/solar snapshot without mc_params["cf_source"]: valued before the
    CF calibration (peak-normalised CF), so not comparable with this week."""
    if row.get("asset_type") not in HOURS_BANDS:
        return False
    return not _cf_source(row)


def _rank_sort(rows: list[dict]) -> list[dict]:
    # IRR desc, None last; stable on input order.
    return sorted(rows, key=lambda r: (r["irr"] is None, -(r["irr"] or 0.0)))


def compute_irr_rank(latest: list[dict], previous: list[dict],
                     assumptions: dict) -> dict:
    """Pure core. ``ranked`` = all latest cells by IRR desc; ``candidates`` =
    cells with irr >= their hurdle (permit / irr_rank); ``dropped`` = cells
    with irr_prev >= hurdle and now below it (status ok with irr < hurdle, or
    no_payback); ``unknown`` = cells with a previous IRR whose current data is
    missing (not dropped); above_cap is never dropped. ``hours_unverified`` =
    wind/solar cells whose full-load hours fall outside HOURS_BANDS — listed
    only, never ranked, dropped or unknown. ``method_changed`` = wind/solar
    cells whose previous snapshot lacks mc_params["cf_source"] (pre-calibration
    method): treated as having no previous, listed (province, asset_type) and
    excluded from movers/dropped/unknown."""
    prev_rows, changed_keys = [], set()
    for r in previous or []:
        if _method_changed(r):
            changed_keys.add(_cell_key(r))
            continue
        prev_rows.append({"key": _cell_key(r), "irr": cell_irr(r, assumptions)})
    prev_sorted = _rank_sort(prev_rows)
    prev_info = {r["key"]: (r["irr"], i + 1) for i, r in enumerate(prev_sorted)}

    rows, hours_unverified, method_changed = [], [], []
    for r in latest or []:
        _v, basis = _cell_value(r)
        irr, status = cell_irr_status(r, assumptions)
        at = r.get("asset_type")
        ren = _renewable_value(r, assumptions) if at in HOURS_BANDS else None
        if status == "hours_unverified":
            hours_unverified.append({"province": r.get("province"), "asset_type": at,
                                     "full_load_hours": ren["hours"],
                                     "band": list(HOURS_BANDS[at]),
                                     "reason": ren.get("reason")})
            continue
        if _cell_key(r) in changed_keys:
            method_changed.append({"province": r.get("province"), "asset_type": at})
        row = {
            "irr": irr, "irr_status": status,
            "key": _cell_key(r), "province": r.get("province"),
            "asset_type": at, "duration_h": _f(r.get("duration_h")) or 0.0,
            "value_basis": basis,
            "asof": None if r.get("asof_date") is None else str(r.get("asof_date")),
        }
        if ren is not None:
            row["full_load_hours"] = ren["hours"]
            row["revenue_mix"] = ren["mix"]
            if ren["basis"] is not None:
                row["value_basis"] = ren["basis"]
        rows.append(row)
    ranked = _rank_sort(rows)
    candidates, dropped, unknown = [], [], []
    for i, r in enumerate(ranked):
        r["rank"] = i + 1
        irr_prev, rank_prev = prev_info.get(r["key"], (None, None))
        r["irr_prev"], r["rank_prev"] = irr_prev, rank_prev
        r["irr_change_pp"] = ((r["irr"] - irr_prev) * 100.0
                              if r["irr"] is not None and irr_prev is not None else None)
        hurdle = for_cell(assumptions, r["province"], "hurdle_rate_pct") / 100.0
        r["hurdle"] = hurdle
        del r["key"]
        if irr_prev is not None and irr_prev >= hurdle:
            if r["irr_status"] == "no_payback" or (
                    r["irr_status"] == "ok" and r["irr"] < hurdle):
                dropped.append(dict(r))
            elif r["irr_status"] == "missing":
                unknown.append(dict(r))
        if r["irr"] is not None and r["irr"] >= hurdle:
            margin_pp = (r["irr"] - hurdle) * 100.0
            # Week-on-week / rank fields sit in a nested dict: needs_draft
            # compares top-level numbers only, so a rank shuffle alone (other
            # cells moving) never forces a re-draft.
            evidence = {
                "irr": r["irr"], "hurdle": hurdle, "margin_pp": margin_pp,
                "context": {
                    "irr_prev": irr_prev, "irr_change_pp": r["irr_change_pp"],
                    "rank": r["rank"], "rank_prev": rank_prev,
                    "rank_change": ((rank_prev - r["rank"])
                                    if rank_prev is not None else None),
                },
                "advice": "跟进" if margin_pp >= _ADVICE_MARGIN_PP else "观察",
                "value_basis": r["value_basis"],
                "irr_status": r["irr_status"],
                "assumption_source": (assumptions or {}).get("source"),
                "asof": r["asof"],
            }
            if "full_load_hours" in r:
                evidence["full_load_hours"] = r["full_load_hours"]
                evidence["revenue_mix"] = r["revenue_mix"]
            candidates.append(_card("permit", r["province"], r["asset_type"],
                                    "irr_rank", evidence))
    return {"ranked": ranked, "candidates": candidates, "dropped": dropped,
            "unknown": unknown, "hours_unverified": hours_unverified,
            "method_changed": method_changed}


def scan_irr_rank(eng) -> list[dict]:
    """Scout-plan scan: candidates only. Loads the owner assumptions itself
    (never raises on a missing note — code defaults)."""
    assumptions = load_from_db(eng)
    latest, previous = read_cells_two_asof(eng)
    return compute_irr_rank(latest, previous, assumptions)["candidates"]


# ---------------------------------------------------------------------------
# 2. Underperformance (owned-asset sell-or-fix)
# ---------------------------------------------------------------------------

def compute_underperformance(rows: list[dict],
                             threshold_pp: float = -0.15) -> list[dict]:
    """Pure core: strategy_experiments rows → mna candidates.

    Ruling 2: only each scope's latest ``window_end`` is evaluated — stale
    windows don't re-fire. Signals:

    - scope='bess_capture', latest window: a champion row with
      mean_capture_rate < 0.55 (weak monetization environment), or any
      'retired-candidate' row (fresh retirement — the transition signal is
      the status visible in the latest window's rows);
    - scope='nodal_agent', latest window: delta_vs_champion < threshold_pp
      (fraction units, brief-pinned -0.15).

    ``champion_capture`` = capture − delta when the row carries a delta,
    else the same-(scope, province) champion row's capture when visible.
    ``delta_pp`` is stored in percentage points (delta × 100) — display
    unit; ``threshold_pp`` stays a fraction per the brief's signature.

    One card per entity: rows colliding on signature dedup to the
    highest-priority signal (fresh_retirement > weak_monetization >
    below_champion).
    """
    latest: dict[str, object] = {}
    for r in rows or []:
        scope = r.get("scope")
        we = r.get("window_end")
        if scope is None or we is None:
            continue
        if scope not in latest or we > latest[scope]:
            latest[scope] = we

    champions: dict[tuple, float] = {}
    for r in rows or []:
        if (r.get("status") == "champion"
                and latest.get(r.get("scope")) == r.get("window_end")):
            cap = _f(r.get("mean_capture_rate"))
            if cap is not None:
                champions[(r.get("scope"), r.get("province"))] = cap

    out: list[dict] = []
    for r in rows or []:
        scope = r.get("scope")
        if scope is None or r.get("window_end") != latest.get(scope):
            continue  # stale window (ruling 2) or row without scope/window
        province = r.get("province")
        capture = _f(r.get("mean_capture_rate"))
        delta = _f(r.get("delta_vs_champion"))
        champion_capture = (
            capture - delta if (capture is not None and delta is not None)
            else champions.get((scope, province))
        )
        signal = None
        if scope == "bess_capture":
            if r.get("status") == "retired-candidate":
                signal = "fresh_retirement"
            elif (r.get("status") == "champion" and capture is not None
                  and capture < _WEAK_CHAMPION_CAPTURE):
                signal = "weak_monetization"
        elif scope == "nodal_agent":
            if delta is not None and delta < threshold_pp:
                signal = "below_champion"
        if signal is None:
            continue
        evidence = {
            "scope": scope,
            "model": r.get("model"),
            "province_or_plant": province,
            "capture": capture,
            "champion_capture": champion_capture,
            "delta_pp": (delta * 100.0) if delta is not None else None,
            "window_end": str(r.get("window_end")),
            "signal": signal,
        }
        out.append(_card("mna", province, "bess", "underperformance", evidence))

    best: dict[str, dict] = {}
    for cand in out:
        sig = cand["signature"]
        cur = best.get(sig)
        if (cur is None or _SIGNAL_PRIO[cand["evidence"]["signal"]]
                < _SIGNAL_PRIO[cur["evidence"]["signal"]]):
            best[sig] = cand
    return list(best.values())


def scan_underperformance(eng, threshold_pp: float = -0.15) -> list[dict]:
    """Underperformance scan over marketdata.strategy_experiments (SELECT-only).

    Reads the trailing 45 days of bess_capture / nodal_agent rows (several
    evaluation windows; the pure core keeps each scope's latest), and hands
    them to ``compute_underperformance``.
    """
    sql = text("""
        SELECT scope, model, province, duration_h, mean_capture_rate,
               delta_vs_champion, status, window_end
        FROM marketdata.strategy_experiments
        WHERE scope IN ('bess_capture', 'nodal_agent')
          AND window_end >= CURRENT_DATE - CAST(:days AS integer)
        ORDER BY scope, province, window_end, model
    """)
    # ORDER BY: byte-deterministic representative rows when several rows of
    # one entity collide on signature in the same window (final review).
    with eng.connect() as conn:
        rows = [dict(r) for r in conn.execute(
            sql, {"days": _STRAT_EXP_LOOKBACK_DAYS}).mappings().fetchall()]
    return compute_underperformance(rows, threshold_pp=threshold_pp)
