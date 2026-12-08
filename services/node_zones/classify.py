# services/node_zones/classify.py
"""Rule-based node zone type, revenue play and grade (spec 2026-12-06 §Zone type / §Revenue play).

Rule order, first match wins: 数据不足 → 送出受限 → 风电富集 → 光伏富集 → 负荷中心 → 分区受限 → 平衡.
Thresholds come from ``shared.zone_rules`` (owner-editable). Every profile labels each field
``measured`` (numeric signal), ``inferred`` (zone type / play / grade) or ``owner_note`` (override);
``basis["missing"]`` lists signals that could not be computed (e.g. no provincial solar data).
"""
from __future__ import annotations

import pandas as pd

from services.node_zones.signals import SIGNALS, add_ranks

PLAYS = {
    "负荷中心": "现货套利 + 顶峰",
    "光伏富集": "午间低价充电、晚峰放电",
    "风电富集": "风电富集：夜间低价可充，但大风时段放电易受调度限制 → 不宜纯套利；调频/容量补偿候选（压成本、提 K）",
    "平衡": "现货套利",
    "分区受限": "套利，注意调度/限电风险",
    "送出受限": "回避套利",
    "数据不足": "数据不足，暂不评级",
}
UNKNOWNS = ["接入容量", "备案排队"]
_OVERRIDE_FIELDS = {"type": "zone_type", "play": "play", "grade": "grade"}


def _v(row: dict, key: str) -> float | None:
    x = row.get(key)
    return None if x is None or x != x else float(x)


def _le(x, t) -> bool:
    return x is not None and x <= float(t)


def _ge(x, t) -> bool:
    return x is not None and x >= float(t)


def _gt(x, t) -> bool:
    return x is not None and x > float(t)


def _zone(row: dict, r: dict, is_mengxi: bool) -> tuple[str, bool]:
    """(zone_type, partition) — partition = the 分区受限 condition holds."""
    if (_v(row, "days_covered") or 0) < float(r["min_days"]):
        return "数据不足", False
    night, evening, midday = _v(row, "night_gap"), _v(row, "evening_gap"), _v(row, "midday_gap")
    partition = _ge(_v(row, "two_sided_freq"), r["two_sided_freq"])
    export = (_le(night, r["export_night_gap"]) and _le(evening, r["export_evening_gap"])
              and _le(midday, r["export_midday_gap"]))
    if is_mengxi:
        export = export and _ge(_v(row, "congestion_neg_share"), r["congestion_neg_share"])
    if export:
        return "送出受限", partition
    if (_le(evening, r["wind_evening_gap"]) and _le(night, r["wind_night_gap"])
            and _gt(midday, r["solar_midday_gap"])):
        return "风电富集", partition
    beta = _v(row, "solar_beta")
    if (_le(midday, r["solar_midday_gap"]) and beta is not None and beta < 0
            and _gt(night, r["export_night_gap"]) and _gt(evening, r["export_evening_gap"])):
        return "光伏富集", partition
    load = _ge(evening, r["load_evening_gap"]) and _ge(_v(row, "price_gap"), r["load_price_gap"])
    if is_mengxi:
        load = load and _gt(_v(row, "congestion_mean"), 0)
    if load:
        return "负荷中心", partition
    return ("分区受限" if partition else "平衡"), partition


def _grade(zone: str, row: dict, r: dict, flagged: bool) -> str | None:
    rank = _v(row, "value_rank_pct")
    top = _ge(rank, r["grade_a_rank"])
    prem = _v(row, "spread_2h_premium")        # absent when ranks were not computed → floor not applied
    a_ok = top and (prem is None or prem >= float(r["grade_a_min_premium"]))
    if zone == "数据不足":
        return None
    if zone in ("送出受限", "风电富集"):
        return "C"
    if zone == "负荷中心":
        return "A" if a_ok else "B"
    if zone == "光伏富集":
        if flagged:
            return "C"
        spread, prov = _v(row, "node_spread"), _v(row, "province_spread")
        return "A" if a_ok and spread is not None and prov is not None and spread > prov else "B"
    if zone == "分区受限":
        return "B" if top else "C"
    return "A" if a_ok else ("B" if _ge(rank, r["grade_b_rank"]) else "C")


def _flags(zone: str, partition: bool) -> list[str]:
    if zone == "风电富集":
        return ["调频候选"]
    return ["分区受限"] if zone == "光伏富集" and partition else []


def classify(row: dict, rules: dict, is_mengxi: bool) -> dict:
    zone, partition = _zone(row, rules, is_mengxi)
    flags = _flags(zone, partition)
    basis = {"zone_type": "inferred", "play": "inferred", "grade": "inferred"}
    missing = []
    for k in SIGNALS:
        if k in row and _v(row, k) is not None:
            basis[k] = "measured"
        else:
            missing.append(k)
    basis["missing"] = missing
    return {"zone_type": zone, "play": PLAYS[zone], "grade": _grade(zone, row, rules, bool(flags)),
            "flags": flags, "basis": basis}


def _match(node: str, overrides: list[dict]) -> dict | None:
    hits = [o for o in overrides or [] if o.get("match") and o["match"] in node]
    if not hits:
        return None
    merged: dict = {}
    for o in hits:                     # later lines win on shared keys
        merged.update(o)
    return merged


def classify_province(sig: pd.DataFrame, rules: dict, is_mengxi: bool,
                      overrides: list[dict]) -> list[dict]:
    """Profiles for every node: ranks re-derived over graded nodes only, owner overrides applied."""
    if sig is None or sig.empty:
        return []
    ranked = add_ranks(sig, rules)
    out = []
    for raw in ranked.to_dict("records"):
        row = {k: (None if v is None or (isinstance(v, float) and v != v) else v) for k, v in raw.items()}
        prof = classify(row, rules, is_mengxi)
        ov = _match(str(row["node_name"]), overrides)
        if ov and ov.get("type") and ov["type"] not in PLAYS:
            ov = {"rejected": f"未知分区类型 type={ov['type']}（来自 {ov.get('match')}）"}
        elif ov:
            new_type = ov.get("type")
            for key, field in _OVERRIDE_FIELDS.items():
                if ov.get(key):
                    prof[field] = ov[key]
                    prof["basis"][field] = "owner_note"
            if new_type:
                partition = (new_type != "数据不足"
                             and _ge(_v(row, "two_sided_freq"), rules["two_sided_freq"]))
                prof["flags"] = _flags(new_type, partition)
                if not ov.get("play"):
                    prof["play"] = PLAYS[new_type]
                    prof["basis"]["play"] = "inferred"
                if not ov.get("grade"):
                    prof["grade"] = _grade(new_type, row, rules, bool(prof["flags"]))
                    prof["basis"]["grade"] = "inferred"
            for key in ("crowding", "note"):
                if ov.get(key):
                    prof["basis"][key] = "owner_note"
        signals = {k: row.get(k) for k in SIGNALS}
        if signals.get("days_covered") is not None:
            signals["days_covered"] = int(signals["days_covered"])
        out.append({"node_name": row["node_name"], **prof, "signals": signals,
                    "override": ov, "unknowns": list(UNKNOWNS)})
    return out
