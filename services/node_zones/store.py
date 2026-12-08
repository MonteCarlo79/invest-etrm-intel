"""Persistence for node zone profiles: ``marketdata.node_zone_profile``.

DDL in ``db/ddl/marketdata/node_zone_profile.sql``, applied explicitly at deploy.
"""
from __future__ import annotations

import json
from datetime import date

from sqlalchemy import text

_UPSERT = text("""
    INSERT INTO marketdata.node_zone_profile
        (province, node_name, asof_date, window_days, zone_type, play, grade,
         signals, basis, override, flags)
    VALUES (:province, :node_name, :asof_date, :window_days, :zone_type, :play, :grade,
            CAST(:signals AS jsonb), CAST(:basis AS jsonb), CAST(:override AS jsonb),
            CAST(:flags AS jsonb))
    ON CONFLICT (province, node_name, asof_date) DO UPDATE SET
        window_days = EXCLUDED.window_days, zone_type = EXCLUDED.zone_type,
        play = EXCLUDED.play, grade = EXCLUDED.grade, signals = EXCLUDED.signals,
        basis = EXCLUDED.basis, override = EXCLUDED.override, flags = EXCLUDED.flags
""")

_LATEST = """
    SELECT province, node_name, asof_date, window_days, zone_type, play, grade,
           signals, basis, override, flags
    FROM marketdata.node_zone_profile p
    WHERE asof_date = (SELECT max(asof_date) FROM marketdata.node_zone_profile q
                       WHERE q.province = p.province)
"""


def table_exists(eng) -> bool:
    """DDL is applied at deploy, never at runtime."""
    with eng.connect() as conn:
        return conn.execute(text("SELECT to_regclass('marketdata.node_zone_profile')")).scalar() is not None


def _j(v) -> str:
    return json.dumps(v, ensure_ascii=False, default=str)


def upsert_profiles(eng, province: str, asof: date, rows: list[dict],
                    window_days: int = 90) -> int:
    if not rows:
        return 0
    params = []
    for r in rows:
        basis = dict(r.get("basis") or {})
        if r.get("unknowns"):
            basis["unknowns"] = list(r["unknowns"])
        params.append({
            "province": province, "node_name": r["node_name"], "asof_date": asof,
            "window_days": window_days, "zone_type": r.get("zone_type"),
            "play": r.get("play"), "grade": r.get("grade"),
            "signals": _j(r.get("signals")), "basis": _j(basis),
            "override": _j(r.get("override")), "flags": _j(r.get("flags") or []),
        })
    with eng.begin() as conn:
        conn.execute(_UPSERT, params)
    return len(params)


def latest(eng, province: str | None = None) -> list[dict]:
    sql = _LATEST + (" AND province = :prov" if province else "") + " ORDER BY province, node_name"
    with eng.connect() as conn:
        rows = conn.execute(text(sql), {"prov": province} if province else {}).mappings().fetchall()
    return [dict(r) for r in rows]


def latest_asof_by_province(eng) -> dict[str, date]:
    with eng.connect() as conn:
        rows = conn.execute(text(
            "SELECT province, max(asof_date) AS asof FROM marketdata.node_zone_profile "
            "GROUP BY province")).mappings().fetchall()
    return {r["province"]: r["asof"] for r in rows}


def previous_grades(eng, province: str, before: date) -> dict[str, str]:
    with eng.connect() as conn:
        rows = conn.execute(text(
            "SELECT node_name, grade FROM marketdata.node_zone_profile "
            "WHERE province = :prov AND asof_date = ("
            "SELECT max(asof_date) FROM marketdata.node_zone_profile "
            "WHERE province = :prov AND asof_date < :before)"),
            {"prov": province, "before": before}).mappings().fetchall()
    return {r["node_name"]: r["grade"] for r in rows if r["grade"] is not None}
