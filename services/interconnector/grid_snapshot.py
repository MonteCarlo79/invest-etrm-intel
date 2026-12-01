# services/interconnector/grid_snapshot.py
"""Third-party national grid/capacity snapshot -> reference tables. Plant points and SVG not ingested."""
from __future__ import annotations

import re

from sqlalchemy import text

SOURCE_URL = "https://china-grid-capacity-map.app.workbuddy.host/"

_LISTS = {
    "uhv_dc_projects": "特高压直流",
    "uhv_ac_projects": "特高压交流",
    "dclv_projects": "较低压直流",
    "btb_projects": "背靠背",
}


def _num(v):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return v if v else None


def parse_snapshot(doc: dict) -> tuple[list[dict], list[dict]]:
    projects, seen = [], set()
    for key, cat in _LISTS.items():
        for p in doc.get(key) or []:
            name = p.get("full_name") or p.get("name")
            if not name or name in seen:
                continue
            seen.add(name)
            projects.append({
                "name": name, "alias": p.get("alias"), "category": cat,
                "voltage": p.get("voltage"),
                "capacity_mw": _num(p.get("capacity_mw")),
                "length_km": _num(p.get("length_km")),
                "start_prov": p.get("start_station_province"),
                "start_station": p.get("start_station"),
                "end_prov": p.get("end_station_province"),
                "end_station": p.get("end_station"),
                "status": p.get("status_label"),
            })
    capacity = []
    for prov, s in (doc.get("province_summaries") or {}).items():
        for t in s.get("types") or []:
            capacity.append({"province": s.get("province") or prov, "gen_type": t["type"],
                             "capacity_mw": t.get("capacity_mw"),
                             "project_count": t.get("project_count")})
    return projects, capacity


def vintage(doc: dict) -> dict[str, str]:
    """gen type -> YYYY-MM from source_stamp ('气 · 核 2026-09 ｜ 煤 · 水 2026-07 ｜ 风 · 光 2026-02')."""
    names = {"气": "燃气", "核": "核电", "煤": "燃煤", "水": "水电", "风": "风电", "光": "光伏"}
    out = {}
    for grp in re.split(r"｜|\|", doc.get("source_stamp", "")):
        m = re.search(r"(\d{4}-\d{2})", grp)
        if not m:
            continue
        for ch in re.findall(r"[气核煤水风光]", grp[: m.start()]):
            out[names[ch]] = m.group(1)
    return out


def ensure_tables(conn) -> None:
    conn.execute(text("""CREATE TABLE IF NOT EXISTS staging.grid_projects (
        name TEXT, alias TEXT, category TEXT, voltage TEXT, capacity_mw NUMERIC, length_km NUMERIC,
        start_prov TEXT, start_station TEXT, end_prov TEXT, end_station TEXT, status TEXT,
        source TEXT, snapshot_label TEXT, loaded_at TIMESTAMPTZ DEFAULT NOW())"""))
    conn.execute(text("""CREATE TABLE IF NOT EXISTS staging.grid_province_capacity (
        province TEXT, gen_type TEXT, capacity_mw NUMERIC, project_count INT, vintage TEXT,
        source TEXT, snapshot_label TEXT, loaded_at TIMESTAMPTZ DEFAULT NOW())"""))


def replace_snapshot(conn, projects, capacity, vintages, label: str) -> tuple[int, int]:
    ensure_tables(conn)
    for t in ("grid_projects", "grid_province_capacity"):
        conn.execute(text(f"DELETE FROM staging.{t} WHERE snapshot_label = :label"), {"label": label})
    if projects:
        conn.execute(text("""INSERT INTO staging.grid_projects
            (name, alias, category, voltage, capacity_mw, length_km, start_prov, start_station,
             end_prov, end_station, status, source, snapshot_label)
            VALUES (:name, :alias, :category, :voltage, :capacity_mw, :length_km, :start_prov,
             :start_station, :end_prov, :end_station, :status, :source, :label)"""),
            [{**p, "source": SOURCE_URL, "label": label} for p in projects])
    if capacity:
        conn.execute(text("""INSERT INTO staging.grid_province_capacity
            (province, gen_type, capacity_mw, project_count, vintage, source, snapshot_label)
            VALUES (:province, :gen_type, :capacity_mw, :project_count, :vintage, :source, :label)"""),
            [{**r, "vintage": vintages.get(r["gen_type"]), "source": SOURCE_URL, "label": label}
             for r in capacity])
    return len(projects), len(capacity)


def registry_crosscheck(projects: list[dict], channels: list[dict]) -> list[dict]:
    """Read-only. Match a snapshot project to a registry channel by alias in channel name/formal/stations."""
    out = []
    for p in projects:
        alias = p.get("alias") or p["name"]
        hit = None
        for c in channels:
            hay = " ".join(str(c.get(k) or "") for k in ("name", "formal", "send", "recv"))
            if alias in hay or (c.get("name") and c["name"] in p["name"]):
                hit = c
                break
        if hit is None:
            out.append({"project": p["name"], "issue": "not in registry"})
            continue
        gw, mw = hit.get("gw"), p.get("capacity_mw")
        if mw and gw and abs(mw - float(gw) * 1000) > 0.05 * mw:
            out.append({"project": p["name"],
                        "issue": f"capacity differs (snapshot {mw:g} MW vs registry {float(gw):g} GW)"})
    return out
