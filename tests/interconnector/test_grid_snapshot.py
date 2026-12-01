import json
from pathlib import Path
from services.interconnector.grid_snapshot import parse_snapshot, vintage, registry_crosscheck

DOC = json.loads((Path(__file__).parent / "fixtures" / "grid_snapshot_small.json").read_text())

def test_parse_projects_and_capacity():
    projects, cap = parse_snapshot(DOC)
    assert len(projects) == 3 and len({p["name"] for p in projects}) == 3
    assert any(p["category"] == "特高压交流" and p["capacity_mw"] is None for p in projects)
    assert {r["gen_type"] for r in cap} >= {"燃煤", "风电", "光伏"}

def test_vintage_per_type():
    v = vintage(DOC)
    assert v["风电"] == "2026-02" and v["燃煤"] == "2026-07" and v["核电"] == "2026-09"

def test_crosscheck_flags_unregistered():
    projects, _ = parse_snapshot(DOC)
    assert all(r["issue"] == "not in registry" for r in registry_crosscheck(projects, []))

def test_crosscheck_capacity_differs():
    projects, _ = parse_snapshot(DOC)
    ch = [{"name": "昌吉—古泉", "formal": "", "send": "昌吉", "recv": "古泉", "gw": 10}]
    rows = registry_crosscheck(projects, ch)
    assert any("capacity differs" in r["issue"] and r["project"].startswith("昌吉") for r in rows)
