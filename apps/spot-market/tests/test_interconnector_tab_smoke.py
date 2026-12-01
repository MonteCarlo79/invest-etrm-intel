# apps/spot-market/tests/test_interconnector_tab_smoke.py
"""跨区通道 tab smoke: renders the 总览 + 数据与假设 sub-tabs on an empty DB without crashing."""
import re

import pandas as pd
from streamlit.testing.v1 import AppTest


def _app():
    import sys
    from pathlib import Path
    here = Path.cwd()
    for p in (here / "apps" / "spot-market", here):
        if str(p) not in sys.path:
            sys.path.insert(0, str(p))
    import interconnector_tab
    interconnector_tab.render(object())


def _empty_read_sql(sql, *args, **kwargs):
    """Empty result WITH the selected columns — what a real empty table returns."""
    s = " ".join(str(sql).split())
    m = re.search(r"SELECT (.*?) FROM ", s, re.I)
    cols = []
    if m and m.group(1).strip() != "*":
        for part in m.group(1).split(","):
            part = part.strip()
            alias = re.search(r"\bAS (\w+)$", part, re.I)
            cols.append(alias.group(1) if alias else part.split(".")[-1].split()[-1])
    return pd.DataFrame(columns=cols)


def test_tab_renders_on_empty_db(monkeypatch):
    from services.interconnector import ingest
    monkeypatch.setattr(pd, "read_sql", _empty_read_sql)
    for name in ("ensure_tables", "upsert_channels", "seed_agreements_if_empty", "seed_mech_share_if_empty"):
        monkeypatch.setattr(ingest, name, lambda *a, **k: 0)
    monkeypatch.setattr(ingest, "get_agreements", lambda *a, **k: [])
    monkeypatch.setattr(ingest, "get_maintenance", lambda *a, **k: [])
    monkeypatch.setattr(ingest, "get_pct_overrides", lambda *a, **k: {})
    monkeypatch.setattr(ingest, "get_mech_shares", lambda *a, **k: {})

    at = AppTest.from_function(_app).run(timeout=60)
    assert not at.exception, [e.value for e in at.exception]
    assert [t.label for t in at.tabs] == ["总览", "数据与假设"]
    assert any("尚未导入" in i.value for i in at.info)
