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


def _trades_df():
    from datetime import date
    rows = [("锡盟", "江苏", "锡泰直流", 2026, 3, 400.0, 300.0, 60.0),
            ("甘肃", "江苏", "祁韶直流", 2026, 5, 380.0, 250.0, None),
            ("甘肃", "江苏", "锡泰直流", 2026, 6, 390.0, 260.0, 70.0)]
    return pd.DataFrame([dict(id=i, target_month_raw=f"{y}-{m}", period_type="月度", month_start=date(y, m, 1),
                              month_end=date(y, m, 1), recv_province=r, send_raw=s, send_anchor=s, channel_1=ch,
                              channel_2=None, channel_3=None, vol_pre_mwh=1e5, vol_post_mwh=1e5,
                              send_price=sp, land_price=lp, jingrong_vol_mwh=None, jingrong_price=None,
                              channel_fee=fee, source_file="t.xlsx", uploaded_at=None)
                         for i, (s, r, ch, y, m, lp, sp, fee) in enumerate(rows)])


def _channels_df():
    from services.interconnector.registry import get_channels
    return pd.DataFrame([dict(name=c["name"], formal_name=c["formal"], send_station=c["send"],
                              send_prov=c["send_prov"], send_lon=c["sc"][0], send_lat=c["sc"][1],
                              recv_station=c["recv"], recv_prov=c["recv_prov"], recv_lon=c["rc"][0],
                              recv_lat=c["rc"][1], kv=c["kv"], gw=c["gw"], commissioned=c["commissioned"],
                              km=c["km"], category=c["category"], note=c["note"]) for c in get_channels()])


def _price_db_down_read_sql(sql, *args, **kwargs):
    s = " ".join(str(sql).split())
    if "interconnector_trades" in s:
        return _trades_df()
    if "interconnector_channels" in s:
        return _channels_df()
    if any(t in s for t in ("public.spot_daily", "rm_forward_curves", "spot_prices_hourly WHERE rt_price")):
        raise RuntimeError("db down")
    return _empty_read_sql(sql, *args, **kwargs)


def test_cockpit_renders_with_price_db_down(monkeypatch):
    """Trades present, price loaders fail: the tab warns and still renders the cockpit KPIs."""
    from services.interconnector import ingest
    monkeypatch.setattr(pd, "read_sql", _price_db_down_read_sql)
    for name in ("ensure_tables", "upsert_channels", "seed_agreements_if_empty", "seed_mech_share_if_empty"):
        monkeypatch.setattr(ingest, name, lambda *a, **k: 0)
    monkeypatch.setattr(ingest, "get_agreements", lambda *a, **k: [])
    monkeypatch.setattr(ingest, "get_maintenance", lambda *a, **k: [])
    monkeypatch.setattr(ingest, "get_pct_overrides", lambda *a, **k: {})
    monkeypatch.setattr(ingest, "get_mech_shares", lambda *a, **k: {})

    at = AppTest.from_function(_app).run(timeout=60)
    assert not at.exception, [e.value for e in at.exception]
    assert any("价格数据暂不可用" in w.value for w in at.warning)
    labels = [m.label for m in at.metric]
    assert "已交割 YTD (GWh)" in labels and "剩余能力 BoY (GWh)" in labels
    assert any("交易数据截至 2026-06" in c.value for c in at.caption)
