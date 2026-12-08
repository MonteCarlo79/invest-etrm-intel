"""Compensation rate lookup: the row effective on or before the trade month applies (2026-12-08:
an exact-month match fell back to 350 for 武川/阿拉善, whose 280 rows start 2026-08/2026-07)."""
from datetime import date

import pandas as pd

from libs.decision_models.resources import bess_context as bc

ROWS = [("alashan", date(2026, 7, 1), 280.0), ("bameng", date(2025, 12, 1), 350.0)]


def _fake_query(sql, params):
    # Emulates the DB for the two supported query shapes.
    asset, month = params["asset_code"], params["effective_month"]
    hits = [r for r in ROWS if r[0] == asset]
    if "effective_month <=" in sql:
        hits = sorted((r for r in hits if r[1] <= month), key=lambda r: r[1], reverse=True)
    else:
        hits = [r for r in hits if r[1] == month]
    return pd.DataFrame({"compensation_yuan_per_mwh": [h[2] for h in hits[:1]]}), None


def test_rate_carries_forward_from_effective_month(monkeypatch):
    monkeypatch.setattr(bc, "_run_query_safe", _fake_query)
    meta, notes = bc.load_asset_metadata("alashan", date(2026, 12, 4))
    assert meta["compensation_yuan_per_mwh"] == 280.0
    assert not any("using default 350" in n for n in notes)


def test_before_effective_month_falls_back_to_default(monkeypatch):
    monkeypatch.setattr(bc, "_run_query_safe", _fake_query)
    meta, notes = bc.load_asset_metadata("alashan", date(2026, 6, 15))
    assert meta["compensation_yuan_per_mwh"] == 350.0
    assert any("using default 350" in n for n in notes)
