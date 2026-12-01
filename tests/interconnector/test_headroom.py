from datetime import date
import pandas as pd
from services.interconnector.headroom import forward_headroom

CM = pd.DataFrame(dict(channel=["祁韶"] * 3, month=[date(2026, 10, 1), date(2026, 11, 1), date(2026, 12, 1)], vol_gwh=[2000.0, 2976.0, 500.0]))

def test_forward_headroom():
    r = forward_headroom([dict(name="祁韶", gw=8.0)], CM, {"祁韶": 24.0}, date(2026, 12, 1))[0]
    assert abs(r["best_util"] - 2976.0 / (8.0 * 720)) < 1e-9          # Nov: 30 days
    assert abs(r["capability_fwd_gwh"] - 8.0 * 744 * r["best_util"]) < 1e-6
    assert r["delivered_gwh"] == 4976.0 and r["contracted_fwd_gwh"] == 500.0
    assert abs(r["remaining_gwh"] - (r["capability_fwd_gwh"] - 500.0 - 8.0 * 24)) < 1e-6

def test_zero_capacity_channel_does_not_divide_by_zero():
    r = forward_headroom([dict(name="X", gw=0.0)], CM.assign(channel="X"), {}, date(2026, 12, 1))[0]
    assert r["best_util"] is None and r["remaining_gwh"] is None


def test_delivered_and_best_util_year_filtered():
    prev = pd.DataFrame(dict(channel=["祁韶"], month=[date(2025, 11, 1)], vol_gwh=[5000.0]))
    r = forward_headroom([dict(name="祁韶", gw=8.0)], pd.concat([prev, CM], ignore_index=True), {}, date(2026, 12, 1))[0]
    assert r["delivered_gwh"] == 4976.0 and abs(r["best_util"] - 2976.0 / (8.0 * 720)) < 1e-9
