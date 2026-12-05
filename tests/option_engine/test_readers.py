# test_readers.py — pure transforms only (no DB)
import numpy as np, pandas as pd
from services.option_engine.readers import _normalize_units, _rt_da_fallback

def test_normalize_units_boundary():
    df = pd.DataFrame({"rt_price": [0.35, 0.42, 0.38], "da_price": [320.0, 350.0, 310.0]})
    out, meta = _normalize_units(df)
    assert out["rt_price"].iloc[0] == 350.0      # kWh legacy scaled
    assert out["da_price"].iloc[0] == 320.0      # already MWh, untouched
    assert meta["rt_price"]["scaled"] is True and meta["da_price"]["scaled"] is False

def test_rt_da_fallback_per_hour():
    df = pd.DataFrame({"rt_price": [0.0, np.nan, 400.0], "da_price": [300.0, 310.0, 350.0]})
    out, meta = _rt_da_fallback(df)
    assert out["rt_price"].tolist() == [300.0, 310.0, 400.0] and meta["filled"] == 2

def test_negative_rt_prices_kept():
    # Genuine negative RT prices (山东 has real negative-price hours) must NOT
    # be masked to DA — the capture pipeline behind V_hist keeps them, and the
    # engine must match or the calibration ratio biases upward.
    df = pd.DataFrame({"rt_price": [-50.0, 0.0, 400.0], "da_price": [320.0, 300.0, 350.0]})
    out, meta = _rt_da_fallback(df)
    assert out["rt_price"].tolist() == [-50.0, 300.0, 400.0] and meta["filled"] == 1
    assert meta["negatives_kept"] == 1

def test_normalize_units_mixed_days():
    # Real-data lesson (T8 gate): spot_prices_hourly mixes ¥/kWh and ¥/MWh
    # segments inside one window (山东 flips ~18×/12m). Per-column medians then
    # rescale already-¥/MWh days 1000× — normalization must be per (day, col),
    # with a max-ABS signature: day-median rules misread half-placeholder days
    # (山东 2026-09-24: 13 zeros + 11 genuine 400-512 rows → median 0) and
    # genuinely all-negative ¥/MWh days (山东 2026-01, day median −80).
    idx = pd.date_range("2026-01-01", periods=96, freq="h")
    df = pd.DataFrame({
        "datetime": idx,
        "rt_price": [0.156]*24 + [400.0]*24 + [-80.0]*24 + [0.0]*12 + [512.5]*12,
        "da_price": [0.31]*24 + [380.0]*24 + [390.0]*24 + [0.0]*12 + [500.0]*12,
    })
    out, meta = _normalize_units(df)
    assert out["rt_price"].iloc[0] == 156.0     # ¥/kWh day scaled
    assert out["rt_price"].iloc[24] == 400.0    # ¥/MWh day untouched
    assert out["rt_price"].iloc[48] == -80.0    # all-negative ¥/MWh day untouched
    assert out["rt_price"].iloc[72] == 0.0      # half-placeholder ¥/MWh day: zeros stay
    assert out["rt_price"].iloc[84] == 512.5    # ...and its real rows NOT scaled
    assert out["da_price"].iloc[0] == 310.0     # da leg scaled independently
    assert meta["rt_price"]["days_scaled"] == 1 and meta["rt_price"]["days_total"] == 4
    assert meta["da_price"]["days_scaled"] == 1


# --- capacity factor from installed capacity (renewable volume task 1) -----
import contextlib
import pytest
from services.option_engine import readers


class _Eng:
    @contextlib.contextmanager
    def connect(self):
        yield None


def _hourly(start, end, mw):
    idx = pd.date_range(start, end, freq="h")
    return pd.DataFrame({"datetime": idx, "mw": mw})


def _patch(monkeypatch, out_df, installed):
    monkeypatch.setattr(readers.pd, "read_sql", lambda *a, **k: out_df.copy())
    monkeypatch.setattr(readers, "read_installed_capacity",
                        lambda eng, p, k: installed)


def _months(start, n, mw):
    return pd.Series(float(mw), index=pd.date_range(start, periods=n, freq="MS"))


def test_cf_divides_by_installed_capacity(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    out.loc[0, "mw"] = 600.0  # a peak hour must not rescale the profile
    _patch(monkeypatch, out, _months("2025-01-01", 12, 1000))
    prof = readers.read_cf_profile(_Eng(), "蒙西", "wind")
    assert prof.shape == (12, 24)
    assert prof[2, 5] == pytest.approx(0.3)


def test_cf_uses_monthly_installed_with_ffill(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    inst = pd.concat([_months("2025-01-01", 6, 1000), _months("2025-07-01", 1, 2000)])
    _patch(monkeypatch, out, inst)  # latest row Jul: ffill Aug-Oct only
    prof = readers.read_cf_profile(_Eng(), "蒙西", "wind")
    assert prof[1, 0] == pytest.approx(0.3)     # Jan
    assert prof[7, 0] == pytest.approx(0.15)    # Jul, 2000 MW
    assert prof[9, 0] == pytest.approx(0.15)    # Sep, ffilled
    # Nov/Dec excluded (>3 months past latest row) -> cells filled from hour mean
    assert prof[0, 0] == pytest.approx(np.mean([0.3] * 6 + [0.15] * 4))


def test_cf_none_when_installed_missing(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    _patch(monkeypatch, out, pd.Series(dtype=float))
    assert readers.read_cf_profile(_Eng(), "广东", "wind") is None


def test_cf_none_when_fewer_than_6_months_covered(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    _patch(monkeypatch, out, _months("2025-01-01", 2, 1000))  # Jan-Feb + 3 ffill = 5
    assert readers.read_cf_profile(_Eng(), "蒙西", "wind") is None


def test_cf_none_when_cf_exceeds_one(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    _patch(monkeypatch, out, _months("2025-01-01", 12, 100))  # CF 3.0: unit error
    assert readers.read_cf_profile(_Eng(), "蒙西", "wind") is None


def test_cf_single_bad_installed_month_dropped_not_province(monkeypatch, caplog):
    """蒙西 2025-12 installed = 4,687 MW (×10 typo): drop that month, keep the profile."""
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    inst = pd.concat([_months("2025-01-01", 11, 1000), _months("2025-12-01", 1, 100)])
    _patch(monkeypatch, out, inst)
    with caplog.at_level("WARNING"):
        prof = readers.read_cf_profile(_Eng(), "蒙西", "wind")
    assert prof is not None
    assert prof[1, 0] == pytest.approx(0.3)          # January kept
    assert prof[0, 5] == pytest.approx(0.3)          # December = hour-mean fill, not 3.0
    assert "2025-12" in caplog.text


def test_installed_alias_mapping(monkeypatch):
    seen = {}

    def fake_read_sql(sql, conn, params=None):
        seen.update(params or {})
        return pd.DataFrame({"year_month": pd.to_datetime(["2025-01-01", "2025-02-01"]),
                             "mw": [800.0, 900.0]})

    monkeypatch.setattr(readers.pd, "read_sql", fake_read_sql)
    s = readers.read_installed_capacity(_Eng(), "河北南网", "wind")
    assert "冀南" in seen["names"] and "河北南网" in seen["names"]
    assert list(s.values) == [800.0, 900.0]
    assert s.index[0] == pd.Timestamp("2025-01-01")


def test_cf_interior_gap_beyond_3_months_excluded(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    inst = pd.concat([_months("2025-01-01", 1, 1000), _months("2025-08-01", 5, 1000)])
    _patch(monkeypatch, out, inst)  # Feb-Apr filled, May-Jul excluded
    prof = readers.read_cf_profile(_Eng(), "蒙西", "wind")
    assert prof[4, 0] == pytest.approx(0.3)   # Apr, filled (3rd month)
    # May-Jul cells are hour-mean fills (all 0.3 anyway) -> check via excluded hours:
    captured = {}
    orig = readers.np.nanmax
    def spy(a, *x, **k):
        captured["prof"] = np.array(a)
        return orig(a, *x, **k)
    monkeypatch.setattr(readers.np, "nanmax", spy)
    readers.read_cf_profile(_Eng(), "蒙西", "wind")
    p = captured["prof"]
    for m in (5, 6, 7):
        assert np.isnan(p[m % 12]).all()
    assert not np.isnan(p[4]).any()


def test_cf_hours_before_first_installed_row_excluded(monkeypatch):
    out = _hourly("2025-01-01", "2025-12-31 23:00", 300.0)
    _patch(monkeypatch, out, _months("2025-04-01", 9, 1000))
    captured = {}
    orig = readers.np.nanmax
    monkeypatch.setattr(readers.np, "nanmax",
                        lambda a, *x, **k: (captured.update(p=np.array(a)), orig(a, *x, **k))[1])
    assert readers.read_cf_profile(_Eng(), "蒙西", "wind") is not None
    p = captured["p"]
    for m in (1, 2, 3):
        assert np.isnan(p[m]).all()


def test_cf_sql_reads_stored_cst_clock_via_utc(monkeypatch):
    sqls = []

    def fake(sql, conn, params=None):
        sqls.append(str(sql))
        return _hourly("2025-01-01", "2025-12-31 23:00", 300.0)

    monkeypatch.setattr(readers.pd, "read_sql", fake)
    monkeypatch.setattr(readers, "read_installed_capacity",
                        lambda *a: _months("2025-01-01", 12, 1000))
    readers.read_cf_profile(_Eng(), "蒙西", "wind")
    assert "AT TIME ZONE 'UTC'" in sqls[0]
    assert "Asia/Shanghai" not in sqls[0]



def test_installed_name_conflict_warns(monkeypatch, caplog):
    df = pd.DataFrame({"year_month": pd.to_datetime(["2025-01-01"] * 2 + ["2025-02-01"] * 2),
                       "mw": [100.0, 366070.0, 100.0, 120.0]})
    monkeypatch.setattr(readers.pd, "read_sql", lambda *a, **k: df.copy())
    with caplog.at_level("WARNING"):
        s = readers.read_installed_capacity(_Eng(), "冀北", "wind")
    assert s[pd.Timestamp("2025-01-01")] == 366070.0
    msgs = [r.getMessage() for r in caplog.records]
    assert len(msgs) == 1 and "冀北" in msgs[0] and "2025-01-01" in msgs[0]
