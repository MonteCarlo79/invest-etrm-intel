# tests/node_zones/test_signals.py
"""Node price signals — pure core on synthetic 15-min frames, no DB."""
from datetime import date

import numpy as np
import pandas as pd
import pytest

from services.node_zones import signals as sg
from shared.zone_rules import DEFAULTS

START = pd.Timestamp("2026-09-01")


def _base(ts: pd.DatetimeIndex) -> np.ndarray:
    """Province-like daily shape: 200..400 ¥/MWh, cheap midday, peak evening."""
    h = ts.hour + ts.minute / 60
    return 300 + 100 * np.sin((h - 13) / 24 * 2 * np.pi)


def _frame(nodes: dict, days: int = 90, start=START) -> pd.DataFrame:
    """nodes: name -> f(ts) -> gap array added to the base price."""
    ts = pd.date_range(start, periods=days * 96, freq="15min")
    base = _base(ts)
    parts = [pd.DataFrame({"node_name": n, "ts_cst": ts, "price": base + f(ts)})
             for n, f in nodes.items()]
    return pd.concat(parts, ignore_index=True)


def _flat(_ts):
    return 0.0


def _ref_nodes(k: int = 4) -> dict:
    # k identical baseline nodes pin the per-interval median to the base price
    return {f"ref{i}": _flat for i in range(k)}


def _row(df, name):
    return df.set_index("node_name").loc[name]


def test_gap_and_windows():
    evening = lambda ts: np.where((ts.hour >= 17) & (ts.hour < 22), 30.0, 0.0)
    df = sg.compute_signals(_frame({**_ref_nodes(), "n": evening}), None, None, None, DEFAULTS)
    r = _row(df, "n")
    assert r["evening_gap"] == pytest.approx(30)
    assert r["night_gap"] == pytest.approx(0)
    assert r["midday_gap"] == pytest.approx(0)
    assert r["price_gap"] == pytest.approx(30 * 5 / 24)
    assert r["separation_freq"] == pytest.approx(5 / 24)
    assert r["two_sided_freq"] == pytest.approx(0)
    assert r["days_covered"] == 90
    assert _row(df, "ref0")["price_gap"] == pytest.approx(0)


def test_spread_2h_top8_bottom8():
    # one day: slots 0..95 priced 0..95 -> top-8 mean 91.5, bottom-8 mean 3.5
    ts = pd.date_range(START, periods=96, freq="15min")
    prices = pd.DataFrame({"node_name": "n", "ts_cst": ts, "price": np.arange(96.0)})
    r = _row(sg.compute_signals(prices, None, None, None, DEFAULTS), "n")
    assert r["spread_2h_yuan_mwh"] == pytest.approx(91.5 - 3.5)
    assert r["node_spread"] == pytest.approx(95)
    assert r["province_spread"] == pytest.approx(95)
    assert r["days_covered"] == 1


def test_solar_beta_negative_for_solar_node():
    hours = pd.date_range(START, periods=90 * 24, freq="h")
    rng = np.random.default_rng(0)
    daily = rng.uniform(2_000, 8_000, 90)                    # MW peak per day
    shape = np.clip(np.sin((hours.hour - 6) / 12 * np.pi), 0, None)
    solar_mw = daily[(hours - START).days] * shape
    solar = pd.DataFrame({"ts_cst": hours, "solar_mw": solar_mw})
    lookup = pd.Series(solar_mw / 1000, index=hours)

    def solar_node(ts):
        return -5.0 * lookup.reindex(ts.floor("h")).to_numpy()  # -5 ¥/MWh per GW

    df = sg.compute_signals(_frame({**_ref_nodes(), "pv": solar_node}), solar, None, None, DEFAULTS)
    assert _row(df, "pv")["solar_beta"] == pytest.approx(-5, abs=1e-6)
    assert _row(df, "ref0")["solar_beta"] == pytest.approx(0, abs=1e-9)


def test_no_solar_data():
    df = sg.compute_signals(_frame({**_ref_nodes(), "n": _flat}), None, None, None, DEFAULTS)
    assert _row(df, "n")["solar_beta"] is None
    empty = pd.DataFrame({"ts_cst": pd.Series(dtype="datetime64[ns]"), "solar_mw": []})
    df = sg.compute_signals(_frame({**_ref_nodes(), "n": _flat}), empty, None, None, DEFAULTS)
    assert _row(df, "n")["solar_beta"] is None


def test_new_node_ranks_only_over_covered():
    nodes = {"a": lambda ts: 0.0, "b": lambda ts: 10 * np.cos(ts.hour / 24 * 2 * np.pi),
             "c": lambda ts: 20 * np.cos(ts.hour / 24 * 2 * np.pi)}
    old = _frame(nodes)
    new = _frame({"new": lambda ts: 50 * np.cos(ts.hour / 24 * 2 * np.pi)}, days=30,
                 start=START + pd.Timedelta(days=60))
    df = sg.compute_signals(pd.concat([old, new]), None, None, None, DEFAULTS)
    assert _row(df, "new")["days_covered"] == 30
    assert _row(df, "new")["value_rank_pct"] is None
    ranks = sorted(_row(df, n)["value_rank_pct"] for n in "abc")
    assert ranks == pytest.approx([100 / 3, 200 / 3, 100])


def test_congestion_and_pf():
    prices = _frame({**_ref_nodes(), "n": _flat}, days=3)
    cong = pd.DataFrame({"node_name": ["n"] * 4, "ts_cst": pd.date_range(START, periods=4, freq="h"),
                         "congestion_price": [-10.0, -20.0, 5.0, -1.0]})
    pf = pd.DataFrame({"node_name": ["n", "n"], "data_date": [date(2026, 9, 1), date(2026, 9, 2)],
                       "revenue_cny": [100_000.0, 300_000.0]})
    rules = {**DEFAULTS, "min_days": 1}
    df = sg.compute_signals(prices, None, cong, pf, rules)
    r = _row(df, "n")
    assert r["congestion_mean"] == pytest.approx(-6.5)
    assert r["congestion_neg_share"] == pytest.approx(0.75)
    assert r["pf_rev_per_mw"] == pytest.approx(200_000 * 365 / 100)
    assert r["pf_rank_pct"] == pytest.approx(100)
    assert _row(df, "ref0")["congestion_mean"] is None
    # pre-aggregated congestion (as the SQL reader returns it) gives the same answer
    agg = pd.DataFrame({"node_name": ["n"], "congestion_mean": [-6.5], "congestion_neg_share": [0.75]})
    r2 = _row(sg.compute_signals(prices, None, agg, pf, rules), "n")
    assert r2["congestion_neg_share"] == pytest.approx(0.75)


def test_streamed_chunks_match_compute_signals():
    """read_province streams node-complete chunks against a SQL median; same core."""
    hours = pd.date_range(START, periods=90 * 24, freq="h")
    solar = pd.DataFrame({"ts_cst": hours, "solar_mw": 1000 + 500 * np.sin(np.arange(len(hours)) / 7)})
    nodes = {**_ref_nodes(2), "x": lambda ts: 25 * np.sin(ts.hour.to_numpy()),
             "y": lambda ts: np.where(ts.hour < 6, -40.0, 12.0), "z": lambda ts: 0.3 * ts.hour.to_numpy()}
    prices = _frame(nodes)
    want = sg.compute_signals(prices, solar, None, None, DEFAULTS)
    ref = prices.groupby("ts_cst")["price"].median()          # what percentile_cont returns
    chunks = [prices[prices.node_name.isin(c)] for c in (["ref0", "x"], ["ref1", "y", "z"])]
    nodes_df = sg.stream_node_signals(chunks, ref, solar, DEFAULTS)
    got = sg.finalize_signals({"nodes": nodes_df, "reference": ref, "solar": solar,
                               "congestion": None, "pf": None}, DEFAULTS)
    pd.testing.assert_frame_equal(got.sort_values("node_name").reset_index(drop=True),
                                  want.sort_values("node_name").reset_index(drop=True))


def test_covered_provinces():
    def days(prov, n_days, slots=96, end=pd.Timestamp("2026-12-05")):
        ts = [end - pd.Timedelta(days=d) + pd.Timedelta(minutes=15 * s)
              for d in range(n_days) for s in range(slots)]
        return pd.DataFrame({"province": prov, "ts_cst": ts})
    df = pd.concat([days("山东", 90), days("湖南", 59), days("广东", 90, slots=80), days("蒙西", 60)])
    assert sg.covered_provinces(df, min_days=60, window_days=90) == ["山东", "蒙西"]


def test_duplicate_rows_counted_once():
    """Source PK includes time_order_96 → a (node, instant) pair can repeat; count it once."""
    prices = _frame({**_ref_nodes(), "n": lambda ts: np.where(ts.hour >= 17, 30.0, 0.0)}, days=2)
    dup = pd.concat([prices, prices[prices.node_name == "n"]], ignore_index=True)
    want = sg.compute_signals(prices, None, None, None, DEFAULTS)
    got = sg.compute_signals(dup, None, None, None, DEFAULTS)
    pd.testing.assert_frame_equal(got, want)
    assert _row(got, "n")["days_covered"] == 2
    # streamed path with the deduplicated reference stays equivalent
    ref = sg._reference(dup)
    nodes = sg.stream_node_signals([dup[dup.node_name == "n"], dup[dup.node_name != "n"]], ref, None, DEFAULTS)
    streamed = sg.finalize_signals({"nodes": nodes, "reference": ref, "congestion": None, "pf": None}, DEFAULTS)
    pd.testing.assert_frame_equal(streamed, want)


def test_read_province_single_window_scan_for_names_and_reference(monkeypatch):
    queries = []
    ts = pd.date_range(START, periods=4, freq="15min")
    both = pd.concat([pd.DataFrame({"ts_cst": ts, "median": 1.0, "node_name": None}),
                      pd.DataFrame({"ts_cst": [None, None], "median": [None, None],
                                    "node_name": ["a", "b"]})], ignore_index=True)

    def fake_read_sql(q, conn, params=None):
        queries.append(str(q))
        if "percentile_cont" in str(q):
            return both
        return pd.DataFrame(columns=["node_name", "ts_cst", "price"])

    class Conn:
        def execute(self, q, p=None):
            queries.append(str(q))
            return type("R", (), {"scalars": lambda s: iter([]), "scalar": lambda s: None})()
        def __enter__(self): return self
        def __exit__(self, *a): return False

    class Eng:
        def connect(self): return Conn()

    monkeypatch.setattr(sg.pd, "read_sql", fake_read_sql)
    monkeypatch.setattr(sg, "stream_node_signals", lambda ch, ref, sol, rules: (list(ch), pd.DataFrame({"node_name": []}))[1])
    out = sg.read_province(Eng(), "山东", end=date(2026, 12, 6))
    assert len(out["reference"]) == 4
    assert not any("SELECT DISTINCT node_name" in q for q in queries)
    assert sum("percentile_cont" in q for q in queries) == 1
    assert any("SET LOCAL enable_seqscan = off" in q for q in queries)   # 辽宁 planner misestimate


def test_covered_from_counts():
    def cnt(prov, n_days, n=96, end=pd.Timestamp("2026-12-05")):
        return pd.DataFrame({"province": prov, "day": [end - pd.Timedelta(days=d) for d in range(n_days)], "n": n})
    df = pd.concat([cnt("山东", 90), cnt("湖南", 59), cnt("广东", 90, n=80), cnt("蒙西", 60),
                    cnt("陕西", 90, end=pd.Timestamp("2026-01-05"))])   # window ends at its own latest day
    assert sg.covered_from_counts(df, 60, 90) == ["山东", "蒙西", "陕西"]
    assert sg.covered_from_counts(df.iloc[0:0], 60, 90) == []


def _list_prov_eng(markets, counts, fail=()):
    log = []

    class Conn:
        def execute(self, q, p=None):
            s = str(q)
            log.append((s, p))
            if "RECURSIVE" in s:
                return iter([(m,) for m in markets])
            return None
        def __enter__(self): return self
        def __exit__(self, *a): return False

    class Eng:
        def connect(self): return Conn()

    def fake_read_sql(q, conn, params=None):
        s = str(q)
        prov = params.get("prov", "蒙西")
        log.append((s, params))
        if prov in fail:
            raise RuntimeError("canceling statement due to statement timeout")
        return counts[prov].copy()
    return Eng(), log, fake_read_sql


def _counts(n_days, n=96):
    return pd.DataFrame({"day": pd.date_range(end="2026-12-05", periods=n_days), "n": n})


def test_list_provinces_per_market_scans(monkeypatch):
    eng, log, fake = _list_prov_eng(
        ["山东", "湖南"], {"山东": _counts(12), "湖南": _counts(3), "蒙西": _counts(12)})
    monkeypatch.setattr(sg.pd, "read_sql", fake)
    assert sg.list_provinces(eng, 5, 10) == ["山东", "蒙西"]
    sqls = [s for s, _ in log]
    assert sum("RECURSIVE" in s and "min(market_name)" in s and "market_name > m.name" in s for s in sqls) == 1
    per_market = [(s, p) for s, p in log if "count(DISTINCT metric_time)" in s]
    assert len(per_market) == 3                                   # 山东, 湖南, 蒙西
    assert all(p["lb"] == 24 for _, p in per_market)
    assert all("market_name = :prov" in s for s, p in per_market if "prov" in p)
    assert sum("md_mengxi_nodal_price_96_filled" in s for s in sqls) == 1
    assert sum("SET LOCAL statement_timeout" in s for s in sqls) == 4
    assert sum("SET LOCAL enable_seqscan = off" in s for s in sqls) == 3   # every per-market scan


def test_list_provinces_one_market_fails(monkeypatch, caplog):
    eng, log, fake = _list_prov_eng(
        ["山东", "湖南"], {"山东": _counts(12), "湖南": _counts(12), "蒙西": _counts(12)}, fail=("湖南",))
    monkeypatch.setattr(sg.pd, "read_sql", fake)
    with caplog.at_level("WARNING"):
        assert sg.list_provinces(eng, 5, 10) == ["山东", "蒙西"]
    assert any("skipping 湖南" in r.getMessage() for r in caplog.records)
