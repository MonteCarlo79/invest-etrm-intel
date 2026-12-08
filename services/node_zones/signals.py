# services/node_zones/signals.py
"""Per-node price signals for the node zone classifier (spec 2026-12-06, revision 2026-12-07).

Pure core: ``compute_signals(prices, solar, congestion, pf, rules)``. All prices ¥/MWh, clocks naive CST.
Gap = node price − per-interval median of every node priced at that interval.

Production path (``read_province`` → ``finalize_signals``) runs the SAME per-node code
(``_node_signals``) but never holds a whole province in memory (广东 ≈ 25 M rows over 90 days):
- the per-interval median comes from SQL (``percentile_cont(0.5)``, identical to pandas' median),
  after averaging duplicate (node_name, instant) rows exactly as ``_dedup`` does;
- prices are fetched in node-complete chunks (PK leads with node_name) and reduced per chunk;
- 蒙西 congestion arrives pre-aggregated per node (mean, share < 0) — ``compute_signals`` accepts
  that shape as well as raw ``(node_name, ts_cst, congestion_price)`` rows.
``tests/node_zones/test_signals.py::test_streamed_chunks_match_compute_signals`` pins the equivalence.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

SIGNALS = (
    "price_gap", "midday_gap", "evening_gap", "night_gap", "separation_freq", "two_sided_freq",
    "solar_beta", "node_spread", "province_spread", "spread_2h_yuan_mwh", "value_rank_pct",
    "pf_rev_per_mw", "pf_rank_pct", "congestion_mean", "congestion_neg_share", "days_covered",
)
WINDOWS = {"midday_gap": (10, 16), "evening_gap": (17, 22), "night_gap": (0, 6)}  # [start, end) hours
DAYLIGHT = (8, 18)            # 08:00–17:59 CST for solar_beta
_log = logging.getLogger(__name__)
COVERED_SLOTS = 0.9 * 96      # a day is covered with ≥ 90 % of the 96 intervals
TOP_N = 8                     # 8 × 15 min = 2 h
MIN_SOLAR_PAIRS = 100
PF_CONFIG = {"power_mw": 100, "duration_h": 2, "rte_pct": 85}
MENGXI = "蒙西"
STATEMENT_TIMEOUT = "600s"
NODE_CHUNK = 150              # ≈ 150 × 8,640 = 1.3 M rows per fetch


# ---------------------------------------------------------------------------
# Pure core
# ---------------------------------------------------------------------------

def _ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s).astype("datetime64[ns]")


def _dedup(prices: pd.DataFrame) -> pd.DataFrame:
    """One price per (node_name, ts_cst): the source PK also carries time_order_96, so a
    re-labelled slot could repeat an instant. Duplicates are averaged (deterministic; the SQL
    reference median does the same with GROUP BY node_name, metric_time)."""
    p = prices.loc[prices["price"].notna(), ["node_name", "ts_cst", "price"]].copy()
    p["ts_cst"] = _ts(p["ts_cst"])
    if p.duplicated(["node_name", "ts_cst"]).any():
        p = p.groupby(["node_name", "ts_cst"], as_index=False, sort=False)["price"].mean()
    return p


def _reference(prices: pd.DataFrame) -> pd.Series:
    p = _dedup(prices)
    return p.groupby("ts_cst")["price"].median()


def _solar_gw(solar: pd.DataFrame | None) -> pd.Series | None:
    if solar is None or solar.empty:
        return None
    s = solar.dropna(subset=["solar_mw"])
    if s.empty:
        return None
    return s.groupby(_ts(s["ts_cst"]).dt.floor("h"))["solar_mw"].mean() / 1000.0


def _solar_beta(p: pd.DataFrame, solar_gw: pd.Series | None) -> pd.Series:
    if solar_gw is None:
        return pd.Series(dtype=float)
    d = p[p["hour"].between(DAYLIGHT[0], DAYLIGHT[1] - 1)]
    h = d.groupby(["node_name", d["ts_cst"].dt.floor("h")])["gap"].mean().reset_index()
    h["x"] = h["ts_cst"].map(solar_gw)
    h = h.dropna(subset=["x", "gap"])
    g = h.groupby("node_name")
    dx = h["x"] - g["x"].transform("mean")
    dy = h["gap"] - g["gap"].transform("mean")
    sxx = (dx * dx).groupby(h["node_name"]).sum()
    sxy = (dx * dy).groupby(h["node_name"]).sum()
    n = g.size()
    ok = (n >= MIN_SOLAR_PAIRS) & (sxx > 1e-12)
    return (sxy[ok] / sxx[ok]).astype(float)


def _daily_spreads(p: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """Per group in ``keys`` (+ day): covered-day count, mean max−min, mean top-8 − bottom-8."""
    p = p.sort_values(keys + ["day", "price"])
    g = p.groupby(keys + ["day"], sort=False)["price"]
    n = g.transform("size")
    p = p[n >= COVERED_SLOTS]
    if p.empty:
        return pd.DataFrame(columns=["days_covered", "spread", "spread_2h"], dtype=float)
    g = p.groupby(keys + ["day"], sort=False)["price"]
    asc, desc = g.cumcount(), g.cumcount(ascending=False)
    day = pd.DataFrame({
        "spread": g.max() - g.min(),
        "spread_2h": p[desc < TOP_N].groupby(keys + ["day"])["price"].mean()
        - p[asc < TOP_N].groupby(keys + ["day"])["price"].mean(),
    })
    out = day.groupby(level=list(range(len(keys)))).mean()
    out["days_covered"] = day.groupby(level=list(range(len(keys)))).size()
    return out


def _node_signals(prices: pd.DataFrame, ref: pd.Series, solar_gw: pd.Series | None,
                  rules: dict) -> pd.DataFrame:
    """Per-node signals that need only the node's own rows plus the province reference."""
    p = _dedup(prices)
    p["gap"] = p["price"] - p["ts_cst"].map(ref)
    p["hour"] = p["ts_cst"].dt.hour
    p["day"] = p["ts_cst"].dt.normalize()
    by = p["node_name"]
    out = pd.DataFrame({"price_gap": p.groupby("node_name")["gap"].mean()})
    for name, (h0, h1) in WINDOWS.items():
        m = p["hour"].between(h0, h1 - 1)
        out[name] = p.loc[m].groupby("node_name")["gap"].mean()
    sep = float(rules["separation_abs"])
    valid = p["gap"].notna()
    out["separation_freq"] = (p["gap"].abs() > sep)[valid].groupby(by[valid]).mean()
    lo = (p["gap"] < -sep)[valid].groupby(by[valid]).mean()
    hi = (p["gap"] > sep)[valid].groupby(by[valid]).mean()
    out["two_sided_freq"] = np.minimum(lo, hi)
    out["solar_beta"] = _solar_beta(p, solar_gw)
    sp = _daily_spreads(p, ["node_name"])
    out["node_spread"] = sp["spread"]
    out["spread_2h_yuan_mwh"] = sp["spread_2h"]
    out["days_covered"] = sp["days_covered"].reindex(out.index).fillna(0).astype(int)
    out.index.name = "node_name"
    return out.reset_index()


def stream_node_signals(chunks: Iterable[pd.DataFrame], ref: pd.Series,
                        solar: pd.DataFrame | None, rules: dict) -> pd.DataFrame:
    """``_node_signals`` over node-complete price chunks (each node wholly inside one chunk)."""
    ref = ref.copy()
    ref.index = _ts(pd.Series(ref.index)).values
    solar_gw = _solar_gw(solar)
    parts = [_node_signals(c, ref, solar_gw, rules) for c in chunks if not c.empty]
    if not parts:
        return pd.DataFrame(columns=["node_name"])
    return pd.concat(parts, ignore_index=True)


def add_ranks(df: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """value_rank_pct / pf_rank_pct: percentile (0–100, average) among nodes with ≥ min_days covered."""
    df = df.copy()
    graded = pd.to_numeric(df["days_covered"], errors="coerce").fillna(0) >= float(rules["min_days"])
    for src, dst in (("spread_2h_yuan_mwh", "value_rank_pct"), ("pf_rev_per_mw", "pf_rank_pct")):
        v = pd.to_numeric(df[src], errors="coerce").where(graded)
        df[dst] = v.rank(method="average", pct=True) * 100
    sp = pd.to_numeric(df["spread_2h_yuan_mwh"], errors="coerce").where(graded)
    df["spread_2h_premium"] = sp - sp.median()      # vs median over graded nodes; not a stored signal
    return df


def _province_spread(ref: pd.Series) -> float | None:
    if ref is None or ref.empty:
        return None
    r = pd.DataFrame({"node_name": "_province", "price": ref.values,
                      "day": _ts(pd.Series(ref.index)).dt.normalize().values})
    sp = _daily_spreads(r, ["node_name"])
    return float(sp["spread"].iloc[0]) if len(sp) else None


def _congestion(cong: pd.DataFrame | None) -> pd.DataFrame | None:
    if cong is None or cong.empty:
        return None
    if "congestion_mean" in cong.columns:                    # pre-aggregated by the SQL reader
        return cong.set_index("node_name")[["congestion_mean", "congestion_neg_share"]]
    c = cong.dropna(subset=["congestion_price"])
    g = (c["congestion_price"] < 0).groupby(c["node_name"])
    return pd.DataFrame({"congestion_mean": c.groupby("node_name")["congestion_price"].mean(),
                         "congestion_neg_share": g.mean()})


def _pf(pf: pd.DataFrame | None) -> pd.Series | None:
    if pf is None or pf.empty:
        return None
    daily = pf.dropna(subset=["revenue_cny"]).groupby(["node_name", "data_date"])["revenue_cny"].sum()
    return daily.groupby(level=0).mean() * 365 / PF_CONFIG["power_mw"]


def _none(df: pd.DataFrame) -> pd.DataFrame:
    df = df.astype(object)
    return df.where(pd.notna(df), None)


def finalize_signals(parts: dict, rules: dict) -> pd.DataFrame:
    """Join per-node signals with province spread, congestion, PF; rank; NaN → None."""
    df = parts["nodes"].copy()
    for col in SIGNALS:
        if col not in df.columns:
            df[col] = np.nan
    df["province_spread"] = _province_spread(parts.get("reference"))
    cong = _congestion(parts.get("congestion"))
    if cong is not None:
        for col in ("congestion_mean", "congestion_neg_share"):
            df[col] = df["node_name"].map(cong[col])
    pf = _pf(parts.get("pf"))
    if pf is not None:
        df["pf_rev_per_mw"] = df["node_name"].map(pf)
    df = add_ranks(df, rules)
    df = df[["node_name", *SIGNALS]].sort_values("node_name").reset_index(drop=True)
    df["days_covered"] = df["days_covered"].fillna(0).astype(int)
    return _none(df)


def compute_signals(prices: pd.DataFrame, solar: pd.DataFrame | None, congestion: pd.DataFrame | None,
                    pf: pd.DataFrame | None, rules: dict) -> pd.DataFrame:
    """One row per node with every signal in SIGNALS (None where not computable). Pure."""
    ref = _reference(prices)
    nodes = stream_node_signals([prices], ref, solar, rules)
    return finalize_signals({"nodes": nodes, "reference": ref, "congestion": congestion, "pf": pf}, rules)


def covered_from_counts(counts: pd.DataFrame, min_days: float, window_days: int) -> list[str]:
    """``counts``: ``(province, day, n)`` = distinct 15-min slots per CST day → provinces with
    ≥ min_days covered days (n ≥ COVERED_SLOTS) in the trailing window ending at each
    province's latest day."""
    if counts.empty:
        return []
    n = counts.assign(day=_ts(counts["day"]).dt.normalize())
    end = n.groupby("province")["day"].transform("max")
    inwin = n["day"] > end - pd.Timedelta(days=int(window_days))
    cov = n[inwin & (n["n"] >= COVERED_SLOTS)].groupby("province").size()
    return sorted(cov[cov >= min_days].index.tolist())


def covered_provinces(days: pd.DataFrame, min_days: float, window_days: int) -> list[str]:
    """Raw-interval adapter: ``days`` = distinct ``(province, ts_cst)`` intervals."""
    if days.empty:
        return []
    d = days.assign(day=_ts(days["ts_cst"]).dt.normalize())
    n = d.groupby(["province", "day"])["ts_cst"].nunique().reset_index(name="n")
    return covered_from_counts(n, min_days, window_days)


# ---------------------------------------------------------------------------
# Thin SQL readers
# ---------------------------------------------------------------------------

_CST = ZoneInfo("Asia/Shanghai")
# Other provinces: metric_time is a true instant → CST wall clock via 'Asia/Shanghai'.
_NODAL = ("marketdata.md_shanxi_nodal_price_96", "metric_time AT TIME ZONE 'Asia/Shanghai'",
          "market_name = :prov AND ")
# 蒙西: the filled table's metric_time is already the naive CST slot start — never converted.
_MENGXI = ("marketdata.md_mengxi_nodal_price_96_filled", "metric_time", "")


def _sql():
    from sqlalchemy import text
    return text


def _bounds(province: str, start: date, end: date):
    lo = datetime.combine(start, datetime.min.time())
    hi = datetime.combine(end + timedelta(days=1), datetime.min.time())
    if province == MENGXI:
        return lo, hi
    return lo.replace(tzinfo=_CST), hi.replace(tzinfo=_CST)


def _latest_date(conn, province: str) -> date | None:
    text = _sql()
    if province == MENGXI:
        q = "SELECT max(metric_time)::date FROM marketdata.md_mengxi_nodal_price_96_filled"
    else:
        q = ("SELECT (max(metric_time) AT TIME ZONE 'Asia/Shanghai')::date "
             "FROM marketdata.md_shanxi_nodal_price_96 WHERE market_name = :prov")
    return conn.execute(text(q), {"prov": province}).scalar()


def read_province(eng, province: str, end: date | None = None, window_days: int = 90,
                  rules: dict | None = None) -> dict[str, Any]:
    """Read one province's trailing window and reduce prices per node chunk.

    Returns ``{"nodes", "reference", "solar", "congestion", "pf", "end"}`` — pass it to
    ``finalize_signals(parts, rules)``. ``end`` defaults to the latest CST date with prices.
    ``rules`` (separation_abs) is needed here because raw prices are reduced chunk by chunk.
    """
    from shared.zone_rules import DEFAULTS
    text = _sql()
    rules = rules or DEFAULTS
    table, ts_expr, where = _MENGXI if province == MENGXI else _NODAL
    with eng.connect() as conn:
        conn.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
        # The planner misestimates per-market rows (辽宁 → full 148 GB seq scan); force the
        # (market_name, metric_time) index for this read.
        conn.execute(text("SET LOCAL enable_seqscan = off"))
        end = end or _latest_date(conn, province)
        empty = {"nodes": pd.DataFrame(columns=["node_name"]), "reference": pd.Series(dtype=float),
                 "solar": None, "congestion": None, "pf": None, "end": end}
        if end is None:
            return empty
        start = end - timedelta(days=int(window_days) - 1)
        lo, hi = _bounds(province, start, end)
        prm = {"prov": province, "lo": lo, "hi": hi}
        rng = f"{where}metric_time >= :lo AND metric_time < :hi AND avg_node_price IS NOT NULL"
        # one window scan: the CTE feeds both the per-instant median and the node-name list
        both = pd.read_sql(text(
            f"WITH d AS (SELECT node_name, {ts_expr} AS ts_cst, avg(avg_node_price::float8) AS price "
            f"FROM {table} WHERE {rng} GROUP BY 1, 2) "
            f"SELECT ts_cst, median, CAST(NULL AS text) AS node_name FROM ("
            f"SELECT ts_cst, percentile_cont(0.5) WITHIN GROUP (ORDER BY price) AS median "
            f"FROM d GROUP BY 1) m "
            f"UNION ALL SELECT NULL, NULL, node_name FROM d GROUP BY node_name"),
            conn, params=prm)
        ref = both[both["node_name"].isna()][["ts_cst", "median"]]
        if ref.empty:
            return empty
        ref = ref.set_index(_ts(ref["ts_cst"]))["median"].astype(float)
        names = sorted(both["node_name"].dropna().astype(str))
        sol_lo = datetime.combine(start, datetime.min.time())
        sol_hi = datetime.combine(end + timedelta(days=1), datetime.min.time())
        # stored instant is the CST clock labelled UTC → read back with 'UTC', never 'Asia/Shanghai'
        solar = pd.read_sql(text(
            "SELECT datetime AT TIME ZONE 'UTC' AS ts_cst, solar_mw FROM marketdata.spot_fundamentals_hourly "
            "WHERE province = :prov AND solar_mw IS NOT NULL "
            "AND datetime >= CAST(:lo AS timestamp) AT TIME ZONE 'UTC' "
            "AND datetime < CAST(:hi AS timestamp) AT TIME ZONE 'UTC'"),
            conn, params={"prov": province, "lo": sol_lo, "hi": sol_hi})

        def chunks():
            for i in range(0, len(names), NODE_CHUNK):
                yield pd.read_sql(text(
                    f"SELECT node_name, {ts_expr} AS ts_cst, avg_node_price::float8 AS price "
                    f"FROM {table} WHERE node_name = ANY(:names) AND {rng}"),
                    conn, params={**prm, "names": names[i:i + NODE_CHUNK]})

        nodes = stream_node_signals(chunks(), ref, solar, rules)
        congestion = None
        if province == MENGXI:
            congestion = pd.read_sql(text(
                "SELECT node_name, avg(congestion_price) AS congestion_mean, "
                "avg((congestion_price < 0)::int) AS congestion_neg_share "
                "FROM marketdata.md_rt_nodal_price WHERE data_date BETWEEN :s AND :e "
                "AND congestion_price IS NOT NULL GROUP BY node_name"),
                conn, params={"s": start, "e": end})
        pf = pd.read_sql(text(
            "SELECT node_name, data_date, revenue_cny FROM reports.nodal_pf_node_daily "
            "WHERE province = :prov AND data_date BETWEEN :s AND :e "
            "AND power_mw = :pw AND duration_h = :dh AND rte_pct = :rte"),
            conn, params={"prov": province, "s": start, "e": end,
                          "pw": PF_CONFIG["power_mw"], "dh": PF_CONFIG["duration_h"],
                          "rte": PF_CONFIG["rte_pct"]})
    return {"nodes": nodes, "reference": ref, "solar": solar if not solar.empty else None,
            "congestion": congestion if congestion is not None and not congestion.empty else None,
            "pf": pf if not pf.empty else None, "end": end}


_MARKETS_SQL = (
    "WITH RECURSIVE m(name) AS ("
    "(SELECT min(market_name) FROM marketdata.md_shanxi_nodal_price_96 "
    "WHERE market_name IS NOT NULL AND market_name <> :mx) "
    "UNION ALL "
    "SELECT (SELECT min(market_name) FROM marketdata.md_shanxi_nodal_price_96 "
    "WHERE market_name > m.name AND market_name <> :mx) FROM m WHERE m.name IS NOT NULL) "
    "SELECT name FROM m WHERE name IS NOT NULL")
_DAY_COUNT_SQL = (
    "SELECT (metric_time AT TIME ZONE 'Asia/Shanghai')::date AS day, "
    "count(DISTINCT metric_time) AS n FROM marketdata.md_shanxi_nodal_price_96 "
    "WHERE market_name = :prov AND metric_time >= now() - make_interval(days => :lb) GROUP BY 1")
_MENGXI_DAY_COUNT_SQL = (
    "SELECT metric_time::date AS day, count(DISTINCT metric_time) AS n "
    "FROM marketdata.md_mengxi_nodal_price_96_filled "
    "WHERE metric_time >= (now() AT TIME ZONE 'Asia/Shanghai') - make_interval(days => :lb) GROUP BY 1")


def list_provinces(eng, min_days: int, window_days: int = 90) -> list[str]:
    """Provinces with ≥ min_days covered days in their trailing window: every market in
    md_shanxi_nodal_price_96 except 蒙西, plus 蒙西 from the filled (naive CST) table.
    Markets come from a loose index scan; coverage is one index range-scan per market, each on
    its own connection so one failure/timeout skips that market only."""
    text = _sql()
    lookback = int(window_days) + 14   # bounds the scan; a province silent longer than this is stale

    frames = []
    try:
        with eng.connect() as conn:
            conn.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
            markets = [r[0] for r in conn.execute(text(_MARKETS_SQL), {"mx": MENGXI})]
    except Exception as e:
        _log.warning("list_provinces: market list failed (%s)", e)
        markets = []
    jobs = [(m, _DAY_COUNT_SQL, {"prov": m, "lb": lookback}) for m in markets]
    jobs.append((MENGXI, _MENGXI_DAY_COUNT_SQL, {"lb": lookback}))
    for prov, sql, params in jobs:
        try:
            with eng.connect() as conn:
                conn.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
                conn.execute(text("SET LOCAL enable_seqscan = off"))
                df = pd.read_sql(text(sql), conn, params=params)
        except Exception as e:
            _log.warning("list_provinces: skipping %s (%s)", prov, e)
            continue
        if not df.empty:
            frames.append(df.assign(province=prov))
    if not frames:
        return []
    return covered_from_counts(pd.concat(frames, ignore_index=True), min_days, window_days)
