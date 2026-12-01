"""Province monthly prices (元/MWh): RT history, 景融 MtM band, contract average."""
from __future__ import annotations

import pandas as pd
from sqlalchemy import text

PRICE_ZONE: dict[str, str] = {"锡盟": "蒙西"}
MIN_DAYS = 10
MIN_HOURS = 240
RT_PRICE_MIN, RT_PRICE_MAX = -1000.0, 10000.0   # 元/MWh; outside = ingest sentinel
_HIST_COLS = ["province", "month", "price", "n_days"]


def price_zone(anchor: str) -> str:
    return PRICE_ZONE.get(anchor, anchor)


def psycopg2_url(url: str) -> str:
    """Pin the psycopg2 driver: SQLAlchemy 2.1 maps plain postgresql:// to psycopg (v3),
    which the app images do not ship (spot-market v63 crashed on `import psycopg`)."""
    scheme, sep, rest = url.partition("://")
    if sep and scheme in ("postgresql", "postgres", "postgresql+psycopg"):
        return f"postgresql+psycopg2://{rest}"
    return url


def _first_of_month(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s).dt.to_period("M").dt.to_timestamp().dt.date


def monthly_rt_from_daily(rows: list[dict]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=_HIST_COLS)
    df = pd.DataFrame(rows).dropna(subset=["rt_avg"])
    df = df.groupby(["province_cn", "report_date"], as_index=False)["rt_avg"].mean()
    df["month"] = _first_of_month(df["report_date"])
    out = (df.groupby(["province_cn", "month"], as_index=False)
             .agg(price=("rt_avg", "mean"), n_days=("report_date", "nunique"))
             .rename(columns={"province_cn": "province"}))
    out["price"] = out["price"] * 1000.0
    out = out[out["n_days"] >= MIN_DAYS]
    return out[_HIST_COLS].reset_index(drop=True)


def monthly_rt_from_hourly(df: pd.DataFrame) -> pd.DataFrame:
    """Input province, datetime, rt_price (元/MWh) hourly; or pre-aggregated province, month, price, n_hours."""
    if df is None or df.empty:
        return pd.DataFrame(columns=_HIST_COLS)
    if "n_hours" in df.columns:
        out = df[["province", "month", "price", "n_hours"]].copy()
    else:
        d = df.dropna(subset=["rt_price"]).copy()
        d["month"] = _first_of_month(d["datetime"])
        out = (d.groupby(["province", "month"], as_index=False)
                 .agg(price=("rt_price", "mean"), n_hours=("rt_price", "size")))
    out = out[out["n_hours"] >= MIN_HOURS].copy()
    out["n_days"] = out["n_hours"] / 24.0
    return out[_HIST_COLS].reset_index(drop=True)


def choose_history(daily: pd.DataFrame, hourly: pd.DataFrame) -> pd.DataFrame:
    """Per province keep the source with more qualifying months (ties -> spot_daily)."""
    parts = []
    provs = set(daily["province"]) | set(hourly["province"])
    for p in sorted(provs):
        d, h = daily[daily["province"] == p], hourly[hourly["province"] == p]
        if len(h) > len(d):
            parts.append(h.assign(source="lingfeng"))
        else:
            parts.append(d.assign(source="spot_daily"))
    if not parts:
        return pd.DataFrame(columns=_HIST_COLS + ["source"])
    return pd.concat(parts, ignore_index=True)[_HIST_COLS + ["source"]]


def mtm_monthly(rows: list[dict]) -> pd.DataFrame:
    cols = ["province", "month", "base", "low", "high", "curve_date"]
    if not rows:
        return pd.DataFrame(columns=cols)
    df = pd.DataFrame(rows)
    df = df[df["product"].isin(["spot_base", "spot_m10", "spot_p10"])].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    df["curve_date"] = pd.to_datetime(df["curve_date"]).dt.date
    latest = df.groupby("province")["curve_date"].transform("max")
    df = df[df["curve_date"] == latest].copy()
    df["month"] = _first_of_month(df["delivery_date"])
    df["price"] = df["price_cny_kwh"] * 1000.0
    pv = (df.pivot_table(index=["province", "month", "curve_date"], columns="product",
                         values="price", aggfunc="mean").reset_index())
    pv = pv.rename(columns={"spot_base": "base", "spot_m10": "low", "spot_p10": "high"})
    for c in ("base", "low", "high"):
        if c not in pv:
            pv[c] = float("nan")
        pv[c] = pv[c].round(6)
    return pv[cols].sort_values(["province", "month"]).reset_index(drop=True)


def contract_monthly(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=["province", "month", "contract"])
    out = df.dropna(subset=["contract_avg_price_yuan_mwh"]).copy()
    out["month"] = _first_of_month(out["report_month"])
    out = out.rename(columns={"contract_avg_price_yuan_mwh": "contract"})
    return out[["province", "month", "contract"]].reset_index(drop=True)


# ---- thin DB loaders -------------------------------------------------------

def load_spot_daily(engine) -> list[dict]:
    df = pd.read_sql(text(
        "SELECT report_date, province_cn, rt_avg FROM public.spot_daily WHERE rt_avg IS NOT NULL"), engine)
    return df.to_dict("records")


def load_hourly_rt_monthly(engine) -> pd.DataFrame:
    df = pd.read_sql(text(
        "SELECT province, date_trunc('month', datetime)::date AS month, "
        "AVG(rt_price) AS price, COUNT(*) AS n_hours "
        "FROM marketdata.spot_prices_hourly "
        "WHERE rt_price BETWEEN :lo AND :hi "   # drops NULL and sentinel prices
        "GROUP BY province, date_trunc('month', datetime)"), engine,
        params={"lo": RT_PRICE_MIN, "hi": RT_PRICE_MAX})
    return df


def load_mtm(engine) -> list[dict]:
    df = pd.read_sql(text(
        "SELECT province, product, curve_date, delivery_date, price_cny_kwh "
        "FROM marketdata.rm_forward_curves "
        "WHERE product IN ('spot_base','spot_m10','spot_p10')"), engine)
    return df.to_dict("records")


def load_contract(engine) -> pd.DataFrame:
    return pd.read_sql(text(
        "SELECT province, report_month, contract_avg_price_yuan_mwh "
        "FROM staging.exchange_monthly_metrics WHERE contract_avg_price_yuan_mwh IS NOT NULL"), engine)
