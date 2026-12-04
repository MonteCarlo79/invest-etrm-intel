# -*- coding: utf-8 -*-
"""
run_capture_pipeline.py (refactored)

Authoritative logic (your intended model):
A) THEORETICAL:
   spot_prices_hourly(rt_price) -> perfect foresight dispatch
   -> spot_dispatch_hourly_theoretical

B) FORECAST:
   spot_prices_hourly(da_price, rt_price) -> rt forecast
   -> spot_prices_hourly_rt_forecast

C) CAPTURED:
   rt_forecast -> dispatch
   -> spot_dispatch_hourly_rt_forecast
   apply dispatch to actual rt_price -> realized profit

D) CAPTURE RATE:
   compare realized vs theoretical -> bess_capture_daily

Key upgrades:
- Correct naming: spot_dispatch_hourly_rt_forecast
- UPSERT with proper conflict keys
- Incremental by province/duration/model unless --force
- Multiple forecast models
- Daily throughput / cycle cap to represent degradation
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
from pathlib import Path
from typing import Dict, List, Tuple, Optional

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text as sql_text
from psycopg2.extras import execute_values

from services.bess_map.optimisation_engine import (  # noqa: E402
    DispatchResult,
    optimise_day,
    compute_dispatch_from_hourly_prices,
)
from services.bess_map.forecast_engine import (  # noqa: E402
    build_forecast,
    forecast_naive_da,
    forecast_ols_da_time_v1,
)


# =============================================================================
# DB / ENV
# =============================================================================
# def _read_env_file(env_path: str) -> Dict[str, str]:
#     env: Dict[str, str] = {}
#     p = Path(env_path)
#     if not p.exists():
#         raise FileNotFoundError(f".env not found: {env_path}")
#     for raw in p.read_text(encoding="utf-8", errors="ignore").splitlines():
#         s = raw.strip()
#         if not s or s.startswith("#") or "=" not in s:
#             continue
#         k, v = s.split("=", 1)
#         env[k.strip()] = v.strip().strip('"').strip("'")
#     return env

def _read_env_file(env_path: Optional[str]) -> Dict[str, str]:
    # "none" / "" / None => don't read a file
    if not env_path or str(env_path).strip().lower() in {"none", "null", "nil"}:
        return {}

    p = Path(env_path)
    if not p.exists():
        raise FileNotFoundError(f".env not found: {env_path}")

    env: Dict[str, str] = {}
    for raw in p.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")
    return env
# def make_engine_from_env(env_path: str):
#     env = _read_env_file(env_path)

#     url = (
#         env.get("DATABASE_URL")
#         or env.get("PGURL")
#         or env.get("DB_URL")
#         or env.get("DB_URI")
#         or env.get("PG_URI")
#     )

#     if url:
#         if url.startswith("postgres://"):
#             url = "postgresql://" + url[len("postgres://"):]
#         if url.startswith("postgresql://") and not url.startswith("postgresql+psycopg2://"):
#             url = "postgresql+psycopg2://" + url[len("postgresql://"):]
#         return create_engine(url, pool_pre_ping=True)

#     host = env.get("PGHOST") or env.get("DB_HOST") or "localhost"
#     port = env.get("PGPORT") or env.get("DB_PORT") or "5432"
#     user = env.get("PGUSER") or env.get("DB_USER") or "postgres"
#     password = env.get("PGPASSWORD") or env.get("DB_PASSWORD") or ""
#     dbname = env.get("PGDATABASE") or env.get("DB_NAME") or "marketdata"

#     from urllib.parse import quote_plus
#     pwd = quote_plus(password) if password else ""
#     auth = f"{user}:{pwd}" if pwd else user
#     return create_engine(f"postgresql+psycopg2://{auth}@{host}:{port}/{dbname}", pool_pre_ping=True)

def make_engine_from_env(env_path: Optional[str]):
    file_env = _read_env_file(env_path)

    # Prefer values from file, but fall back to real environment (ECS)
    def get(k: str) -> Optional[str]:
        return file_env.get(k) or os.getenv(k)

    url = (
        get("DATABASE_URL")
        or get("PGURL")
        or get("DB_URL")
        or get("DB_URI")
        or get("PG_URI")
    )

    if url:
        if url.startswith("postgres://"):
            url = "postgresql://" + url[len("postgres://"):]
        if url.startswith("postgresql://") and not url.startswith("postgresql+psycopg2://"):
            url = "postgresql+psycopg2://" + url[len("postgresql://"):]
        return create_engine(url, pool_pre_ping=True)

    host = get("PGHOST") or get("DB_HOST") or "localhost"
    port = get("PGPORT") or get("DB_PORT") or "5432"
    user = get("PGUSER") or get("DB_USER") or "postgres"
    password = get("PGPASSWORD") or get("DB_PASSWORD") or ""
    dbname = get("PGDATABASE") or get("DB_NAME") or "marketdata"

    from urllib.parse import quote_plus
    pwd = quote_plus(password) if password else ""
    auth = f"{user}:{pwd}" if pwd else user
    return create_engine(f"postgresql+psycopg2://{auth}@{host}:{port}/{dbname}", pool_pre_ping=True)

def _execute_values(conn, sql: str, rows: List[Tuple], page_size: int = 5000):
    raw = conn.connection
    with raw.cursor() as cur:
        execute_values(cur, sql, rows, page_size=page_size)
    raw.commit()


# =============================================================================
# Tables (DDL)
# =============================================================================
def ensure_tables(engine, schema: str):
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {schema}.spot_prices_hourly_rt_forecast (
        province TEXT NOT NULL,
        datetime TIMESTAMP WITHOUT TIME ZONE NOT NULL,
        model TEXT NOT NULL,
        rt_pred DOUBLE PRECISION,
        updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
        PRIMARY KEY (province, datetime, model)
    );

    -- CAPTURED dispatch (based on rt forecast)
    CREATE TABLE IF NOT EXISTS {schema}.spot_dispatch_hourly_rt_forecast (
        province TEXT NOT NULL,
        datetime TIMESTAMP WITHOUT TIME ZONE NOT NULL,
        model TEXT NOT NULL,
        duration_h DOUBLE PRECISION NOT NULL,
        power_mw DOUBLE PRECISION NOT NULL,
        roundtrip_eff DOUBLE PRECISION NOT NULL,
        charge_mw DOUBLE PRECISION,
        discharge_mw DOUBLE PRECISION,
        dispatch_grid_mw DOUBLE PRECISION,
        soc_mwh DOUBLE PRECISION,
        solver_status TEXT,
        updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
        PRIMARY KEY (province, datetime, model, duration_h, power_mw, roundtrip_eff)
    );

    -- THEORETICAL dispatch (perfect foresight on actual rt_price)
    CREATE TABLE IF NOT EXISTS {schema}.spot_dispatch_hourly_theoretical (
        province TEXT NOT NULL,
        datetime TIMESTAMP WITHOUT TIME ZONE NOT NULL,
        duration_h DOUBLE PRECISION NOT NULL,
        power_mw DOUBLE PRECISION NOT NULL,
        roundtrip_eff DOUBLE PRECISION NOT NULL,
        charge_mw DOUBLE PRECISION,
        discharge_mw DOUBLE PRECISION,
        dispatch_grid_mw DOUBLE PRECISION,
        soc_mwh DOUBLE PRECISION,
        solver_status TEXT,
        updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
        PRIMARY KEY (province, datetime, duration_h, power_mw, roundtrip_eff)
    );

    CREATE TABLE IF NOT EXISTS {schema}.bess_capture_daily (
        province TEXT NOT NULL,
        date DATE NOT NULL,
        model TEXT NOT NULL,
        duration_h DOUBLE PRECISION NOT NULL,
        power_mw DOUBLE PRECISION NOT NULL,
        roundtrip_eff DOUBLE PRECISION NOT NULL,
        realized_profit DOUBLE PRECISION,
        realized_profit_per_mwh_day DOUBLE PRECISION,
        theoretical_profit DOUBLE PRECISION,
        theoretical_profit_per_mwh_day DOUBLE PRECISION,
        capture_rate DOUBLE PRECISION,
        capturable_profit_per_mwh_day DOUBLE PRECISION,
        created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
        PRIMARY KEY (province, date, model, duration_h, power_mw, roundtrip_eff)
    );
    """
    with engine.begin() as conn:
        conn.execute(sql_text(ddl))


# =============================================================================
# Fetching
# =============================================================================
def fetch_provinces(engine, schema: str) -> List[str]:
    sql = f"SELECT DISTINCT province FROM {schema}.spot_prices_hourly ORDER BY 1"
    return pd.read_sql(sql_text(sql), engine)["province"].dropna().astype(str).tolist()


def fetch_hourly_prices(engine, schema: str, province: str) -> pd.DataFrame:
    sql = f"""
        SELECT datetime, rt_price, da_price
        FROM {schema}.spot_prices_hourly
        WHERE province = :p
        ORDER BY datetime
    """
    df = pd.read_sql(sql_text(sql), engine, params={"p": province})
    if df.empty:
        return df
    df["datetime"] = pd.to_datetime(df["datetime"])
    df = df.drop_duplicates(subset=["datetime"]).sort_values("datetime").set_index("datetime")
    df["rt_price"] = pd.to_numeric(df["rt_price"], errors="coerce")
    df["da_price"] = pd.to_numeric(df["da_price"], errors="coerce")
    # No DA fallback for missing RT (removed 2026-12-04, owner): it silently turned whole
    # months of missing RT into DA-based "RT capture" (云南 2026-11, 湖南, 福建, 江苏…) and no
    # province is DA-only settled. Days without a full RT series are skipped by the LP.
    # A 0 RT is a real price (东北 floor is 0) — placeholder zeros are nulled at ingest.
    return df


def realized_by_day(cap_dispatch: pd.DataFrame, rt_actual: pd.Series, hours: int = 24) -> pd.Series:
    """Daily realized profit (¥) of a forecast dispatch valued at actual RT — only for days with a
    complete RT series. A partial day would sum a few hours against a skipped theoretical and
    distort Σrealized/Σtheoretical (2026-12-04)."""
    if cap_dispatch.empty:
        return pd.Series(dtype=float)
    rt = rt_actual.dropna()
    full = rt.groupby(rt.index.date).count()
    full_days = set(full[full >= hours].index)
    aligned = cap_dispatch.join(rt.rename("rt_actual"), how="inner").dropna()
    # rt_actual is in ¥/MWh; energy per hour = dispatch_grid_mw MWh → profit in ¥.
    aligned["pnl"] = aligned["rt_actual"] * aligned["dispatch_grid_mw"]
    by_day = aligned["pnl"].groupby(aligned.index.date).sum()
    return by_day[[d in full_days for d in by_day.index]]


def fetch_fundamentals(engine, schema: str, province: str) -> pd.DataFrame:
    """Fetch D-1 fundamentals for ols_fundamentals_v1. Returns empty DataFrame if table/data absent."""
    try:
        sql = f"""
            SELECT datetime, bidding_space_d1_mw, load_d1_mw, renewable_d1_mw
            FROM {schema}.spot_fundamentals_hourly
            WHERE province = :p
            ORDER BY datetime
        """
        df = pd.read_sql(sql_text(sql), engine, params={"p": province})
        if df.empty:
            return df
        df["datetime"] = pd.to_datetime(df["datetime"])
        df = df.drop_duplicates(subset=["datetime"]).sort_values("datetime").set_index("datetime")
        for c in ["bidding_space_d1_mw", "load_d1_mw", "renewable_d1_mw"]:
            df[c] = pd.to_numeric(df[c], errors="coerce")
        return df
    except Exception as e:
        print(f"[WARN] fetch_fundamentals failed for {province}: {e}")
        return pd.DataFrame()


def get_last_capture_day(engine, schema: str, province: str, model: str, duration_h: float, power_mw: float, rte: float) -> Optional[dt.date]:
    # NaN-realized rows (forecast hole days) must NOT count as done — otherwise
    # they fossilize: the cron writes them once and never recomputes (2026-10-05
    # 山西/海南 incident, 700+ fossilized days nationwide). Excluding them makes
    # the next run recompute from the first NaN day onward.
    sql = f"""
        SELECT MAX(date) AS max_date
        FROM {schema}.bess_capture_daily
        WHERE province=:p AND model=:m AND duration_h=:d AND power_mw=:pw AND roundtrip_eff=:rte
          AND realized_profit_per_mwh_day IS NOT NULL
          AND realized_profit_per_mwh_day::text != 'NaN'
    """
    with engine.connect() as conn:
        r = conn.execute(sql_text(sql), {"p": province, "m": model, "d": duration_h, "pw": power_mw, "rte": rte}).fetchone()
    return r[0]


# _design_matrix, forecast_naive_da, forecast_ols_da_time_v1, and build_forecast
# are imported from services.bess_map.forecast_engine above.

# DispatchResult, optimise_day, and compute_dispatch_from_hourly_prices are
# imported from services.bess_map.optimisation_engine above.

def get_last_theoretical_ts(conn, province: str, duration_h: float, power_mw: float, roundtrip_eff: float):
    """ Get last theoretical datetime from spot_dispatch_hourly_theoretical """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT MAX(datetime) 
            FROM marketdata.spot_dispatch_hourly_theoretical
            WHERE province = %s
            AND duration_h = %s
            AND power_mw = %s
            AND roundtrip_eff = %s;
        """, (province, duration_h, power_mw, roundtrip_eff))
        return cur.fetchone()[0]




# =============================================================================
# Upserts
# =============================================================================
def upsert_rt_forecast(engine, schema: str, province: str, model: str, rt_pred: pd.Series):
    if rt_pred.empty:
        return
    df = rt_pred.to_frame("rt_pred").copy()
    df["province"] = province
    df["model"] = model
    df = df.reset_index().rename(columns={"index": "datetime"})
    if "datetime" not in df.columns:
        # if index had a name, reset_index uses that name
        df = df.rename(columns={df.columns[0]: "datetime"})
    df["datetime"] = pd.to_datetime(df["datetime"])
    df["rt_pred"] = pd.to_numeric(df["rt_pred"], errors="coerce")

    rows = list(df[["province", "datetime", "model", "rt_pred"]].itertuples(index=False, name=None))
    sql = f"""
        INSERT INTO {schema}.spot_prices_hourly_rt_forecast
          (province, datetime, model, rt_pred)
        VALUES %s
        ON CONFLICT (province, datetime, model)
        DO UPDATE SET
          rt_pred = EXCLUDED.rt_pred,
          updated_at = NOW()
    """
    with engine.begin() as conn:
        _execute_values(conn, sql, rows)


def upsert_dispatch_rt_forecast(engine, schema: str, province: str, model: str, duration_h: float, power_mw: float, rte: float, dispatch: pd.DataFrame):
    if dispatch.empty:
        return
    df = dispatch.reset_index().copy()
    df["province"] = province
    df["model"] = model
    df["duration_h"] = float(duration_h)
    df["power_mw"] = float(power_mw)
    df["roundtrip_eff"] = float(rte)

    for c in ["charge_mw", "discharge_mw", "dispatch_grid_mw", "soc_mwh"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    rows = list(df[[
        "province", "datetime", "model", "duration_h", "power_mw", "roundtrip_eff",
        "charge_mw", "discharge_mw", "dispatch_grid_mw", "soc_mwh", "solver_status"
    ]].itertuples(index=False, name=None))

    sql = f"""
        INSERT INTO {schema}.spot_dispatch_hourly_rt_forecast
          (province, datetime, model, duration_h, power_mw, roundtrip_eff,
           charge_mw, discharge_mw, dispatch_grid_mw, soc_mwh, solver_status)
        VALUES %s
        ON CONFLICT (province, datetime, model, duration_h, power_mw, roundtrip_eff)
        DO UPDATE SET
          charge_mw = EXCLUDED.charge_mw,
          discharge_mw = EXCLUDED.discharge_mw,
          dispatch_grid_mw = EXCLUDED.dispatch_grid_mw,
          soc_mwh = EXCLUDED.soc_mwh,
          solver_status = EXCLUDED.solver_status,
          updated_at = NOW()
    """
    with engine.begin() as conn:
        _execute_values(conn, sql, rows)


def upsert_dispatch_theoretical(engine, schema: str, province: str, duration_h: float, power_mw: float, rte: float, dispatch: pd.DataFrame):
    if dispatch.empty:
        return
    df = dispatch.reset_index().copy()
    df["province"] = province
    df["duration_h"] = float(duration_h)
    df["power_mw"] = float(power_mw)
    df["roundtrip_eff"] = float(rte)

    for c in ["charge_mw", "discharge_mw", "dispatch_grid_mw", "soc_mwh"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    rows = list(df[[
        "province", "datetime", "duration_h", "power_mw", "roundtrip_eff",
        "charge_mw", "discharge_mw", "dispatch_grid_mw", "soc_mwh", "solver_status"
    ]].itertuples(index=False, name=None))

    sql = f"""
        INSERT INTO {schema}.spot_dispatch_hourly_theoretical
          (province, datetime, duration_h, power_mw, roundtrip_eff,
           charge_mw, discharge_mw, dispatch_grid_mw, soc_mwh, solver_status)
        VALUES %s
        ON CONFLICT (province, datetime, duration_h, power_mw, roundtrip_eff)
        DO UPDATE SET
          charge_mw = EXCLUDED.charge_mw,
          discharge_mw = EXCLUDED.discharge_mw,
          dispatch_grid_mw = EXCLUDED.dispatch_grid_mw,
          soc_mwh = EXCLUDED.soc_mwh,
          solver_status = EXCLUDED.solver_status,
          updated_at = NOW()
    """
    with engine.begin() as conn:
        _execute_values(conn, sql, rows)


def upsert_capture_daily(
    engine,
    schema: str,
    province: str,
    model: str,
    duration_h: float,
    power_mw: float,
    rte: float,
    realized_profit_by_day: pd.Series,
    theoretical_profit_by_day: pd.Series
):
    if theoretical_profit_by_day.empty and realized_profit_by_day.empty:
        return

    e_cap = float(power_mw * duration_h)

    # Union index: a realized-only recompute (theoretical branch skipped as
    # up-to-date) must still upsert its days — driving off the theoretical
    # index alone silently discarded them (安徽 2026-10-05/07/10 fossil NaN,
    # healed only via --force --force-theoretical).
    idx = theoretical_profit_by_day.index.union(realized_profit_by_day.index)
    t = theoretical_profit_by_day.reindex(idx)
    r = realized_profit_by_day.reindex(idx)

    df = pd.DataFrame({
        "date": pd.to_datetime(idx).date,
        "theoretical_profit": pd.to_numeric(t.values, errors="coerce"),
        "realized_profit": pd.to_numeric(r.values, errors="coerce"),
    })

    df["province"] = province
    df["model"] = model
    df["duration_h"] = float(duration_h)
    df["power_mw"] = float(power_mw)
    df["roundtrip_eff"] = float(rte)

    df["theoretical_profit_per_mwh_day"] = df["theoretical_profit"] / e_cap
    df["realized_profit_per_mwh_day"] = df["realized_profit"] / e_cap

    denom = df["theoretical_profit_per_mwh_day"].replace({0.0: np.nan})
    df["capture_rate"] = df["realized_profit_per_mwh_day"] / denom
    df["capturable_profit_per_mwh_day"] = df["realized_profit_per_mwh_day"]

    for c in ["capture_rate", "theoretical_profit_per_mwh_day", "realized_profit_per_mwh_day", "capturable_profit_per_mwh_day"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").replace([np.inf, -np.inf], np.nan)
        df[c] = df[c].where(df[c].notna(), other=None)  # write NULL not NaN float to DB

    rows = list(df[[
        "province", "date", "model", "duration_h", "power_mw", "roundtrip_eff",
        "realized_profit", "realized_profit_per_mwh_day",
        "theoretical_profit", "theoretical_profit_per_mwh_day",
        "capture_rate", "capturable_profit_per_mwh_day"
    ]].itertuples(index=False, name=None))

    # Overwrite only what this run recomputed — a branch that was skipped
    # (e.g. theoretical up-to-date) has NULLs in the frame; writing them on
    # conflict would erase good values. capture_rate needs both sides.
    set_clauses = []
    if not realized_profit_by_day.empty:
        set_clauses += [
            "realized_profit = EXCLUDED.realized_profit",
            "realized_profit_per_mwh_day = EXCLUDED.realized_profit_per_mwh_day",
            "capturable_profit_per_mwh_day = EXCLUDED.capturable_profit_per_mwh_day",
        ]
    if not theoretical_profit_by_day.empty:
        set_clauses += [
            "theoretical_profit = EXCLUDED.theoretical_profit",
            "theoretical_profit_per_mwh_day = EXCLUDED.theoretical_profit_per_mwh_day",
        ]
    if not realized_profit_by_day.empty and not theoretical_profit_by_day.empty:
        set_clauses.append("capture_rate = EXCLUDED.capture_rate")
    set_clauses.append("updated_at = NOW()")

    sql = f"""
        INSERT INTO {schema}.bess_capture_daily
          (province, date, model, duration_h, power_mw, roundtrip_eff,
           realized_profit, realized_profit_per_mwh_day,
           theoretical_profit, theoretical_profit_per_mwh_day,
           capture_rate, capturable_profit_per_mwh_day)
        VALUES %s
        ON CONFLICT (province, date, model, duration_h, power_mw, roundtrip_eff)
        DO UPDATE SET
          {", ".join(set_clauses)}
    """
    with engine.begin() as conn:
        _execute_values(conn, sql, rows)


# =============================================================================
# Main
# =============================================================================
def main():
    ap = argparse.ArgumentParser()
    # ap.add_argument("--env", required=True, help="Path to .env with PGURL / DB creds")
    ap.add_argument("--env", default=None, help='Path to .env (optional). Use "--env none" to skip file and read from process env only.')
    
    ap.add_argument("--schema", default="marketdata")
    ap.add_argument("--duration-h", type=float, required=True)
    ap.add_argument("--power-mw", type=float, default=1.0)
    ap.add_argument("--roundtrip-eff", type=float, default=0.85)
    ap.add_argument("--model", default="ols_fundamentals_v1",
                    help="naive_da | ols_da_time_v1 | naive_rt_lag1 | naive_rt_lag7 | ols_rt_time_v1 | ols_fundamentals_v1")
    ap.add_argument("--province", default=None)
    ap.add_argument("--min-train-days", type=int, default=7)
    ap.add_argument("--lookback-days", type=int, default=60)
    ap.add_argument("--force", action="store_true", help="Recompute even if capture exists")
    ap.add_argument(
        "--force-theoretical",
        action="store_true",
        help="Force recompute of theoretical dispatch only"
    )
    ap.add_argument("--max-throughput-mwh", type=float, default=None, help="Daily discharge energy cap (MWh)")
    ap.add_argument("--max-cycles-per-day", type=float, default=None, help="Daily cycle cap (EFC/day)")
    ap.add_argument("--province-list", default=None,
                    help="Comma separated list of provinces to run")
    ap.add_argument("--with-quantiles", action=argparse.BooleanOptionalAction, default=True,
                    help="Also compute residual-quantile bands (ols_rt_time_v1 only)")



    args = ap.parse_args()

    # engine = make_engine_from_env(args.env)
    engine = make_engine_from_env(args.env if args.env else None)
    ensure_tables(engine, args.schema)

    if args.province_list:
        provinces = [p.strip() for p in args.province_list.split(",") if p.strip()]
    elif args.province:
        provinces = [args.province]
    else:
        provinces = fetch_provinces(engine, args.schema)

    if not provinces:
        raise RuntimeError(f"No provinces found in {args.schema}.spot_prices_hourly")

    for p in provinces:
        hourly = fetch_hourly_prices(engine, args.schema, p)
        if hourly.empty:
            print(f"[SKIP] {p}: no hourly prices")
            continue

        # Join D-1 fundamentals when using fundamentals model
        if args.model == "ols_fundamentals_v1":
            fund = fetch_fundamentals(engine, args.schema, p)
            if not fund.empty:
                if hasattr(fund.index, "tz") and fund.index.tz is not None:
                    fund = fund.copy()
                    fund.index = fund.index.tz_localize(None)
                hourly = hourly.join(fund[["bidding_space_d1_mw", "load_d1_mw", "renewable_d1_mw"]], how="left")
            else:
                print(f"[WARN] {p}: no fundamentals data — ols_fundamentals_v1 will fall back to ols_rt_time_v1")

        # incremental trim (based on capture table)
        last_day = get_last_capture_day(
            engine,
            args.schema,
            p,
            args.model,
            args.duration_h,
            args.power_mw,
            args.roundtrip_eff,
        )
        

        if last_day is not None and not args.force:
            cutoff = pd.Timestamp(last_day) + pd.Timedelta(days=1)
            hourly_new = hourly.loc[hourly.index >= cutoff]
            if hourly_new.empty:
                print(f"[SKIP] {p}: capture already up to date for duration={args.duration_h} model={args.model}")
                continue
            hourly = hourly_new

        hourly_full = hourly.copy()


        # ==========================
        # THEORETICAL INCREMENTAL
        # ==========================
        last_theo_sql = f"""
        SELECT MAX(datetime)
        FROM {args.schema}.spot_dispatch_hourly_theoretical
        WHERE province=:p
          AND duration_h=:d
          AND power_mw=:pw
          AND roundtrip_eff=:rte
        """
        
        with engine.connect() as conn:
            last_theo = conn.execute(
                sql_text(last_theo_sql),
                {"p": p, "d": args.duration_h, "pw": args.power_mw, "rte": args.roundtrip_eff}
            ).scalar()
        
        hourly_theo = hourly_full
        
        if last_theo and not args.force_theoretical:
            hourly_theo = hourly_full.loc[hourly_full.index > pd.Timestamp(last_theo)]
        
        if hourly_theo.empty and not args.force_theoretical:
            print(f"[SKIP] {p}: theoretical already up to date for duration={args.duration_h}")
            theo_dispatch = pd.DataFrame()
            theo_profit_by_day = pd.Series(dtype=float)
        else:
            theo_dispatch, theo_profit_by_day = compute_dispatch_from_hourly_prices(
                hourly_prices=hourly_theo["rt_price"],
                power_mw=args.power_mw,
                duration_h=args.duration_h,
                roundtrip_eff=args.roundtrip_eff,
                max_throughput_mwh=args.max_throughput_mwh,
                max_cycles_per_day=args.max_cycles_per_day,
            )
            # Prices are stored in ¥/MWh; LP returns profit in ¥/MWh × MWh = ¥.
            # No unit conversion needed.
        
            upsert_dispatch_theoretical(
                engine,
                args.schema,
                p,
                args.duration_h,
                args.power_mw,
                args.roundtrip_eff,
                theo_dispatch
            )
        

        # ---------------- FORECAST ----------------
        rt_pred = build_forecast(hourly, model=args.model, min_train_days=args.min_train_days, lookback_days=args.lookback_days)
        rt_pred = rt_pred.dropna().sort_index()
        upsert_rt_forecast(engine, args.schema, p, args.model, rt_pred)

        # ---------------- QUANTILE BANDS (probabilistic layer) ----------------
        # Residual-quantile bands on the default backbone; reuses the same
        # walk-forward model, so residuals are honest out-of-sample errors.
        if args.with_quantiles and args.model == "ols_rt_time_v1":
            from services.bess_map.quantile_forecast import (
                QUANTILE_MODEL, compute_bands,
                ensure_table as qf_ensure_table, upsert_bands,
            )
            qf_ensure_table(engine, args.schema)
            bands = compute_bands(
                hourly_full, model=args.model,
                min_train_days=args.min_train_days,
                lookback_days=args.lookback_days,
            )
            n_q = upsert_bands(engine, args.schema, p, QUANTILE_MODEL, bands)
            print(f"[OK] {p} | quantile bands rows={n_q}")

        # ---------------- CAPTURED DISPATCH (on forecast) ----------------
        cap_dispatch, _cap_profit_forecast = compute_dispatch_from_hourly_prices(
            hourly_prices=rt_pred,
            power_mw=args.power_mw,
            duration_h=args.duration_h,
            roundtrip_eff=args.roundtrip_eff,
            max_throughput_mwh=args.max_throughput_mwh,
            max_cycles_per_day=args.max_cycles_per_day,
        )
        upsert_dispatch_rt_forecast(engine, args.schema, p, args.model, args.duration_h, args.power_mw, args.roundtrip_eff, cap_dispatch)

        # realized profit: apply captured dispatch to actual RT (complete RT days only)
        realized_profit_by_day = realized_by_day(cap_dispatch, hourly["rt_price"])

        # ---------------- CAPTURE DAILY ----------------
        upsert_capture_daily(
            engine, args.schema, p, args.model, args.duration_h, args.power_mw, args.roundtrip_eff,
            realized_profit_by_day=realized_profit_by_day,
            theoretical_profit_by_day=theo_profit_by_day,
        )

        print(
            f"[OK] {p} | duration={args.duration_h}h | model={args.model} "
            f"| days(theo)={len(theo_profit_by_day)} days(real)={len(realized_profit_by_day)} "
            f"| pred_hours={len(rt_pred)} cap_dispatch_hours={len(cap_dispatch)}"
        )

    print("[DONE] run_capture_pipeline finished.")


if __name__ == "__main__":
    main()
