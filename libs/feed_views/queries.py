"""Read-side queries for the lane data feeds, shared by asset-risk and the Trader app
(design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md).

Rules: bound parameters only, dates bound as sqlalchemy.Date (works on Postgres and on the SQLite test
engine), trading_day normalised to datetime.date, and a missing table (the feeds create theirs on the
first load) reads as no data instead of raising. Missing days are reported as gaps, never as zeros."""
from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
from sqlalchemy import Date, bindparam, text
from sqlalchemy.exc import DBAPIError

from services.thermal_agency.payload import PLANT, RATINGS, TABLES

BINZHOU = "binzhou"
_SS = "marketdata.shandong_storage_"
_BINZHOU_TABLES = {"bid": "bid_daily", "da": "da_clear_96", "id_plan": "id_plan_96", "fm": "freq_clear_h"}
_DA_COLS = ["component", "slot", "time_label", "mw", "mwh", "price"]
_ID_COLS = ["minute_of_day", "time_label", "plan_mw"]
_FM_COLS = ["market", "component", "hour", "won", "price"]
_BID_COLS = ["mode", "charge", "discharge", "efficiency", "freq_price", "status_24h"]


def _read(engine, sql: str, params: dict, columns: list[str]) -> pd.DataFrame:
    stmt = text(sql).bindparams(*[bindparam(k, type_=Date) for k, v in params.items() if isinstance(v, date)])
    try:
        with engine.connect() as c:
            return pd.read_sql(stmt, c, params=params)
    except (DBAPIError, pd.errors.DatabaseError):  # pandas re-raises driver errors as its own DatabaseError
        return pd.DataFrame(columns=columns)


def _days(engine, table: str, key_col: str, key: str, start: date, end: date, day_col: str = "trading_day") -> set:
    df = _read(engine, f"SELECT DISTINCT {day_col} AS d FROM {table} WHERE {key_col} = :k "
                       f"AND {day_col} BETWEEN :s AND :e", {"k": key, "s": start, "e": end}, ["d"])
    return set(pd.to_datetime(df["d"]).dt.date) if len(df) else set()


def _calendar(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def binzhou_coverage(engine, start: date, end: date) -> pd.DataFrame:
    have = {name: _days(engine, _SS + t, "asset_code", BINZHOU, start, end) for name, t in _BINZHOU_TABLES.items()}
    days = _calendar(start, end)
    return pd.DataFrame({"trading_day": days, **{name: [d in have[name] for d in days] for name in have}})


def binzhou_day(engine, day: date) -> dict:
    p = {"k": BINZHOU, "d": day}
    where = "WHERE asset_code = :k AND trading_day = :d"
    bid = _read(engine, f"SELECT {', '.join(_BID_COLS)} FROM {_SS}bid_daily {where}", p, _BID_COLS)
    return {
        "bid": bid.iloc[0].where(bid.iloc[0].notna(), None).to_dict() if len(bid) else None,
        "da": _read(engine, f"SELECT {', '.join(_DA_COLS)} FROM {_SS}da_clear_96 {where} ORDER BY component, slot",
                    p, _DA_COLS),
        "id_plan": _read(engine, f"SELECT {', '.join(_ID_COLS)} FROM {_SS}id_plan_96 {where} ORDER BY minute_of_day",
                         p, _ID_COLS),
        "fm": _read(engine, f"SELECT {', '.join(_FM_COLS)} FROM {_SS}freq_clear_h {where} "
                            "ORDER BY market, component, hour", p, _FM_COLS),
    }


def latest_day(coverage: pd.DataFrame) -> date | None:
    flags = [c for c in coverage.columns if coverage[c].dtype == bool]
    hit = coverage[coverage[flags].any(axis=1)] if flags else coverage.iloc[0:0]
    return max(hit["trading_day"]) if len(hit) else None


def missing_days(coverage: pd.DataFrame, cols: list[str]) -> list[date]:
    return [d for d, ok in zip(coverage["trading_day"], coverage[cols].all(axis=1)) if not ok]


def bid_summary(bid: dict | None) -> str:
    if bid is None:
        return "无申报记录"  # no captured bid row: a gap, not proof that no bid was made
    mode = bid.get("mode")
    if mode == "energy":
        if bid.get("charge") is None or bid.get("discharge") is None:
            return "电能量：仅截图申报，无价格"
        s = f"电能量：充电 {bid['charge']:g} / 放电 {bid['discharge']:g} ¥/MWh"
        return s + (f"，效率 {bid['efficiency']:g}%" if bid.get("efficiency") is not None else "")
    if mode == "fm":
        return "调频：仅截图申报，无价格" if bid.get("freq_price") is None else f"调频：报价 {bid['freq_price']:g}"
    return "已申报（未识别模式）"


def weiqiao_coverage(engine, start: date, end: date) -> pd.DataFrame:
    def unit_days(ds: str, day_col: str) -> set:
        df = _read(engine, f"SELECT DISTINCT unit, {day_col} AS d FROM marketdata.{TABLES[ds]} "
                           f"WHERE plant_code = :k AND {day_col} BETWEEN :s AND :e",
                   {"k": PLANT, "s": start, "e": end}, ["unit", "d"])
        return set(zip(df["unit"], pd.to_datetime(df["d"]).dt.date)) if len(df) else set()
    bids, clear = unit_days("bids", "run_day"), unit_days("clear", "trading_day")
    rows = [{"trading_day": d, "unit": u, "bid": (u, d) in bids, "clear": (u, d) in clear}
            for d in _calendar(start, end) for u in RATINGS]
    return pd.DataFrame(rows, columns=["trading_day", "unit", "bid", "clear"])


def weiqiao_day(engine, day: date) -> dict:
    p = {"k": PLANT, "d": day}
    bid_cols = ["unit", "segment", "mw", "price", "version"]
    clear_cols = ["unit", "slot", "time_label", "mw", "mwh", "price", "label", "on_off"]
    return {
        "bids": _read(engine, f"SELECT {', '.join(bid_cols)} FROM marketdata.{TABLES['bids']} "
                              "WHERE plant_code = :k AND run_day = :d ORDER BY unit, segment", p, bid_cols),
        "clear": _read(engine, f"SELECT {', '.join(clear_cols)} FROM marketdata.{TABLES['clear']} "
                               "WHERE plant_code = :k AND trading_day = :d ORDER BY unit, slot", p, clear_cols),
    }
