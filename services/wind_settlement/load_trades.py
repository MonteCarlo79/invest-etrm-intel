# -*- coding: utf-8 -*-
"""Load 零碳46 trade confirmations into marketdata.wind_trades.

Usage:
    python -m services.wind_settlement.load_trades            # all files
    python -m services.wind_settlement.load_trades --create   # apply DDL first

Idempotent: rows carry a natural-key unique index; reloads use ON CONFLICT
DO NOTHING.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from sqlalchemy import create_engine, text

from services.wind_settlement.pgcopy import copy_from_csv
from services.wind_settlement.trades import parse_trades_file

ASSET = "新_悦盛昌渠#1期"
TRADES_DIR = Path("data/raw/零碳46交易数据&月度复盘/零碳46交易数据（2026年1~7月）")
DDL = Path("db/ddl/marketdata/wind_trades.sql")
SESSION_DDL = Path("db/ddl/marketdata/wind_trades_session.sql")


def _load_env() -> None:
    env = Path("config/.env")
    if env.exists():
        for line in env.read_text().splitlines():
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def _copy_rows(engine, rows: list[dict]) -> None:
    """Bulk-load via COPY (one round trip) — plain executemany INSERTs take
    ~40k round trips over the cross-Pacific link."""
    import csv
    import io

    cols = ["asset", "month", "channel", "row_no", "trade_type", "mode", "period",
            "energy_kind", "consumer_unit", "generator_unit", "volume_mwh",
            "energy_price", "energy_fee", "env_value", "all_in_price", "source_file"]
    buf = io.StringIO()
    w = csv.writer(buf)
    for r in rows:
        w.writerow(["" if r[c] is None else r[c] for c in cols])
    buf.seek(0)
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute("CREATE TEMP TABLE _wind_trades_stage (LIKE marketdata.wind_trades INCLUDING DEFAULTS) ON COMMIT DROP")
            copy_from_csv(
                cur,
                "COPY _wind_trades_stage (asset_name, delivery_month, channel, row_no, trade_type, mode, period, "
                "energy_kind, consumer_unit, generator_unit, volume_mwh, energy_price, energy_fee, "
                "env_value, all_in_price, source_file) FROM STDIN WITH (FORMAT csv)",
                buf,
            )
            cur.execute("""
                INSERT INTO marketdata.wind_trades (
                    asset_name, delivery_month, channel, row_no, trade_type, mode, period,
                    energy_kind, consumer_unit, generator_unit, volume_mwh,
                    energy_price, energy_fee, env_value, all_in_price, source_file
                )
                SELECT asset_name, delivery_month, channel, row_no, trade_type, mode, period,
                       energy_kind, consumer_unit, generator_unit, volume_mwh,
                       energy_price, energy_fee, env_value, all_in_price, source_file
                FROM _wind_trades_stage
                ON CONFLICT (source_file, row_no)
                DO NOTHING
            """)
        raw.commit()
    finally:
        raw.close()


def load_all(engine, trades_dir: Path = TRADES_DIR) -> int:
    trades_dir = Path(trades_dir)
    # a folder may carry only one channel (e.g. 跨省 only from August)
    files = sorted(
        list((trades_dir / "2.跨省成交单分月总表").glob("*.xlsx"))
        + list((trades_dir / "3.省内成交单分月总表").glob("*.xlsx"))
    )
    if not files:
        raise FileNotFoundError(f"no 成交单总表 workbooks under {trades_dir}")
    rows = []
    for f in files:
        df = parse_trades_file(f)
        rows.extend(
            {
                "asset": ASSET,
                "month": f"{r.delivery_month}-01",
                "channel": r.channel,
                "row_no": int(float(r.row_no)),
                "trade_type": r.trade_type,
                "mode": r.mode,
                "period": r.period,
                "energy_kind": r.energy_kind,
                "consumer_unit": r.consumer_unit,
                "generator_unit": r.generator_unit,
                "volume_mwh": r.volume_mwh,
                "energy_price": r.energy_price,
                "energy_fee": r.energy_fee,
                "env_value": r.env_value,
                "all_in_price": r.all_in_price,
                "source_file": r.source_file,
            }
            for r in df.itertuples()
        )
        print(f"  {f.name}: {len(df)} rows", flush=True)
    _copy_rows(engine, rows)
    return len(rows)


def load_sessions_to_db(engine, root: Path) -> int:
    """Upsert raw 省内 session summaries (Aug+ 2026) into wind_trades_session."""
    from services.wind_settlement.trades_raw import load_sessions

    summary, _ = load_sessions(root)
    sql = text("""
        INSERT INTO marketdata.wind_trades_session
            (asset_name, delivery_month, product, window_start, window_end,
             volume_mwh, energy_price, source_file)
        VALUES (:asset, :month, :product, :ws, :we, :vol, :px, :src)
        ON CONFLICT (asset_name, delivery_month, product, window_start, window_end)
        DO UPDATE SET volume_mwh = EXCLUDED.volume_mwh,
                      energy_price = EXCLUDED.energy_price,
                      source_file = EXCLUDED.source_file, loaded_at = NOW()
    """)
    rows = [{"asset": ASSET, "month": f"{r.delivery_month}-01", "product": r.product,
             "ws": f"{r.window_start[:4]}-{r.window_start[4:6]}-{r.window_start[6:]}",
             "we": f"{r.window_end[:4]}-{r.window_end[4:6]}-{r.window_end[6:]}",
             "vol": r.volume_mwh, "px": r.energy_price, "src": r.source_file}
            for r in summary.itertuples()]
    with engine.begin() as conn:
        conn.execute(sql, rows)
    return len(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--create", action="store_true", help="apply DDL before loading")
    ap.add_argument("--sessions-dir", type=Path, default=None,
                    help="成交单-原始表 root: load raw 省内 sessions into wind_trades_session")
    ap.add_argument("--dir", type=Path, default=TRADES_DIR,
                    help="folder holding 2.跨省成交单分月总表/ and 3.省内成交单分月总表/")
    args = ap.parse_args()

    _load_env()
    engine = create_engine(os.environ["PGURL"], connect_args={"connect_timeout": 10})

    if args.create:
        with engine.begin() as conn:
            for stmt in (DDL.read_text() + SESSION_DDL.read_text()).split(";"):
                if stmt.strip():
                    conn.execute(text(stmt))
        print("DDL applied")

    if args.sessions_dir:
        print(f"loaded {load_sessions_to_db(engine, args.sessions_dir)} session rows")
        return
    n = load_all(engine, args.dir)
    print(f"loaded {n} trade rows")


if __name__ == "__main__":
    main()
