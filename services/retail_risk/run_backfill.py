# services/retail_risk/run_backfill.py
"""Retail-risk backfill orchestrator.

Usage:
  python services/retail_risk/run_backfill.py --root data/trading \
      --province 冀南 浙江 山东 安徽 广东 福建 上海 江苏 [--kinds trades invoices mtm benchmarks contracts] [--dry-run]

--dry-run parses everything and prints per-file/per-frame counts, writes nothing.
Live run requires the Task-1 migration applied (user-confirmed).
"""
from __future__ import annotations

import argparse
import datetime
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

import pandas as pd
from sqlalchemy import text

from services.retail_risk import loader, schemas
from services.retail_risk.parsers import (
    INVOICE_GLOBS, LOAD_PARSERS, TRADES_PARSERS,
    benchmark_infohub, benchmark_review, contracts_crm, mtm_workbook, trades_shandong,
)


def trades_to_volumes(trades: pd.DataFrame, load: pd.DataFrame | None = None) -> pd.DataFrame:
    """Hour-level trades -> VOLUMES_COLS. VWAP-merges same (date, hour, channel)
    rows (绿电 folds into its tenor channel). Load attaches nominated/settled.
    `estimated` is True when any contributing row was spread from daily data
    (source_term marked ' (est)', spec D5)."""
    if trades.empty:
        return pd.DataFrame(columns=schemas.VOLUMES_COLS)
    df = trades.copy()
    # sells (日滚动卖出, 月度竞价 sell-backs, net-sell 滚撮 days) net against buys
    sign = df["direction"].map({"sell": -1.0}).fillna(1.0)
    df["volume_mwh"] = df["volume_mwh"] * sign
    df["pv"] = df["volume_mwh"] * df["price_cny_mwh"].fillna(0)
    df["est"] = df["source_term"].fillna("").str.contains(r"\(est\)")
    g = df.groupby(["delivery_date", "hour", "channel"], as_index=False)
    out = g.agg(volume_mwh=("volume_mwh", "sum"), pv=("pv", "sum"), estimated=("est", "max"))
    out["vwap_cny_mwh"] = (out["pv"] / out["volume_mwh"].replace(0, float("nan"))).round(4)
    out["nominated_mwh"] = None
    out["settled_mwh"] = None
    if load is not None and not load.empty:
        out = out.merge(load, on=["delivery_date", "hour"], how="left",
                        suffixes=("", "_ld"))
        for c in ("nominated_mwh", "settled_mwh"):
            out[c] = out[c + "_ld"].combine_first(out[c])
            out = out.drop(columns=[c + "_ld"])
    return out.drop(columns=["pv"])[schemas.VOLUMES_COLS]


def _shandong_shapes(root: Path) -> pd.DataFrame:
    """Day-level actual hourly shapes from 日用电曲线 (not the MTM workbook —
    its 分月分时比例 sheet is a per-customer pivot, not a province shape)."""
    return trades_shandong.day_shapes_from_curves(root)


def review_benchmarks(root: Path, provinces) -> list[pd.DataFrame]:
    """2026 benchmarks: 山东 披露月报, 浙江 复盘 clearing prices (later deck wins),
    冀南 复盘 hourly 全网 prices weighted by our own hourly buys."""
    out: list[pd.DataFrame] = []
    if "山东" in provinces:
        out += [benchmark_review.parse_shandong_disclosure(f)
                for f in benchmark_review.shandong_disclosure_files(root)]
    if "浙江" in provinces:
        zj = [benchmark_review.parse_zhejiang_review(f)
              for f in benchmark_review.zhejiang_review_files(root)]
        zj = [f for f in zj if not f.empty]
        if zj:
            out.append(pd.concat(zj, ignore_index=True)
                       .drop_duplicates(["province", "channel", "month"], keep="last"))
    if "冀南" in provinces:
        hourly = [benchmark_review.parse_jinan_review_hourly(f)
                  for f in benchmark_review.jinan_review_files(root)]
        hourly = [h for h in hourly if not h.empty]
        if hourly:
            h = pd.concat(hourly, ignore_index=True).drop_duplicates(
                ["channel", "month", "hour"], keep="last")
            out.append(benchmark_review.benchmark_from_hourly(h, TRADES_PARSERS["冀南"](root)))
    return out


def run(root, provinces, kinds, dry_run: bool, echo=print) -> dict:
    root = Path(root)
    summary: dict = {}
    engine = None if dry_run else loader.get_engine()

    for province in provinces:
        summary[province] = {}
        if "trades" in kinds and province in TRADES_PARSERS:
            if province == "山东":
                trades = trades_shandong.parse_shandong_trades(root, _shandong_shapes(root))
            else:
                trades = TRADES_PARSERS[province](root)
            load = LOAD_PARSERS[province](root) if province in LOAD_PARSERS else None
            volumes = trades_to_volumes(trades, load)
            summary[province]["trades_rows"] = len(trades)
            summary[province]["volumes_rows"] = len(volumes)
            echo(f"[{province}] trades={len(trades)} volumes={len(volumes)}")
            if not dry_run:
                with engine.begin() as conn:
                    bid = loader.get_or_create_book(conn, province)
                    ym = datetime.date.today().strftime("%Y%m")
                    n1 = loader.write_trades(conn, bid, trades,
                                             f"{province}_{ym}_trades", province)
                    n2 = loader.write_volumes(conn, bid, volumes,
                                              f"{province}_{ym}_volumes")
                    echo(f"[{province}] wrote positions={n1} volumes={n2} (book {bid})")

        if "invoices" in kinds and province in INVOICE_GLOBS:
            pattern, parser = INVOICE_GLOBS[province]
            files = sorted(root.glob(pattern))
            echo(f"[{province}] {len(files)} invoice files")
            n_new = 0
            for f in files:
                try:
                    doc = parser(f)
                except Exception as e:                       # noqa: BLE001
                    echo(f"  !! {f.name}: {e}")
                    continue
                if doc is None:                              # companion file, merged elsewhere
                    continue
                if dry_run:
                    echo(f"  {f.name}: items={len(doc.items)} total={doc.total_amount_cny}")
                    continue
                with engine.begin() as conn:
                    bid = loader.get_or_create_book(conn, province)
                    sid = loader.write_invoice(conn, bid, doc, f.name,
                                               loader.file_sha256(str(f)))
                    n_new += 1 if sid else 0
            summary[province]["invoices_new"] = n_new

    if "mtm" in kinds:
        n_curves = n_contracts = 0
        for f in mtm_workbook.mtm_files(root):
            out = mtm_workbook.parse_mtm_workbook(f)
            echo(f"[mtm] {f.name}: curves={len(out['curves'])} contracts={len(out['contracts'])}")
            if not dry_run:
                # resume-safe: skip files already fully written (idempotent re-runs)
                with engine.connect() as conn:
                    existing = conn.execute(text(
                        "SELECT COUNT(*) FROM marketdata.rm_forward_curves "
                        "WHERE province = :p AND product = :pr"
                    ), {"p": out["province"], "pr": out["product"]}).scalar()
                if existing == len(out["curves"]) and out["contracts"].empty:
                    echo(f"  skip (already written: {existing} rows)")
                    continue
                if existing == len(out["curves"]) and not out["contracts"].empty:
                    echo(f"  curves present ({existing}), writing contracts only")
                # per-workbook transaction; retry once on connection drop (RDS over
                # home NAT) with a fresh engine — rolled-back workbook simply re-runs
                for attempt in (1, 2):
                    try:
                        with engine.begin() as conn:
                            if existing != len(out["curves"]):
                                n_curves += loader.write_curves(conn, out["curves"])
                            if not out["contracts"].empty:
                                _, nc = loader.write_contracts(conn, out["province"], out["contracts"])
                                n_contracts += nc
                        break
                    except Exception as e:                       # noqa: BLE001
                        if attempt == 2:
                            raise
                        echo(f"  !! {f.name}: {type(e).__name__}, retrying with fresh engine")
                        engine.dispose()
                        engine = loader.get_engine()
        summary["mtm"] = {"curves": n_curves, "contracts": n_contracts}

    if "benchmarks" in kinds:
        frames = [benchmark_infohub.parse_infohub_benchmarks(f)
                  for f in benchmark_infohub.infohub_files(root)]
        frames += review_benchmarks(root, provinces)
        n = 0
        for df in frames:
            if df.empty:
                continue
            echo(f"[bench] {df['source_file'].iloc[0]}: {df['source'].iloc[0]} rows={len(df)}")
            if not dry_run:
                with engine.begin() as conn:
                    n += loader.write_benchmarks(conn, df)
        summary["benchmarks"] = n

    if "contracts" in kinds:            # 冀南/浙江/广东/福建/上海/江苏 零售签约 sheets (山东 via mtm)
        files = contract_files_for(root, provinces)
        summary["contracts"] = {}
        for prov, f in files.items():
            df = contracts_crm.parse_contracts(f, prov)
            echo(f"[contracts] {prov} {f.name}: rows={len(df)}")
            if not dry_run and not df.empty:
                with engine.begin() as conn:
                    nc, nk = loader.write_contracts(conn, prov, df)
                echo(f"[contracts] {prov}: new customers={nc} new contracts={nk}")
            summary["contracts"][prov] = len(df)

    return summary


def contract_files_for(root: Path, provinces) -> dict:
    return {p: f for p, f in contracts_crm.contract_files(root).items() if p in provinces}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="data/trading")
    ap.add_argument("--province", nargs="+",
                    default=["冀南", "浙江", "山东", "安徽", "广东", "福建", "上海", "江苏"])
    ap.add_argument("--kinds", nargs="+",
                    default=["trades", "invoices", "mtm", "benchmarks", "contracts"])
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    run(args.root, args.province, args.kinds, args.dry_run)


if __name__ == "__main__":
    main()
