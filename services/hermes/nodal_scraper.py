"""
Daily provincial nodal price scraper.

Runs once per day (scheduled in Hermes) to fetch yesterday's 15-min nodal
prices for each configured province from the Fengxing API and persist them as
monthly CSV files on OneDrive.

OneDrive layout:
    etrm/bess-platform/data/nodal/<province>_<YYYY-MM>.csv

Each monthly CSV accumulates rows day-by-day.  On each run the file is
downloaded, the new day's rows are appended (dedup by metric_time + node_name),
and the file is re-uploaded.  This means the OneDrive files are always the
authoritative local store — no ECS disk writes needed.

Optionally upserts into RDS when pg_url is supplied (for the combined
CSV→RDS ingest path).

Province list: FENGXING_PROVINCES env var, comma-separated.
Default: the 18 markets the Fengxing subscription returns data for (probe 2026-12-06):
蒙西,山西,山东,陕西,湖南,云南,贵州,广东,广西,海南,甘肃,安徽,辽宁,河北南网,湖北,黑龙江,江西,吉林,青海
(浙江/新疆 return 0 rows; 河南/福建/江苏/蒙东/宁夏/冀北/上海/重庆 are not in the subscription).

Usage (called from Hermes scheduler / chat command):
    from services.hermes.nodal_scraper import scrape_daily, scrape_date
    results = scrape_daily(onedrive_client, api_key)          # yesterday
    results = scrape_date(target_date, onedrive_client, api_key)  # specific date
"""
from __future__ import annotations

import csv
import io
import logging
import os
import json
from datetime import date, datetime, timedelta, timezone
from typing import Optional

logger = logging.getLogger(__name__)

_ONEDRIVE_NODAL_DIR = "etrm/bess-platform/data/nodal"

_DEFAULT_PROVINCES = [
    "蒙西", "山西", "山东", "陕西", "湖南", "云南", "贵州", "广东", "广西", "海南", "甘肃",
    "安徽", "辽宁", "河北南网", "湖北", "黑龙江", "江西", "吉林", "青海",
]

_CST = timezone(timedelta(hours=8))
# A day whose node count is below this share of the month's usual node count is "partial".
_PARTIAL_NODE_SHARE = 0.5
LAST_RUN_KEY = "nodal_scrape_last"


def _cst_today() -> date:
    """Beijing date — the container clock is UTC, so date.today() at 23:30 UTC is a day behind."""
    return datetime.now(_CST).date()


def _node_count(rows: list[dict]) -> int:
    return len({r.get("node_name") for r in rows})


def _usual_node_count(existing: list[dict], target_date: date) -> int:
    """Median per-day node count of the other days already in this month's CSV (0 if none)."""
    per_day: dict[str, set] = {}
    tag = target_date.isoformat()
    for r in existing:
        d = str(r.get("metric_time") or "")[:10]
        if d and d != tag:
            per_day.setdefault(d, set()).add(r.get("node_name"))
    counts = sorted(len(v) for v in per_day.values())
    return counts[len(counts) // 2] if counts else 0

_CSV_FIELDNAMES = ["node_name", "metric_time", "time_order_96", "market_name", "avg_node_price"]


def _get_provinces() -> list[str]:
    raw = os.environ.get("FENGXING_PROVINCES", "")
    if raw.strip():
        return [p.strip() for p in raw.split(",") if p.strip()]
    return list(_DEFAULT_PROVINCES)


def _onedrive_path(province: str, target_date: date) -> tuple[str, str]:
    """Return (folder_path, filename) for the monthly CSV on OneDrive."""
    filename = f"{province}_{target_date.strftime('%Y-%m')}.csv"
    return _ONEDRIVE_NODAL_DIR, filename


def _download_existing_csv(onedrive, folder: str, filename: str) -> list[dict]:
    """Download and parse an existing monthly CSV from OneDrive.

    Returns list of row dicts, or [] if the file doesn't exist yet.
    """
    try:
        raw = onedrive.read_file_by_path(f"{folder}/{filename}")
        text = raw.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        return list(reader)
    except Exception as exc:
        # File not found or other read error — treat as empty
        logger.debug("No existing CSV %s/%s: %s", folder, filename, exc)
        return []


def _rows_to_csv_bytes(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=_CSV_FIELDNAMES, extrasaction="ignore",
                            lineterminator="\r\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8-sig")


def _merge_rows(existing: list[dict], new_rows: list[dict]) -> list[dict]:
    """Append new_rows to existing, deduplicating by (node_name, metric_time)."""
    seen: set[tuple] = {(r.get("node_name"), r.get("metric_time")) for r in existing}
    merged = list(existing)
    for r in new_rows:
        key = (r.get("node_name"), r.get("metric_time"))
        if key not in seen:
            seen.add(key)
            merged.append(r)
    return merged


def _upsert_to_rds(rows: list[dict], pg_url: str) -> int:
    """Upsert rows into marketdata.md_shanxi_nodal_price_96 via psycopg2."""
    if not rows or not pg_url:
        return 0
    import psycopg2
    _UPSERT = """
        INSERT INTO marketdata.md_shanxi_nodal_price_96
            (node_name, metric_time, time_order_96, market_name, avg_node_price)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (node_name, metric_time, time_order_96) DO UPDATE SET
            market_name    = EXCLUDED.market_name,
            avg_node_price = EXCLUDED.avg_node_price,
            inserted_at    = NOW()
    """
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=60000")
    try:
        with conn.cursor() as cur:
            for r in rows:
                cur.execute(_UPSERT, (
                    r.get("node_name"), r.get("metric_time"),
                    r.get("time_order_96"), r.get("market_name"),
                    r.get("avg_node_price"),
                ))
        conn.commit()
        return len(rows)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Core scrape function
# ---------------------------------------------------------------------------

ProvinceResult = dict  # {province, date, status, rows, msg}


def scrape_date(
    target_date: date,
    onedrive,
    api_key: str,
    provinces: Optional[list[str]] = None,
    pg_url: Optional[str] = None,
) -> list[ProvinceResult]:
    """Fetch nodal prices for *target_date* for each province and save to OneDrive.

    Returns list of per-province result dicts.
    """
    from services.fengxing.nodal_price import _fetch_day

    if provinces is None:
        provinces = _get_provinces()

    results: list[ProvinceResult] = []

    for province in provinces:
        try:
            # 1. Fetch from API
            new_rows = _fetch_day(target_date, api_key, province)
            if not new_rows:
                logger.warning("Nodal scrape %s %s: API returned 0 rows", province, target_date)
                results.append({
                    "province": province, "date": target_date,
                    "status": "empty", "rows": 0,
                    "msg": "API returned 0 rows",
                })
                continue

            # 2. Download existing monthly CSV from OneDrive
            folder, filename = _onedrive_path(province, target_date)
            existing = _download_existing_csv(onedrive, folder, filename)

            # 3. Merge and re-upload
            merged = _merge_rows(existing, new_rows)
            csv_bytes = _rows_to_csv_bytes(merged)
            onedrive.upload_file(folder_path=folder, filename=filename, content=csv_bytes)

            n_new = len(merged) - len(existing)
            nodes, usual = _node_count(new_rows), _usual_node_count(existing, target_date)
            partial = bool(usual) and nodes < _PARTIAL_NODE_SHARE * usual

            # 4. Optionally upsert to RDS
            rds_note = ""
            if pg_url:
                try:
                    n_upserted = _upsert_to_rds(new_rows, pg_url)
                    rds_note = f" +{n_upserted} RDS"
                except Exception as db_exc:
                    logger.warning("RDS upsert failed for %s %s: %s", province, target_date, db_exc)
                    rds_note = " (RDS failed)"

            results.append({
                "province": province, "date": target_date,
                "status": "partial" if partial else "ok", "rows": n_new,
                "nodes": nodes, "usual_nodes": usual,
                "msg": f"{n_new} new rows, {nodes} nodes → {filename}{rds_note}",
            })
            log = logger.warning if partial else logger.info
            log("Nodal scrape %s %s: %d new rows, %d nodes (usual %d)%s (total %d in file)",
                province, target_date, n_new, nodes, usual, " PARTIAL" if partial else "", len(merged))

        except Exception as exc:
            logger.error("Nodal scrape failed %s %s: %s", province, target_date, exc)
            results.append({
                "province": province, "date": target_date,
                "status": "error", "rows": 0, "msg": str(exc),
            })

    return results


def scrape_daily(
    onedrive,
    api_key: str,
    provinces: Optional[list[str]] = None,
    pg_url: Optional[str] = None,
    days_back: int = 2,
) -> list[ProvinceResult]:
    """Scrape the last *days_back* Beijing days (default: yesterday and the day before,
    so a day Fengxing published only partially is filled on the next run; rows dedup).

    Called from the Hermes daily scheduler. With pg_url, the problems of the newest
    day (empty / partial / error per province) are stored in hermes_settings
    ``nodal_scrape_last`` for the data patrol.
    """
    all_results: list[ProvinceResult] = []
    today = _cst_today()
    for i in range(days_back, 0, -1):
        target = today - timedelta(days=i)
        day_results = scrape_date(target, onedrive, api_key,
                                  provinces=provinces, pg_url=pg_url)
        all_results.extend(day_results)
    if pg_url:
        _record_last_run(pg_url, all_results, today - timedelta(days=1))
    return all_results


def problems_for(results: list[ProvinceResult], day: date) -> list[dict]:
    """Per-province problems on *day*: status empty / partial / error."""
    return [{"province": r["province"], "status": r["status"],
             "nodes": r.get("nodes"), "usual_nodes": r.get("usual_nodes"),
             "msg": str(r.get("msg") or "")[:120]}
            for r in results if r.get("date") == day and r.get("status") != "ok"]


def _record_last_run(pg_url: str, results: list[ProvinceResult], day: date) -> None:
    try:
        import psycopg2
        from services.knowledge_pool import vault_ledger
        payload = {"date": day.isoformat(), "provinces": len({r["province"] for r in results}),
                   "problems": problems_for(results, day)}
        conn = psycopg2.connect(pg_url, connect_timeout=5)
        try:
            vault_ledger.set_setting(conn, LAST_RUN_KEY, json.dumps(payload, ensure_ascii=False))
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("nodal scrape: could not record last run: %s", exc)


def format_summary(results: list[ProvinceResult]) -> str:
    """Return a compact Feishu-friendly summary string."""
    ok    = [r for r in results if r["status"] == "ok"]
    empty = [r for r in results if r["status"] == "empty"]
    err   = [r for r in results if r["status"] == "error"]
    part  = [r for r in results if r["status"] == "partial"]

    lines = []
    if ok:
        total_rows = sum(r["rows"] for r in ok)
        lines.append(f"✅ {len(ok)} province(s) saved — {total_rows:,} new rows")
    if part:
        names = ", ".join(f"{r['province']} {r['date']} ({r.get('nodes')}/{r.get('usual_nodes')} nodes)"
                          for r in part)
        lines.append(f"⚠️ {len(part)} partial: {names}")
    if empty:
        names = ", ".join(r["province"] for r in empty)
        lines.append(f"⚠️ {len(empty)} empty: {names}")
    if err:
        for r in err:
            lines.append(f"❌ {r['province']}: {r['msg']}")
    return "\n".join(lines) if lines else "No provinces configured."
