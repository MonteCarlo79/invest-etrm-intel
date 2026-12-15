"""Daily WeCom nomination pipeline: collect → parse zones + nominated MW →
ship to RDS.

Schedule: launchd ai.pjh-etrm.wecom-nominations-daily, 11:00 + 16:00 CST
(files land in the group post-midnight → morning, occasionally afternoon).

Nominated MW (交易员申报计划 column C) feeds market_impact's λ v2 instrument
(marketdata.bess_nomination_96); zones feed marketdata.bess_dispatch_zones.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.mengxi_nodal.dispatch_zones import (
    consensus_zone_rows,
    parse_nomination_zones,
)
from services.mengxi_nodal.nomination_curves import (
    _ACTUAL_DDL,
    _ACTUAL_UPSERT_SQL,
    _DDL as _NOM_DDL,
    dedupe_rows,
    parse_actual_curves,
    parse_nomination_curves,
)
from services.wecom_nominations import collector
from services.wecom_nominations import station_report
from services.wecom_nominations.collector import collect
from services.wecom_nominations.status import (
    _DDL as _STATUS_DDL,
    _UPSERT_SQL as _STATUS_UPSERT_SQL,
    file_stat,
    parse_error_stat,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("wecom_nominations")

FOLDERS = {"谷山梁": "gushanliang", "苏右": "suyou", "杭锦旗": "hangjinqi",
           "四子王旗": "siziwangqi", "巴盟": "bameng", "乌拉特中旗": "wulate",
           "武川": "wuchuan", "阿拉善": "alashan"}
# Nominated/actual MW only (2026-11-11): their workbooks are multi-unit
# (summed by nomination_curves) and their cell colouring has not been
# validated as zone data — they cast no zone votes. Since 2026-11-24 they DO
# receive the fleet-consensus rows (the operator issues one fleet schedule per
# day), so their strategies and ladder rungs obey the same windows as the rest.
NO_ZONE_PARSE = {"wuchuan", "alashan"}
# Stations whose own files carry no usable zone colouring (bameng's red
# marks 出清偏差, wulate's sheets are unpainted): their file rows are NOT
# zone data — they vote nothing and get the fleet consensus instead.
NO_ZONE_FILES = {"bameng", "wulate"}
S3_KEY_PREFIX = "zones/"
BUCKET = "bess-uploader-data-chen-singp-2026"
# Bare family name: run-task resolves the latest registered revision. Pinning a
# revision breaks on the ECR keep-5 lifecycle (td:58's v43 image was reaped
# 2026-11-05 → CannotPullContainerError on every ship).
TD = "bess-platform-mengxi-dashboard"
# launchd's PATH is /usr/bin:/bin:/usr/sbin:/sbin — the uv-installed CLI in
# ~/.local/bin is not on it (every scheduled ship failed 2026-11-03→09).
AWS = shutil.which("aws") or str(Path.home() / ".local/bin/aws")


def _s3_put(tmp: str, key: str, attempts: int = 3) -> None:
    """aws s3 cp with retries. Multi-MB uploads from the China Mac to
    ap-southeast-1 fail intermittently; with no retry, one failed cp killed
    the whole run — nominations/actuals shipped only once between 2026-11-04
    and 2026-11-12 while zones (shipped first) kept landing."""
    import time
    for i in range(1, attempts + 1):
        r = subprocess.run([AWS, "s3", "cp", tmp, f"s3://{BUCKET}/{key}",
                            "--region", "ap-southeast-1"],
                           capture_output=True, text=True)
        if r.returncode == 0:
            return
        logger.warning("s3 cp %s attempt %d/%d failed: %s", key, i, attempts,
                       (r.stderr or r.stdout).strip()[-400:])
        if i < attempts:
            time.sleep(20 * i)
    raise RuntimeError(f"s3 cp {key} failed after {attempts} attempts")


def _launch_writer(writer: str) -> None:
    """Base64-wrap a python payload and launch it as a one-off ECS task."""
    import base64
    b64 = base64.b64encode(writer.encode()).decode()
    overrides = json.dumps({"containerOverrides": [{
        "name": "mengxi-dashboard",
        "command": ["sh", "-c", f"echo {b64} | base64 -d | python -u"]}]})
    out = subprocess.run([
        AWS, "ecs", "run-task", "--cluster", "bess-platform-cluster",
        "--task-definition", TD, "--launch-type", "FARGATE",
        "--region", "ap-southeast-1",
        "--network-configuration",
        "awsvpcConfiguration={subnets=[subnet-08e93f99a9c0aa3a9,subnet-0e8ae30466a9f72b5],"
        "securityGroups=[sg-08576f2bea0274a81],assignPublicIp=DISABLED}",
        "--overrides", overrides,
        "--query", "tasks[0].taskArn", "--output", "text"],
        check=True, capture_output=True, text=True)
    logger.info("ECS writer launched: %s", out.stdout.strip())


def ship_zones(rows: list[dict], tag: str) -> None:
    """Upload zones JSON to S3 and trigger the ECS upsert writer."""
    if not rows:
        return
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(rows, fh, ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}zones_daily_{tag}.json"
    _s3_put(tmp, key)
    writer = f"""
import json, os, boto3
from sqlalchemy import create_engine, text
from services.mengxi_nodal.dispatch_zones import _DDL
rows = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(
    Bucket='{BUCKET}', Key='{key}')['Body'].read())
engine = create_engine(os.environ['PGURL'])
UPSERT = text('''INSERT INTO marketdata.bess_dispatch_zones (asset_code, data_date, slot, zone, source_file)
    VALUES (:asset_code, :data_date, :slot, :zone, :source_file)
    ON CONFLICT (asset_code, data_date, slot) DO UPDATE SET zone = EXCLUDED.zone, source_file = EXCLUDED.source_file''')
with engine.begin() as c:
    for stmt in _DDL.split(';'):
        if stmt.strip():
            c.execute(text(stmt))
    n = 0
    for i in range(0, len(rows), 5000):
        c.execute(UPSERT, rows[i:i+5000]); n += len(rows[i:i+5000])
print('DONE', n, flush=True)
"""
    _launch_writer(writer)


def ship_nominations(rows: list[dict], tag: str) -> None:
    """Upload nominated-MW JSON to S3 and trigger the ECS upsert writer.
    The DDL is injected from the Mac-side module so the payload is
    self-contained (no image-version coupling)."""
    if not rows:
        return
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(rows, fh, ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}nominations_daily_{tag}.json"
    _s3_put(tmp, key)
    writer = f"""
import json, os, boto3
from sqlalchemy import create_engine, text
rows = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(
    Bucket='{BUCKET}', Key='{key}')['Body'].read())
engine = create_engine(os.environ['PGURL'])
DDL = '''{_NOM_DDL}'''
UPSERT = text('''INSERT INTO marketdata.bess_nomination_96 (asset_code, data_date, slot, nominated_mw, source_file)
    VALUES (:asset_code, :data_date, :slot, :nominated_mw, :source_file)
    ON CONFLICT (asset_code, data_date, slot) DO UPDATE SET nominated_mw = EXCLUDED.nominated_mw, source_file = EXCLUDED.source_file''')
with engine.begin() as c:
    for stmt in DDL.split(';'):
        if stmt.strip():
            c.execute(text(stmt))
    n = 0
    for i in range(0, len(rows), 5000):
        c.execute(UPSERT, rows[i:i+5000]); n += len(rows[i:i+5000])
print('DONE', n, flush=True)
"""
    _launch_writer(writer)


def ship_status(stats: list[dict], tag: str) -> None:
    """Upload per-file status JSON to S3 and trigger the ECS upsert writer
    (self-contained payload: DDL + upsert interpolated Mac-side)."""
    if not stats:
        return
    from datetime import datetime, timezone
    stamped = [{**s, "shipped_at": datetime.now(timezone.utc).isoformat(),
                "tag": tag} for s in stats]
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(stamped, fh, ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}nomination_file_status_{tag}.json"
    _s3_put(tmp, key)
    writer = f"""
import json, os, boto3
from sqlalchemy import create_engine, text
rows = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(
    Bucket='{BUCKET}', Key='{key}')['Body'].read())
engine = create_engine(os.environ['PGURL'])
DDL = '''{_STATUS_DDL}'''
UPSERT = text('''{_STATUS_UPSERT_SQL}''')
with engine.begin() as c:
    for stmt in DDL.split(';'):
        if stmt.strip():
            c.execute(text(stmt))
    n = 0
    for i in range(0, len(rows), 500):
        c.execute(UPSERT, rows[i:i+500]); n += len(rows[i:i+500])
print('DONE', n, flush=True)
"""
    _launch_writer(writer)


def ship_actuals(rows: list[dict], tag: str) -> None:
    """Upload metered-actual MW JSON to S3 and trigger the ECS upsert writer
    (bess_actual_96 — replaces ops_bess_dispatch_15min, dead since 2026-04)."""
    if not rows:
        return
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(rows, fh, ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}actuals_daily_{tag}.json"
    _s3_put(tmp, key)
    writer = f"""
import json, os, boto3
from sqlalchemy import create_engine, text
rows = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(
    Bucket='{BUCKET}', Key='{key}')['Body'].read())
engine = create_engine(os.environ['PGURL'])
DDL = '''{_ACTUAL_DDL}'''
UPSERT = text('''{_ACTUAL_UPSERT_SQL}''')
with engine.begin() as c:
    for stmt in DDL.split(';'):
        if stmt.strip():
            c.execute(text(stmt))
    n = 0
    for i in range(0, len(rows), 5000):
        c.execute(UPSERT, rows[i:i+5000]); n += len(rows[i:i+5000])
print('DONE', n, flush=True)
"""
    _launch_writer(writer)


def collect_station_reports(root) -> list[dict]:
    """Parse every 电价日报 / 运营统计 file under <root>/<station>/client-reports/ (WeCom and Feishu
    downloads are filed there by the collector); one report per station-day (filename-date match first,
    then newest). `_unclassified/` holds unrelated workbooks and is skipped."""
    reps = []
    for f in sorted(Path(root).glob("*/client-reports/*")):
        if f.suffix.lower() not in (".xlsx", ".xls") or f.parent.parent.name == "_unclassified":
            continue
        mtime = f.stat().st_mtime
        for r in station_report.parse_station_report(f):
            r["source_mtime"] = mtime
            reps.append(r)
    return station_report.dedupe_reports(reps)


def ship_station_reports(reports: list[dict], tag: str) -> None:
    """Upload station daily reports to S3 and trigger the ECS upsert writer
    (marketdata.bess_station_daily_report + bess_station_96)."""
    if not reports:
        return
    daily, points = station_report.to_db_rows(reports)
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump({"daily": daily, "points": points}, fh, ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}station_reports_{tag}.json"
    _s3_put(tmp, key)
    writer = f"""
import json, os, boto3
from sqlalchemy import create_engine, text
body = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(
    Bucket='{BUCKET}', Key='{key}')['Body'].read())
engine = create_engine(os.environ['PGURL'])
DDL = '''{station_report.DDL}'''
with engine.begin() as c:
    for stmt in DDL.split(';'):
        if stmt.strip():
            c.execute(text(stmt))
    # a newer file replaces the whole curve: no mix of two versions, no stale points behind a failed curve
    keys = [{{'a': d['asset_code'], 'd': d['report_date']}} for d in body['daily']]
    for i in range(0, len(keys), 5000):
        c.execute(text("DELETE FROM marketdata.bess_station_96 WHERE asset_code = :a AND report_date = CAST(:d AS DATE)"),
                  keys[i:i+5000])
    for sql, rows in ((text('''{station_report.DAILY_UPSERT}'''), body['daily']),
                      (text('''{station_report.POINTS_UPSERT}'''), body['points'])):
        for i in range(0, len(rows), 5000):
            c.execute(sql, rows[i:i+5000])
print('DONE', len(body['daily']), len(body['points']), flush=True)
"""
    _launch_writer(writer)


def collect_shandong() -> dict | None:
    """滨州 rows from the Feishu drop (files + chat) for trading days from SHANDONG_SHIP_SINCE
    (YYYY-MM-DD; default 14 days back) — the writer replaces that whole window. None before the
    first 滨州 fetch."""
    from datetime import date, timedelta
    from services.shandong_storage import payload
    from services.wecom_nominations.feishu_fetch import BINZHOU_ROOT
    if not (BINZHOU_ROOT / "chat.json").exists() and not (BINZHOU_ROOT / "manifest.jsonl").exists():
        return None
    since = os.environ.get("SHANDONG_SHIP_SINCE")
    p = payload.build(BINZHOU_ROOT, since=date.fromisoformat(since) if since else date.today() - timedelta(days=14))
    logger.info("shandong: %s", p["stats"])
    return p


def ship_shandong_storage(p: dict | None, tag: str) -> None:
    """Upload the 滨州 rows to S3 and trigger the ECS writer (marketdata.shandong_storage_*: the
    shipped window is replaced per table, in one transaction)."""
    if not p or not any(p[k] for k in ("da", "id_plan", "fm", "bids")):
        return
    from services.shandong_storage.payload import writer_script
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump({"since": p.get("since"), **{k: p[k] for k in ("da", "id_plan", "fm", "bids")}}, fh,
                  ensure_ascii=False, default=str)
        tmp = fh.name
    key = f"{S3_KEY_PREFIX}shandong_storage_{tag}.json"
    _s3_put(tmp, key)
    _launch_writer(writer_script(BUCKET, key))


NETWORK_PROBE = ("s3.ap-southeast-1.amazonaws.com", 443)


def wait_for_network(max_wait_s: int = 1200, poll_s: int = 30) -> bool:
    """launchd fires missed jobs at the next wake — often a DarkWake with no network
    (2026-12-02/04: Feishu ERR_INTERNET_DISCONNECTED, then every S3 ship crawled through
    3 retries for ~25 min and failed). Wait for the network up front, give up early."""
    waited = 0
    while True:
        try:
            socket.create_connection(NETWORK_PROBE, timeout=5).close()
            return True
        except OSError:
            if waited >= max_wait_s:
                return False
            time.sleep(poll_s)
            waited += poll_s


def fetch_feishu() -> None:
    """Pull new files from the Feishu groups (蒙西 from 2026-12-01, 滨州 from 2026-12-15)
    into their drop folders. Never fatal: WeCom still carries November's files, and an
    expired session must not stop the rest of the pipeline. One log line per group."""
    from services.wecom_nominations import feishu_fetch
    try:
        for name, stats in feishu_fetch.fetch().items():
            if "error" in stats:
                logger.error("feishu %s: %s", name, stats["error"])
            else:
                logger.info("feishu %s: %s", name, stats)
    except feishu_fetch.SessionExpired as ex:
        feishu_fetch._notify("Feishu session expired - run services/feishu_ingest/login.py")
        logger.error("feishu: session expired (%s) - run services/feishu_ingest/login.py", ex)
    except Exception as ex:
        logger.error("feishu: fetch failed: %s", ex)


def _stay_awake() -> None:
    """Keep the Mac from idle-sleeping until this process exits. Started from inside the
    job (not as the launchd program) so Full Disk Access stays attributed to python."""
    try:
        subprocess.Popen(["/usr/bin/caffeinate", "-i", "-w", str(os.getpid())])
    except Exception as ex:  # never block the run on this
        logger.warning("caffeinate not started: %s", ex)


def main() -> None:
    _stay_awake()
    if not wait_for_network(max_wait_s=1200, poll_s=30):
        logger.error("no network after 20 min (Mac asleep / DarkWake?) — skipping this run; "
                     "a later scheduled run picks it up")
        raise SystemExit(2)
    fetch_feishu()
    stats = collect()
    logger.info("collect: %s", stats)
    if stats["scanned"] == 0:
        # The cache always holds hundreds of files; zero means this process
        # cannot list it (macOS privacy: the python binary needs Full Disk
        # Access) — fail loudly, never ship an "empty day".
        raise RuntimeError(f"WeCom cache scan found 0 files: {collector.CACHE_ROOT}")
    logger.info("mirror: %s", collector.mirror_to(collector.ONEDRIVE_ROOT))
    voter_rows: list[dict] = []
    nom_rows: list[dict] = []
    act_rows: list[dict] = []
    file_stats: list[dict] = []
    for folder, code in FOLDERS.items():
        d = collector.NOMINATION_ROOT / folder
        if not d.is_dir():
            continue
        # .xlsx AND legacy .xls (wulate's operator switched to .xls from July
        # 2026 — xlsx-only globbing silently ended its feed at Jun 30)
        files = sorted(set(d.glob("*.xlsx")) | set(d.glob("*.xls")))
        for f in files:
            if (code not in NO_ZONE_FILES and code not in NO_ZONE_PARSE
                    and f.suffix.lower() == ".xlsx"):
                try:
                    voter_rows.extend(parse_nomination_zones(f, code))
                except Exception as ex:
                    logger.warning("zone parse failed %s: %s", f.name, ex)
            try:
                rows = parse_nomination_curves(f, code)
                nom_rows.extend(rows)
                file_stats.append(file_stat(code, f, rows))
            except Exception as ex:
                logger.warning("nomination parse failed %s: %s", f.name, ex)
                file_stats.append(parse_error_stat(code, f, ex))
            try:
                act_rows.extend(parse_actual_curves(f, code))
            except Exception as ex:
                logger.warning("actual parse failed %s: %s", f.name, ex)
    zone_rows = voter_rows + consensus_zone_rows(
        voter_rows, sorted(NO_ZONE_FILES | NO_ZONE_PARSE))
    logger.info("parsed %d zone rows (%d fleet-consensus), %d nomination "
                "rows, %d actual rows; shipping",
                len(zone_rows), len(zone_rows) - len(voter_rows),
                len(nom_rows), len(act_rows))
    try:
        station_reps = collect_station_reports(collector.NOMINATION_ROOT)
        logger.info("parsed %d station daily reports", len(station_reps))
    except Exception as ex:   # a parser failure must not block the other ships
        logger.error("station report parse failed: %s", ex)
        station_reps = []
    try:
        shandong_payload = collect_shandong()
    except Exception as ex:   # 滨州 must never block the 蒙西 ships
        logger.error("shandong payload failed: %s", ex)
        shandong_payload = None
    from datetime import date
    tag = date.today().isoformat()
    # Each ship is independent: a failure in one must not skip the others
    # (zones shipping first used to be the only thing that landed).
    failed = []
    for name, fn, rows in (("zones", ship_zones, zone_rows),
                           ("nominations", ship_nominations, dedupe_rows(nom_rows)),
                           ("actuals", ship_actuals, dedupe_rows(act_rows)),
                           ("status", ship_status, file_stats),
                           ("station_reports", ship_station_reports, station_reps),
                           ("shandong_storage", ship_shandong_storage, shandong_payload)):
        try:
            fn(rows, tag)
        except Exception as ex:
            logger.error("ship %s failed: %s", name, ex)
            failed.append(name)
    if failed:
        raise RuntimeError(f"shipping failed for: {', '.join(failed)}")


if __name__ == "__main__":
    main()
