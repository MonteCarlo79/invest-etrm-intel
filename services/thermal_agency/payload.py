"""魏桥 代理 thermal units (book 31): Codex's run folders → checked rows → RDS, through the S3 + ECS writer path
the 滨州 loader uses (design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md §1–3).

A run folder (codex-capture/weiqiao/inbox/<run_id>/) holds manifest.jsonl (one line per file: name, kind
bids|clearing|image, posted_at, path, optional backfill), files/bids.csv (Codex's OCR of the bid screenshots;
ocr_agree = 1 where two independent reads agree), the exchange's original M.D可靠性机组组合出清结果.xls files,
and images/. Each dataset is checked per unit-day: a day that fails is not written and is reported with its
reason, and nothing is ever filled with zeros. A later run replaces earlier rows for the same (dataset, unit,
day), and the writer deletes every unit-day it ships before inserting it.

  python -m services.thermal_agency.payload [--ship] [--result PATH] RUN_DIR ...
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import re
import tempfile
from datetime import date, datetime
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

PLANT = "weiqiao"
RATINGS = {"#4": (198.0, 660.0), "#5": (198.0, 660.0), "#6": (198.0, 660.0)}  # (最小技术, 额定) MW
PRICE_BOUNDS = (-100.0, 1500.0)  # sanity bounds, not market rules (observed −85.78 … 1500, 2026-11-30 … 12-14)
WINDOW_DAYS = 14
RATIO = (0.90, 1.00)  # the exchange's 电量 is net: MWh ÷ (MW × 0.25) observed 0.941–0.943
TABLES = {"bids": "thermal_bid_daily", "clear": "thermal_clear_96"}
DAY_COL = {"bids": "run_day", "clear": "trading_day"}
COLUMNS = {
    "bids": ["plant_code", "unit", "run_day", "segment", "version", "mw", "price", "rated_mw", "min_mw",
             "start_hot", "start_warm", "start_cold", "source_file", "run_id"],
    "clear": ["plant_code", "unit", "trading_day", "slot", "time_label", "mw", "mwh", "price", "label", "on_off",
              "source_file", "run_id"],
}
LABELS = [f"{s * 15 // 60:02d}:{s * 15 % 60:02d}" for s in range(1, 97)]  # 00:15 … 24:00
_SLOT = {label: i + 1 for i, label in enumerate(LABELS)}
_FILE_RE = re.compile(r"^(\d{1,2})\.(\d{1,2})可靠性机组组合出清结果\.xlsx?$")
_UNIT_RE = re.compile(r"#(\d+)机组")
_PX = f"[{PRICE_BOUNDS[0]:g}, {PRICE_BOUNDS[1]:g}]"

DDL = """
CREATE TABLE IF NOT EXISTS marketdata.thermal_bid_daily (
    plant_code TEXT NOT NULL, unit TEXT NOT NULL, run_day DATE NOT NULL, segment SMALLINT NOT NULL,
    version SMALLINT NOT NULL, mw DOUBLE PRECISION NOT NULL, price DOUBLE PRECISION NOT NULL,
    rated_mw DOUBLE PRECISION, min_mw DOUBLE PRECISION, start_hot DOUBLE PRECISION, start_warm DOUBLE PRECISION,
    start_cold DOUBLE PRECISION, source_file TEXT NOT NULL, run_id TEXT NOT NULL,
    PRIMARY KEY (plant_code, unit, run_day, segment));
CREATE TABLE IF NOT EXISTS marketdata.thermal_clear_96 (
    plant_code TEXT NOT NULL, unit TEXT NOT NULL, trading_day DATE NOT NULL, slot SMALLINT NOT NULL,
    time_label TEXT NOT NULL, mw DOUBLE PRECISION NOT NULL, mwh DOUBLE PRECISION NOT NULL,
    price DOUBLE PRECISION NOT NULL, label TEXT, on_off TEXT, source_file TEXT NOT NULL, run_id TEXT NOT NULL,
    PRIMARY KEY (plant_code, unit, trading_day, slot));
"""


def _num(v) -> float | None:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(x) else x


def _text(v) -> str | None:
    return None if v is None or (isinstance(v, float) and math.isnan(v)) or str(v).strip() == "" else str(v).strip()


def clearing_day(file_name: str, posted: date) -> date | None:
    m = _FILE_RE.match(file_name)
    if not m:
        return None
    cands = []
    for y in (posted.year - 1, posted.year, posted.year + 1):  # the year that puts M.D nearest the posting day
        try:
            cands.append(date(y, int(m[1]), int(m[2])))
        except ValueError:
            continue
    return min(cands, key=lambda d: abs((d - posted).days)) if cands else None


def parse_bids(path: Path, run_id: str) -> list[dict]:
    out = []
    for r in pd.read_csv(path, encoding="utf-8-sig", dtype=str).to_dict("records"):
        unit = str(r["机组"]).strip()
        lo, hi = RATINGS.get(unit, (None, None))
        out.append({"unit": unit, "run_day": date.fromisoformat(str(r["运行日"]).strip()[:10]),
                    "version": int(float(r["版本"])), "segment": int(float(r["段"])),
                    "mw": _num(r["出力MW"]), "price": _num(r["报价元/MWh"]),
                    "rated_mw": _num(r.get("额定MW")) or hi, "min_mw": _num(r.get("最小技术MW")) or lo,
                    "start_hot": _num(r.get("热态启动")), "start_warm": _num(r.get("温态启动")),
                    "start_cold": _num(r.get("冷态启动")), "source_file": _text(r.get("file")) or path.name,
                    "ocr_agree": int(_num(r.get("ocr_agree")) or 0), "run_id": run_id})
    return out


def parse_clearing(path: Path, day: date, run_id: str) -> list[dict]:
    out = []
    for r in pd.read_excel(path, sheet_name="直调火电", dtype={"时刻": str}).to_dict("records"):
        m, label = _UNIT_RE.search(str(r["机组名称"])), str(r["时刻"]).strip()[:5]
        if not m or label not in _SLOT:
            continue  # the slot count check reports what is missing
        out.append({"unit": f"#{m[1]}", "trading_day": day, "slot": _SLOT[label], "time_label": label,
                    "mw": _num(r["出力"]), "mwh": _num(r["电量"]), "price": _num(r["电价"]),
                    "label": _text(r.get("标签")), "on_off": _text(r.get("开停")), "source_file": path.name,
                    "run_id": run_id})
    return out


def _date_ok(day: date, posted: date, backfill: bool, today: date) -> bool:
    return abs(day.year - today.year) <= 1 and (backfill or abs((day - posted).days) <= WINDOW_DAYS)


def _group(rows: list[dict], day_col: str) -> dict:
    out: dict = {}
    for r in rows:
        out.setdefault((r["unit"], r[day_col]), []).append(r)
    return out


def _bid_problem(segs: list[dict], posted: date, backfill: bool, today: date) -> str | None:
    if [r["segment"] for r in segs] != list(range(1, len(segs) + 1)):
        return "段号不连续"  # duplicate or missing segment numbers (would also break the primary key)
    if not _date_ok(segs[0]["run_day"], posted, backfill, today):
        return "日期超出窗口"
    mw, px = [r["mw"] for r in segs], [r["price"] for r in segs]
    if None in mw or None in px:
        return "缺值"
    if any(b <= a for a, b in zip(mw, mw[1:])):
        return "出力未严格递增"
    lo, hi = segs[0]["min_mw"], segs[0]["rated_mw"]
    if lo is None or hi is None:
        return "机组额定未知"
    if mw[0] < lo or mw[-1] > hi:
        return f"出力超出 [{lo:g}, {hi:g}]"
    if any(b < a for a, b in zip(px, px[1:])):
        return "报价下降"
    if min(px) < PRICE_BOUNDS[0] or max(px) > PRICE_BOUNDS[1]:
        return f"报价超出 {_PX}"
    return None


def validate_bids(rows: list[dict], posted: date, backfill: bool, today: date) -> tuple[list[dict], dict[str, str]]:
    good, rejected = [], {}
    for (unit, day), rs in sorted(_group(rows, "run_day").items()):
        top = max(r["version"] for r in rs)
        segs = sorted((r for r in rs if r["version"] == top), key=lambda r: r["segment"])
        # any disagreeing row of the unit-day, in any version: a misread 版本 could hide a segment of the top one
        why = "OCR 两次识别不一致" if any(r["ocr_agree"] != 1 for r in rs) else _bid_problem(segs, posted, backfill, today)
        if why:
            rejected[f"bids {unit} {day}"] = why
        else:
            good.extend(segs)
    return good, rejected


def _energy_ok(mw: float, mwh: float) -> bool:
    if mw == 0:
        return abs(mwh) < 1e-6
    return RATIO[0] * mw * 0.25 - 0.002 <= mwh <= RATIO[1] * mw * 0.25 + 0.002  # ±0.002: 3-decimal rounding


def _clear_problem(unit: str, rs: list[dict], posted: date, backfill: bool, today: date) -> str | None:
    if not _date_ok(rs[0]["trading_day"], posted, backfill, today):
        return "日期超出窗口"
    n = len({r["slot"] for r in rs})
    if n != 96 or len(rs) != 96:
        return f"点数 {n} ≠ 96"
    if any(r["mw"] is None or r["mwh"] is None or r["price"] is None for r in rs):
        return "缺值"
    hi = RATINGS.get(unit, (None, None))[1]
    if hi is None:
        return "机组额定未知"
    if any(not 0 <= r["mw"] <= hi for r in rs):
        return f"出力超出 [0, {hi:g}]"
    if any(not _energy_ok(r["mw"], r["mwh"]) for r in rs):
        return "电量与出力不符"
    if any(not PRICE_BOUNDS[0] <= r["price"] <= PRICE_BOUNDS[1] for r in rs):
        return f"电价超出 {_PX}"
    return None


def validate_clearing(rows: list[dict], posted: date, backfill: bool,
                      today: date) -> tuple[list[dict], dict[str, str]]:
    good, rejected = [], {}
    for (unit, day), rs in sorted(_group(rows, "trading_day").items()):
        why = _clear_problem(unit, rs, posted, backfill, today)
        if why:
            rejected[f"clear {unit} {day}"] = why
        else:
            good.extend(sorted(rs, key=lambda r: r["slot"]))
    return good, rejected


def _manifest(run: Path) -> list[dict]:
    path = run / "manifest.jsonl"
    return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]


def build(runs: list[Path], today: date | None = None) -> dict:
    today = today or date.today()
    latest: dict = {}
    rejected: dict = {}
    for run in sorted(runs, key=lambda r: r.name):
        bad: dict = {}
        try:
            entries = _manifest(run)
        except Exception as exc:  # noqa: BLE001 - an unreadable manifest rejects the run, not the feed
            rejected[run.name] = {"manifest": f"解析失败: {type(exc).__name__}"}
            continue
        for e in entries:
            kind = e.get("kind")
            if kind not in ("bids", "clearing"):
                continue
            key = f"{'bids' if kind == 'bids' else 'clear'} ? {e.get('name') or e.get('path')}"
            try:  # a malformed file must not block the feed: reject it and keep going
                path, posted = run / e["path"], date.fromisoformat(str(e["posted_at"])[:10])
                backfill = bool(e.get("backfill"))
                if kind == "bids":
                    ds, (good, rej) = "bids", validate_bids(parse_bids(path, run.name), posted, backfill, today)
                else:
                    day = clearing_day(path.name, posted)
                    if day is None:
                        bad[key] = "文件名无日期"
                        continue
                    rows = parse_clearing(path, day, run.name)
                    if not rows:
                        bad[key] = "解析失败: 无机组数据"
                        continue
                    ds, (good, rej) = "clear", validate_clearing(rows, posted, backfill, today)
            except Exception as exc:  # noqa: BLE001
                bad[key] = f"解析失败: {type(exc).__name__}"
                continue
            bad.update(rej)
            for (unit, day), rs in _group(good, DAY_COL[ds]).items():
                prev = latest.get((ds, unit, day))
                if ds == "bids" and prev and prev[0]["version"] > rs[0]["version"]:
                    continue  # the highest bid version wins across runs; a tie goes to the later run
                latest[(ds, unit, day)] = rs
        if bad:
            rejected[run.name] = bad
    out: dict = {"bids": [], "clear": []}
    for (ds, _unit, _day), rs in sorted(latest.items(), key=lambda kv: (kv[0][0], kv[0][2], kv[0][1])):
        out[ds].extend({c: (PLANT if c == "plant_code" else r[c]) for c in COLUMNS[ds]} for r in rs)
    stats = {"bid_unit_days": sum(1 for k in latest if k[0] == "bids"),
             "clear_unit_days": sum(1 for k in latest if k[0] == "clear")}
    return {**out, "rejected": rejected, "stats": stats}


def writer_script(bucket: str, key: str) -> str:
    """ECS one-off writer: create the tables if missing, then per table delete each shipped unit-day and
    insert its rows, in one transaction. A bids unit-day is skipped when RDS already holds a higher version
    (a later slot can carry an older resubmission). Needs only json/boto3/sqlalchemy; small enough for
    RunTask's 8192-character overrides limit."""
    def val(c: str) -> str:
        return f"CAST(:{c} AS DATE)" if c in ("run_day", "trading_day") else f":{c}"
    spec = {TABLES[ds]: (ds, DAY_COL[ds],
                         f"DELETE FROM marketdata.{TABLES[ds]} WHERE plant_code = :p AND unit = :u "
                         f"AND {DAY_COL[ds]} = CAST(:d AS DATE)",
                         f"INSERT INTO marketdata.{TABLES[ds]} ({', '.join(COLUMNS[ds])}) "
                         f"VALUES ({', '.join(val(c) for c in COLUMNS[ds])})",
                         f"SELECT max(version) FROM marketdata.{TABLES[ds]} WHERE plant_code = :p AND unit = :u "
                         f"AND run_day = CAST(:d AS DATE)" if ds == "bids" else None)
            for ds in TABLES}
    return f"""import json, os, boto3
from sqlalchemy import create_engine, text
body = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(Bucket={bucket!r}, Key={key!r})['Body'].read())
with create_engine(os.environ['PGURL']).begin() as c:
    for s in {" ".join(DDL.split())!r}.split(';'):
        if s.strip():
            c.execute(text(s))
    for table, (ds, day, delete, insert, newer) in {spec!r}.items():
        rows, keep = body.get(ds) or [], []
        for u, d in sorted({{(r['unit'], r[day]) for r in rows}}):
            rs, k = [r for r in rows if r['unit'] == u and r[day] == d], {{'p': {PLANT!r}, 'u': u, 'd': d}}
            if newer and (c.execute(text(newer), k).scalar() or 0) > max(r['version'] for r in rs):
                print('skip', table, u, d, 'newer version in RDS', flush=True)
                continue
            c.execute(text(delete), k)
            keep += rs
        for i in range(0, len(keep), 5000):
            c.execute(text(insert), keep[i:i + 5000])
        print(table, len(keep), 'rows', flush=True)
print('DONE', flush=True)
"""


def ship(p: dict, tag: str) -> str | None:
    """Upload the rows to S3 and launch the ECS writer through the wecom_nominations S3 + ECS path.
    Returns the S3 key, or None when there is nothing to load."""
    if not (p["bids"] or p["clear"]):
        return None
    from services.wecom_nominations import run_daily
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump({ds: p[ds] for ds in TABLES}, fh, ensure_ascii=False, default=str)
    key = f"{run_daily.S3_KEY_PREFIX}thermal_agency_{tag}.json"
    run_daily._s3_put(fh.name, key)
    run_daily._launch_writer(writer_script(run_daily.BUCKET, key))
    return key


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Load 魏桥 run folders (preview unless --ship).")
    ap.add_argument("runs", nargs="+", type=Path)
    ap.add_argument("--ship", action="store_true", help="upload to S3 and launch the ECS writer")
    ap.add_argument("--result", type=Path, help="write {rejected, stats, shipped} here")
    args = ap.parse_args(argv)
    p = build(args.runs)
    print(f"bids {p['stats']['bid_unit_days']} unit-days, clearing {p['stats']['clear_unit_days']} unit-days")
    for run_id, bad in p["rejected"].items():
        for k, why in bad.items():
            print(f"rejected {run_id}: {k} — {why}")
    key = ship(p, datetime.now().strftime("%Y%m%d-%H%M%S")) if args.ship else None
    if args.ship and key is None:
        print("nothing to load")
    if args.result:
        args.result.write_text(json.dumps({"rejected": p["rejected"], "stats": p["stats"],
                                           "shipped": key is not None}, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
