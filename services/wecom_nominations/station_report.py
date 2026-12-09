"""场站日报 parser — 电价日报 / 运营统计 files from the 蒙西 BESS station group.

Each sheet built on the 「储能日报」 template yields one row per station and day. The row holds the meter's daily
charge, discharge and own-use, the conversion rate, the station-reported 当日价差收益, the fault list, and the
96-point block (nominated MW, actual MW, node price). Layouts differ by station, so every field is found by its
label text, never by a fixed row or column. Sheets whose station or date cannot be read are skipped, never guessed.
The management-summary format (内蒙储能项目报告) is skipped too.
Spec: docs/superpowers/specs/2026-12-09-station-daily-report-ingest-design.md
"""
from __future__ import annotations

import datetime as dt
import logging
import re
from pathlib import Path

logger = logging.getLogger(__name__)

STATIONS = {"景蓝乌尔图": "suyou", "悦杭独贵": "hangjinqi", "景通四益堂": "siziwangqi",
            "裕昭沙子坝": "gushanliang", "景怡查干哈达": "bameng", "远景乌拉特": "wulate",
            "旭纯哈乐": "wuchuan", "景敖乌珠日": "alashan"}
WAN_KWH_TO_MWH = 10.0
_DATE_RE = re.compile(r"(\d{4})\D+(\d{1,2})\D+(\d{1,2})")
_LABELS = {
    "charge_mwh": re.compile(r"^日充电量"), "discharge_mwh": re.compile(r"^日放电量"),
    "aux_mwh": re.compile(r"站用电"), "conversion_pct": re.compile(r"转换率"),
    "cycles_text": re.compile(r"充/放电次数"), "spread_revenue_yuan": re.compile(r"^当日价差收益"),
}
_MAX_FAULTS = 20


# ── workbook → rows of cell values ────────────────────────────────────────────

def _sheets(path: Path) -> list[tuple[str, list[list]]]:
    if path.suffix.lower() == ".xls":
        import xlrd
        book = xlrd.open_workbook(str(path))
        out = []
        for sh in book.sheets():
            rows = []
            for i in range(sh.nrows):
                row = []
                for j in range(sh.ncols):
                    c = sh.cell(i, j)
                    if c.ctype == xlrd.XL_CELL_DATE:
                        v = xlrd.xldate_as_datetime(c.value, book.datemode)
                        row.append(v.time() if c.value < 1 else v)
                    elif c.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
                        row.append(None)
                    else:
                        row.append(c.value)
                rows.append(row)
            out.append((sh.name, rows))
        return out
    import openpyxl
    wb = openpyxl.load_workbook(str(path), read_only=True, data_only=True)
    try:
        return [(ws.title, [list(r) for r in ws.iter_rows(values_only=True)]) for ws in wb.worksheets]
    finally:
        wb.close()


# ── field helpers ─────────────────────────────────────────────────────────────

def _num(v) -> float | None:
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).strip().replace(",", ""))
    except ValueError:
        return None


_KNOWN_LABEL = re.compile(r"^(日期|电站名称|值班人员|日充电量|日放电量|周充电量|周放电量|月累|充/放电次数|"
                          r"日充放电转换率|场站容量|综合站用电|损耗电量|当日价差收益|当日放电量)")


def _right_of(row: list, i: int):
    """The first non-empty cell right of a label; None when that cell is itself a label (blank value)."""
    for v in row[i + 1:]:
        if v is not None and str(v).strip() != "":
            return None if isinstance(v, str) and _KNOWN_LABEL.search(v.strip()) else v
    return None


def _label_value(rows: list[list], pattern: re.Pattern):
    for row in rows[:40]:
        for i, c in enumerate(row):
            if isinstance(c, str) and pattern.search(c.strip()):
                return _right_of(row, i)
    return None


def _station(rows: list[list]) -> str | None:
    name = _label_value(rows, re.compile(r"^电站名称"))
    if not isinstance(name, str):
        return None
    for key, code in STATIONS.items():
        if key in name:
            return code
    return None


def _as_date(v) -> dt.date | None:
    if isinstance(v, dt.datetime):
        return v.date()
    if isinstance(v, dt.date):
        return v
    m = _DATE_RE.search(str(v or ""))
    if not m:
        return None
    try:
        return dt.date(int(m[1]), int(m[2]), int(m[3]))
    except ValueError:
        return None


def _report_date(rows: list[list]) -> dt.date | None:
    """The 「日期」 on the 「电站名称」 row, otherwise the first 「日期」 whose value parses.
    Some sheets carry a side table whose header also reads 「日期」."""
    label = re.compile(r"^日期")
    station_rows = [r for r in rows[:40]
                    if any(isinstance(c, str) and c.strip().startswith("电站名称") for c in r)]
    for row in station_rows + rows[:40]:
        for i, c in enumerate(row):
            if isinstance(c, str) and label.search(c.strip()):
                d = _as_date(_right_of(row, i))
                if d is not None:
                    return d
    return None


def _classify(header: str | None) -> str | None:
    h = (header or "").replace("\n", "")
    if "偏差" in h or "合" in h or "收益" in h or "均价" in h:    # 偏差 / subtotal (收益合, 实际充放合) / 均价
        return "ignore"
    if "节点电价" in h or "电价" in h:
        return "price"
    if "实际" in h:
        return "actual"
    if "申报" in h or "日前出清" in h or "出清" in h:
        return "nominated"
    return None


def _curve(rows: list[list]) -> list[dict]:
    start = next((k for k, r in enumerate(rows)
                  if any(isinstance(c, dt.time) for c in r[:2])), None)
    if start is None:
        return []
    t_col = next(i for i, c in enumerate(rows[start][:2]) if isinstance(c, dt.time))
    body = [r for r in rows[start:] if len(r) > t_col and isinstance(r[t_col], dt.time)][:96]
    if len(body) != 96:
        logger.warning("station_report: curve block has %d time rows (need 96) — no 96-pt rows", len(body))
        return []
    header = rows[start - 1] if start > 0 else []
    width = max(len(r) for r in body)
    cols = [j for j in range(t_col + 1, width) if any(_num(r[j]) is not None for r in body if j < len(r))]
    kinds = {j: _classify(header[j] if j < len(header) else None) for j in cols}
    # Unnamed columns before the first labelled price/deviation column take the 「储能日报」 template order
    # (申报 → 实际 → 节点电价), skipping kinds a header already supplies.
    stop = min([j for j in cols if kinds[j] in ("price", "ignore")], default=width)
    # Columns right of the first price/deviation column are never curve data (阿拉善 09-29..11-18
    # carries 收益 | 收益合 | 实际充放合 | 均价 there).
    first_price = min([j for j in cols if kinds[j] == "price"], default=None)
    for j in cols:
        if j > stop and not (kinds[j] == "price" and j == first_price):
            kinds[j] = "ignore"
    missing = [k for k in ("nominated", "actual", "price") if k not in kinds.values()]
    for j, kind in zip([j for j in cols if kinds[j] is None and j < stop], missing):
        kinds[j] = kind
    price_cols = [j for j in cols if kinds[j] == "price"]
    if not price_cols:
        return []
    out = []
    for slot, r in enumerate(body, start=1):
        def total(kind):
            vals = [_num(r[j]) for j in cols if kinds[j] == kind and j < len(r)]
            vals = [v for v in vals if v is not None]
            return sum(vals) if vals else None
        out.append({"slot": slot, "nominated_mw": total("nominated"), "actual_mw": total("actual"),
                    "node_price": _num(r[price_cols[0]]) if price_cols[0] < len(r) else None})
    return out


def _faults(rows: list[list]) -> list[str]:
    start = next((k for k, r in enumerate(rows)
                  if any(isinstance(c, str) and "故障明细" in c for c in r)), None)
    if start is None:
        return []
    out = []
    for r in rows[start + 1:]:
        text = next((str(c).strip() for c in r if isinstance(c, str) and str(c).strip()), None)
        if not text or text in {"/", "故障名称"} or text.startswith("影响收益"):
            continue
        out.append(text[:200])
        if len(out) >= _MAX_FAULTS:
            break
    return out


def _sheet_row(rows: list[list], source: str) -> dict | None:
    code, day = _station(rows), _report_date(rows)
    if code is None or day is None:
        return None
    rec = {"asset_code": code, "report_date": day, "source_file": source}
    for field, pat in _LABELS.items():
        v = _label_value(rows, pat)
        if field == "cycles_text":
            rec[field] = None if v is None else str(v).strip()
            continue
        n = _num(v)
        if field in ("charge_mwh", "discharge_mwh", "aux_mwh") and n is not None:
            n *= WAN_KWH_TO_MWH
        if field == "conversion_pct" and n is not None and n <= 1.5:
            n *= 100.0
        rec[field] = n
    rec["faults"] = _faults(rows)
    rec["points"] = _plausible(_curve(rows), rec.get("discharge_mwh"), code, day)
    return rec


METER_TOLERANCE = 0.25


def _plausible(points: list[dict], meter_mwh, code, day) -> list[dict]:
    """Keep the curve only when its discharge is within ±25 % of the meter's 日放电量 (catches columns
    mis-assigned by layout drift). No meter reading → curve kept."""
    if not points or not meter_mwh:
        return points
    curve_mwh = sum(max(p["actual_mw"] or 0.0, 0.0) for p in points) * 0.25
    if abs(curve_mwh - meter_mwh) > METER_TOLERANCE * meter_mwh:
        logger.warning("station_report: %s %s curve discharge %.0f MWh vs meter %.0f MWh — curve dropped",
                       code, day, curve_mwh, meter_mwh)
        return []
    return points


_FILE_MD = re.compile(r"【(\d{1,2})月(\d{1,2})日】")


def file_date(name: str, year: int) -> dt.date | None:
    """Date in a report filename: 【MM月DD日】 (year from the sheet) or YYYY.MM.DD / YYYY-MM.DD / YYYY-MM-DD."""
    m = _DATE_RE.search(name)
    try:
        if m:
            return dt.date(int(m[1]), int(m[2]), int(m[3]))
        m = _FILE_MD.search(name)
        return dt.date(year, int(m[1]), int(m[2])) if m else None
    except ValueError:
        return None


def _file_station(name: str) -> str | None:
    for key, code in STATIONS.items():
        if key in name:
            return code
    return None


def parse_station_report(path, filename: str | None = None) -> list[dict]:
    """One dict per identifiable station sheet; [] for summary-format or unreadable files.

    When the filename names a station, only that station's sheets are taken. Some workbooks embed stale
    copies of other stations' sheets: 远景乌拉特's 2026-11-30 file carries 景怡查干哈达/四益堂 sheets dated
    2026-02-08."""
    path = Path(path)
    name = filename or path.name
    only = _file_station(name)
    out = []
    try:
        sheets = _sheets(path)
    except Exception as exc:
        logger.warning("station_report: cannot open %s: %s", path.name, exc)
        return []
    for title, rows in sheets:
        try:
            rec = _sheet_row(rows, name)
        except Exception as exc:
            logger.warning("station_report: %s / %s failed: %s", path.name, title, exc)
            continue
        if rec is None:
            logger.info("station_report: %s / %s skipped (no station or date)", path.name, title)
            continue
        if only and rec["asset_code"] != only:
            logger.info("station_report: %s / %s is a %s sheet in a %s file — ignored",
                        name, title, rec["asset_code"], only)
            continue
        rec["file_date"] = file_date(name, rec["report_date"].year)
        if rec["file_date"] and rec["file_date"] != rec["report_date"]:
            logger.info("station_report: %s sheet date %s ≠ filename date %s", name, rec["report_date"],
                        rec["file_date"])
        out.append(rec)
    return out


# ── Storage ───────────────────────────────────────────────────────────────────

DDL = """
CREATE TABLE IF NOT EXISTS marketdata.bess_station_daily_report (
    asset_code          TEXT NOT NULL,
    report_date         DATE NOT NULL,
    charge_mwh          DOUBLE PRECISION,
    discharge_mwh       DOUBLE PRECISION,
    aux_mwh             DOUBLE PRECISION,
    conversion_pct      DOUBLE PRECISION,
    cycles_text         TEXT,
    spread_revenue_yuan DOUBLE PRECISION,
    faults              JSONB,
    source_file         TEXT,
    parsed_at           TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (asset_code, report_date)
);
CREATE TABLE IF NOT EXISTS marketdata.bess_station_96 (
    asset_code   TEXT NOT NULL,
    report_date  DATE NOT NULL,
    slot         SMALLINT NOT NULL,
    nominated_mw DOUBLE PRECISION,
    actual_mw    DOUBLE PRECISION,
    node_price   DOUBLE PRECISION,
    PRIMARY KEY (asset_code, report_date, slot)
);
"""
DAILY_UPSERT = """
INSERT INTO marketdata.bess_station_daily_report
    (asset_code, report_date, charge_mwh, discharge_mwh, aux_mwh, conversion_pct, cycles_text,
     spread_revenue_yuan, faults, source_file, parsed_at)
VALUES (:asset_code, :report_date, :charge_mwh, :discharge_mwh, :aux_mwh, :conversion_pct, :cycles_text,
        :spread_revenue_yuan, CAST(:faults AS JSONB), :source_file, now())
ON CONFLICT (asset_code, report_date) DO UPDATE SET
    charge_mwh = EXCLUDED.charge_mwh, discharge_mwh = EXCLUDED.discharge_mwh, aux_mwh = EXCLUDED.aux_mwh,
    conversion_pct = EXCLUDED.conversion_pct, cycles_text = EXCLUDED.cycles_text,
    spread_revenue_yuan = EXCLUDED.spread_revenue_yuan, faults = EXCLUDED.faults,
    source_file = EXCLUDED.source_file, parsed_at = now()
"""
POINTS_UPSERT = """
INSERT INTO marketdata.bess_station_96 (asset_code, report_date, slot, nominated_mw, actual_mw, node_price)
VALUES (:asset_code, :report_date, :slot, :nominated_mw, :actual_mw, :node_price)
ON CONFLICT (asset_code, report_date, slot) DO UPDATE SET
    nominated_mw = EXCLUDED.nominated_mw, actual_mw = EXCLUDED.actual_mw, node_price = EXCLUDED.node_price
"""
_DAILY_KEYS = ("asset_code", "report_date", "charge_mwh", "discharge_mwh", "aux_mwh", "conversion_pct",
               "cycles_text", "spread_revenue_yuan", "faults", "source_file")


def dedupe_reports(rows: list[dict]) -> list[dict]:
    """One report per (station, day): a file whose filename date matches wins, then the newest file."""
    def rank(r):   # a file whose name carries the same date beats a newer mismatched copy (「副本」)
        return (r.get("file_date") in (None, r["report_date"]), r.get("source_mtime", 0))
    best: dict[tuple, dict] = {}
    for r in rows:
        key = (r["asset_code"], r["report_date"])
        if key not in best or rank(r) >= rank(best[key]):
            best[key] = r
    return list(best.values())


def to_db_rows(reports: list[dict]) -> tuple[list[dict], list[dict]]:
    import json
    daily, points = [], []
    for r in reports:
        day = r["report_date"].isoformat()
        rec = {k: r.get(k) for k in _DAILY_KEYS}
        rec["report_date"] = day
        rec["faults"] = json.dumps(r.get("faults") or [], ensure_ascii=False)
        daily.append(rec)
        points += [{"asset_code": r["asset_code"], "report_date": day, **p} for p in r.get("points") or []]
    return daily, points
