"""Parsers for the 山东 滨州 storage result files posted in Feishu 滨州储能对接群 (2026-12-15).

Six kinds, told apart by file name (a WeCom-style " (N)" suffix is ignored):

    发电侧日前交易结果查询 (.xls, sheet 独立储能)  da       96 slots × net/发电/用电: 出力, 电量, 电价, 标签, 开停
    日内机组计划出清数据                         id_plan  15-min intraday plan from 08:00 (net unit only)
    调频市场日前出清结果 / 调频市场日内出清结果     fm_da / fm_id   24 h × net/发电/用电: 是否中标, 出清价格
    日前充放电填充模板 / …充放电状态缺省参数        status / status_default   24 hourly 运行状态

Columns are found by header text; data starts on the row after the header. Unit
滨州远凌新能源有限责任公司 → asset_code `binzhou`; a bare unit name is the net
component, (发电) gen, (用电) load. Other units are skipped and logged.
"""
from __future__ import annotations

import logging
import re
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from pathlib import Path

import xlrd

logger = logging.getLogger(__name__)

ASSETS = {"滨州远凌新能源有限责任公司": "binzhou"}
COMPONENTS = {"": "net", "(发电)": "gen", "(用电)": "load"}
KINDS = (("发电侧日前交易结果查询", "da"), ("日内机组计划出清数据", "id_plan"),
         ("调频市场日前出清结果", "fm_da"), ("调频市场日内出清结果", "fm_id"),
         ("日前充放电填充模板", "status"), ("滨州北海储能充放电状态缺省参数", "status_default"))
_UNIT_RE = re.compile(r"^(?P<unit>.+?)(?P<comp>\((?:发电|用电)\))?$")


def kind_of(file_name: str) -> str | None:
    p = Path(file_name)
    if p.suffix.lower() not in (".xls", ".xlsx"):
        return None
    stem = re.sub(r"\s*\(\d+\)$", "", p.stem.strip())
    return next((kind for prefix, kind in KINDS if stem.startswith(prefix)), None)


def read_rows(path) -> list[list]:
    """First sheet as rows of cell values (xls via xlrd, xlsx via openpyxl)."""
    path = Path(path)
    if path.suffix.lower() == ".xls":
        sh = xlrd.open_workbook(str(path)).sheet_by_index(0)
        return [list(sh.row_values(i)) for i in range(sh.nrows)]
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        return [list(r) for r in wb.worksheets[0].iter_rows(values_only=True)]
    finally:
        wb.close()


def _cell(v) -> str:
    return "" if v is None else str(v).strip()


def _num(v) -> float | None:
    s = _cell(v).replace(",", "")
    return float(s) if s else None


def _minutes(label: str) -> int:
    h, m = label.split(":")
    return int(h) * 60 + int(m)


def _table(rows: list[list], *need: str) -> tuple[dict[str, int], list[list]]:
    """Column index per header (a header cell starting with the name) and the rows below it."""
    for i, r in enumerate(rows):
        cells = [_cell(c) for c in r]
        cols = {n: next((j for j, c in enumerate(cells) if c.startswith(n)), None) for n in need}
        if None not in cols.values():
            return cols, rows[i + 1:]
    raise ValueError(f"header {need} not found")


def _unit(name) -> tuple[str, str] | None:
    """(asset_code, component) for a 机组名称, None (logged) for another unit."""
    s = _cell(name).replace("（", "(").replace("）", ")")
    if not s:
        return None
    m = _UNIT_RE.match(s)
    asset = ASSETS.get(m["unit"]) if m else None
    if asset is None:
        logger.warning("shandong results: unit %r skipped (not a known asset)", s)
        return None
    return asset, COMPONENTS[m["comp"] or ""]


def _complete(rows: list[dict], key: str, expected: list[int], what: str) -> list[dict]:
    """Keep the components whose `key` values are exactly `expected`; drop (and log) the rest."""
    by = defaultdict(list)
    for r in rows:
        by[r["asset_code"], r["component"]].append(r)
    out = []
    for (asset, comp), rs in by.items():
        got = sorted(r[key] for r in rs)
        if got != expected:
            logger.warning("shandong results: %s %s %s has %d of %d %ss - dropped",
                           what, asset, comp, len(got), len(expected), key)
            continue
        out.extend(sorted(rs, key=lambda r: r[key]))
    return out


def parse_da(rows: list[list]) -> list[dict]:
    c, data = _table(rows, "机组名称", "时刻", "出力", "电量", "电价", "标签", "开停")
    out = []
    for r in data:
        u = _unit(r[c["机组名称"]])
        if u is None:
            continue
        t = _cell(r[c["时刻"]])
        out.append({"asset_code": u[0], "component": u[1], "slot": _minutes(t) // 15, "time_label": t,
                    "mw": _num(r[c["出力"]]), "mwh": _num(r[c["电量"]]), "price": _num(r[c["电价"]]),
                    "label": _cell(r[c["标签"]]), "on_off": _cell(r[c["开停"]])})
    return _complete(out, "slot", list(range(1, 97)), "DA")


def parse_id_plan(rows: list[list]) -> list[dict]:
    c, data = _table(rows, "机组名称", "时刻", "出清计划")
    out = []
    for r in data:
        u = _unit(r[c["机组名称"]])
        if u is None:
            continue
        if u[1] != "net":
            logger.warning("shandong results: intraday plan row for %s %s skipped (net only)", *u)
            continue
        t = _cell(r[c["时刻"]])
        out.append({"asset_code": u[0], "minute_of_day": _minutes(t), "time_label": t,
                    "plan_mw": _num(r[c["出清计划"]])})
    minutes = [r["minute_of_day"] for r in out]
    if len(set(minutes)) != len(minutes):
        raise ValueError("intraday plan: duplicate time rows")
    return sorted(out, key=lambda r: r["minute_of_day"])


def parse_fm(rows: list[list]) -> list[dict]:
    c, data = _table(rows, "机组名称", "时刻", "是否中标", "出清价格")
    out = []
    for r in data:
        u = _unit(r[c["机组名称"]])
        if u is None:
            continue
        out.append({"asset_code": u[0], "component": u[1], "hour": _minutes(_cell(r[c["时刻"]])) // 60,
                    "won": _cell(r[c["是否中标"]]) == "中标", "price": _num(r[c["出清价格"]])})
    return _complete(out, "hour", list(range(1, 25)), "FM")


def parse_status(rows: list[list]) -> list[str] | None:
    """The 24 hourly 运行状态 (不充不放 / 仅充电 / 仅放电) in 时刻点 order; None unless hours 1..24."""
    c, data = _table(rows, "时刻点", "运行状态")
    by = {}
    for r in data:
        h = _cell(r[c["时刻点"]])
        if h:
            by[int(float(h))] = _cell(r[c["运行状态"]])
    return [by[h] for h in range(1, 25)] if sorted(by) == list(range(1, 25)) else None


def trading_day(kind: str, posted_at: datetime) -> date:
    """Trading day of a posted file. DA results (da, fm_da) come out after noon for the next day
    and in the morning for the same day; intraday results are same-day; declarations are D+1."""
    d = posted_at.date()
    if kind in ("da", "fm_da"):
        return d + timedelta(days=1) if posted_at.time() >= time(12, 0) else d
    if kind in ("id_plan", "fm_id"):
        return d
    if kind in ("status", "status_default"):
        return d + timedelta(days=1)
    raise ValueError(f"unknown result kind: {kind}")
