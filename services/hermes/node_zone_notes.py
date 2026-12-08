"""Per-province node zone notes (knowledge/nodes/<省>-节点分区.md) from a weekly_brief row."""
from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

NOTES_AREA = "nodes"


def _f(v) -> str:
    return "—" if v is None else f"{float(v):.1f}"


def _c(v) -> str:
    return str(v).replace("|", "\\|").replace("\r", " ").replace("\n", " ")


def _rows(entries, changed: bool = False) -> list[str]:
    head = ["| 节点 | 类型 | 打法 | 评级 | 依据 | 价值分位 | 2h价差 | 午间差 | 晚峰差 | 夜间差 |"
            + (" 旧→新 |" if changed else ""),
            "|---|---|---|---|---|---|---|---|---|---|" + ("---|" if changed else "")]
    return head + [
        f"| {_c(e.get('node_name'))} | {_c(e.get('zone_type'))} | {_c(e.get('play') or '—')} "
        f"| {_c(e.get('grade') or '—')} "
        f"| {_c(e.get('basis') or 'inferred')} "
        f"| {_f(e.get('value_rank_pct'))} | {_f(e.get('spread_2h_yuan_mwh'))} | {_f(e.get('midday_gap'))} "
        f"| {_f(e.get('evening_gap'))} | {_f(e.get('night_gap'))} |"
        + (f" {e.get('prev_grade') or '—'}→{e.get('grade') or '—'} |" if changed else "")
        for e in entries]


def render_province_note(prov: str, data: dict, asof: str) -> str:
    asof = data.get("asof") or asof
    wd = data.get("window_days")
    wd = wd if wd is not None else "—"
    out = ["---", "note_type: node_zones", f"province: {prov}", f"asof: {asof}",
           "review_status: draft", "---", "", f"# {prov} 节点分区", "",
           f"分区类型与评级：按近{wd}天节点电价推断（inferred）；owner_note 标注的为主人覆盖；数值为实测（measured）。",
           f"本笔记每周自动重写；修改请写入 [[zones/{prov}-电网分区]]", "",
           "## 分区计数", "", "| 类型 | 节点数 |", "|---|---|"]
    out += [f"| {k} | {v} |" for k, v in (data.get("counts") or {}).items()]
    g = data.get("grades") or {}
    out += ["", "评级：" + " · ".join(f"{k} {g.get(k, '—')}" for k in "ABC"), ""]
    for title, key in (("评级最高节点", "top"), ("受限/回避节点（送出受限、风电富集）", "bottom")):
        out += [f"## {title}", ""] + (_rows(data.get(key) or []) if data.get(key) else ["无"]) + [""]
    out += ["## 评级变动", ""]
    ch = data.get("changed") or []
    out += _rows(ch, True) if ch else ["无"]
    out += ["", f"相关：[[zones/{prov}-电网分区]] · [[provinces/{prov}]]", "",
            "接入容量与备案排队：无数据", ""]
    return "\n".join(out)


def write_province_notes(row: dict) -> str | None:
    """Write one note per province in content['nodes']. Never raises; returns an error
    string naming the failed provinces, or None."""
    nodes = (row.get("content") or {}).get("nodes") or {}
    if not nodes:
        return None
    from services.knowledge_pool import vault_writer as vw
    asof = ((row.get("stages") or {}).get("zones") or {}).get("asof") or str(row.get("week_end") or "")
    failed = []
    for prov, data in nodes.items():
        try:
            item = vw._upload_item(NOTES_AREA, f"{prov}-节点分区.md", render_province_note(prov, data, asof))
            if item is None:
                failed.append(f"{prov}（{getattr(vw, 'last_error', None) or 'unknown'}）")
        except Exception as exc:
            logger.warning("[node_zone_notes] %s failed: %s", prov, exc)
            failed.append(f"{prov}（{type(exc).__name__}）")
    return ("节点笔记写入失败：" + "、".join(failed))[:300] if failed else None
