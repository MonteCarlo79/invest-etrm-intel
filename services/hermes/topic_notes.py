"""Cross-province topic notes (vault topics/Qn <label>.md), built from the province dossiers.

For each of the 16 research topics, the matching "## Qn" section of every province dossier is
collected and Sonnet writes a comparison note: a province table (key mechanism / number / source),
comparative observations that use only those sections, and the provinces with no coverage.
Vault only (quotes KB content) — never committed to git.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

AREA = "topics"
_CST = timezone(timedelta(hours=8))
_SECTION = re.compile(r"^## (Q\d+)\b.*$", re.M)

_SYSTEM = """你是电力市场分析师，正在把各省市场档案中「{qid} {label}」一节汇总为跨省对比笔记。
只能使用下面各省档案的原文，不得引入任何外部或训练知识；数字照抄，不推算，不换算。

输出 Markdown（不要一级标题，不要前言）：

## 对比表
| 省份 | 关键机制/数字 | 时点/状态 | 来源 |
|---|---|---|---|
每个有实质内容的省一行；省份写成 [[provinces/省名|省名]]；来源照抄档案里的《文档名》；
档案标注「⚠️待核实」或「（旧）」的保留标注。同一省多条要点可合并为一行，用「；」分隔。

## 观察
3–6 条跨省对比结论（谁高谁低、机制差异、趋势），每条点名所依据的省份；只基于上表内容。

## 未覆盖
列出档案中该节为「知识库未覆盖/未提供/未披露」或无此节的省份（一行，逗号分隔）。
"""


def split_sections(dossier: str) -> dict[str, str]:
    """{'Q1': section text, ...} from a dossier's '## Qn ...' headings (other ## sections end a block)."""
    out: dict[str, str] = {}
    heads = list(re.finditer(r"^## .*$", dossier, re.M))
    for i, h in enumerate(heads):
        m = _SECTION.match(h.group(0))
        if not m:
            continue
        end = heads[i + 1].start() if i + 1 < len(heads) else len(dossier)
        out[m.group(1)] = dossier[h.end():end].strip().strip("-").strip()
    return out


def topic_input(qid: str, sections: dict[str, dict[str, str]]) -> str:
    parts = []
    for prov, secs in sections.items():
        parts.append(f"### {prov}\n{secs.get(qid) or '（档案无此节）'}")
    return "\n\n".join(parts)


def note_path(qid: str, label: str) -> str:
    return f"{AREA}/{qid} {label.replace('/', '、')}.md"


def build_topic_note(qid: str, label: str, sections: dict[str, dict[str, str]], api_key: str) -> str:
    from shared.anthropic_client import make_client
    resp = make_client(api_key).messages.create(
        model="claude-sonnet-4-6", max_tokens=8000,
        system=_SYSTEM.format(qid=qid, label=label),
        messages=[{"role": "user", "content": topic_input(qid, sections)}],
    )
    now = datetime.now(_CST)
    return (f"---\nnote_type: topic\ntopic: {qid}\nupdated: {now:%Y-%m-%d}\ntags: [topic, {qid}]\n---\n\n"
            f"# {qid} {label} — 跨省对比\n\n"
            f"> 由 27 份省份档案的「{qid}」一节汇总（{now:%Y-%m-%d}）；事实以各省档案及其来源为准。"
            f"返回 [[topics/_index|主题总览]] · [[provinces/_index|省份档案]]\n\n"
            + resp.content[0].text.strip() + "\n")


def build_all(api_key: str, only: list[str] | None = None) -> list[str]:
    from services.hermes.province_dossier import DOSSIER_PROVINCES, read_dossier, write_note
    from services.hermes.research_prep import TOPICS
    sections = {p: split_sections(read_dossier(p)) for p in DOSSIER_PROVINCES}
    status = []
    for qid, label, _ in TOPICS:
        if only and qid not in only:
            continue
        try:
            ok = write_note(note_path(qid, label), build_topic_note(qid, label, sections, api_key))
            status.append(f"{qid} {'ok' if ok else 'WRITE FAILED'}")
        except Exception as e:  # one topic failing must not stop the rest
            logger.warning("topic note %s failed: %s", qid, e)
            status.append(f"{qid} ERROR {e!r}"[:200])
    return status
