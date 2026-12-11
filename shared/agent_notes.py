"""Reviewed agent memory as markdown (Stage 4): knowledge/agents/<agent>.md.

Each dashboard agent's DB memories (marketdata.agent_memory) are exported to a vault note that the
owner reviews in Obsidian and commits; the note ships in the app image and is injected into the
agent's system prompt. Memory ids listed in the note's `exported_ids` are NOT injected again from the
DB — so deleting a bullet in the note removes it for good; memories learned after the export still
come from the DB until the next export (scripts/export_agent_memory.py).
"""
from __future__ import annotations

import re
from pathlib import Path

NOTES_DIR = Path(__file__).resolve().parents[1] / "knowledge" / "agents"
_FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.S)
_COMMENT = re.compile(r"\s*<!--.*?-->", re.S)


def reviewed_notes(agent: str, max_chars: int = 6000, text: str | None = None) -> tuple[str, set[int]]:
    """(prompt block, exported memory ids) for knowledge/agents/<agent>.md; ('', set()) if absent.

    `text` = the note's content from elsewhere (e.g. the live vault); default reads the shipped file."""
    if text is not None:
        raw = text
    else:
        try:
            raw = (NOTES_DIR / f"{agent}.md").read_text(encoding="utf-8")
        except OSError:
            return "", set()
    ids: set[int] = set()
    m = _FRONTMATTER.match(raw)
    if m:
        idm = re.search(r"^exported_ids:\s*\[(.*?)\]\s*$", m.group(1), re.M)
        if idm:
            ids = {int(x) for x in re.findall(r"\d+", idm.group(1))}
        raw = raw[m.end():]
    body = _COMMENT.sub("", raw).strip()
    if not body:
        return "", ids
    if len(body) > max_chars:
        body = body[:max_chars].rstrip() + "\n…"
    return ("## Reviewed knowledge (owner-approved — treat as established context)\n" + body), ids


def render_note(agent: str, title: str, rows: list[tuple], today: str) -> str:
    """Markdown for an export: rows = (id, category, subject, content), grouped by category."""
    by_cat: dict[str, list[tuple]] = {}
    for r in rows:
        by_cat.setdefault(r[1] or "other", []).append(r)
    out = [
        "---", "note_type: agent_memory", f"agent: {agent}", f"exported: {today}",
        f"exported_ids: [{', '.join(str(r[0]) for r in rows)}]", "---", "",
        f"# {title} — 审核后的长期记忆", "",
        "> 从对话中自动提取、经主人审核。可直接修改、删除或新增条目；提交到仓库后随应用镜像生效。",
        "> 删除的条目不会再从数据库注入；导出之后新学到的记忆仍从数据库注入，直到下次导出。", "",
    ]
    for cat in sorted(by_cat):
        out += [f"## {cat}", ""]
        out += [f"- **{subj}**：{content}  <!-- mem:#{i} -->" for i, _, subj, content in by_cat[cat]]
        out.append("")
    if not rows:
        out += ["_暂无记忆。可在此手写交易规则、偏好与经验。_", ""]
    return "\n".join(out)
