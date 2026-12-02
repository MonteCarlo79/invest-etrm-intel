"""Weekly "what I learned" digest and the owner review loop (Stage-4 memory).

- weekly_digest_text(): the week's new insights (numbered by id), knowledge-base intake by source,
  and the news screener's daily intake — sent to the owner on Feishu every Sunday evening.
- apply_review(): owner replies 「记住 12 15」 → those insights are appended to the reviewed vault note
  hermes/memory/approved_insights.md; 「忘记 13」 → deactivated (no longer recalled).
- approved_memory_context(): the reviewed note, injected into every conversation's system prompt.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

_CST = timezone(timedelta(hours=8))
MEMORY_AREA = "hermes/memory"
MEMORY_FILE = "approved_insights.md"
_MEMORY_MAX_CHARS = 3000
_CACHE: dict = {"t": 0.0, "text": ""}
REVIEW_RE = re.compile(r"^\s*(记住|忘记)\s*([0-9][0-9\s,，、]*)$")


def _conn(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url, options="-c statement_timeout=60000")


def weekly_digest_text(pg_url: str, days: int = 7) -> str:
    with _conn(pg_url) as c, c.cursor() as cur:
        cur.execute(
            "SELECT id, category, subject, content FROM hermes.insights "
            "WHERE active AND created_at > now() - %s * interval '1 day' ORDER BY id", (days,))
        insights = cur.fetchall()
        cur.execute(
            """SELECT CASE
                   WHEN source_name IN (SELECT name FROM hermes.news_sources) THEN '新闻采集'
                   WHEN source_name LIKE 'feishu:%%' THEN '飞书同步'
                   WHEN file_name ~ '^https?://' THEN '转发链接'
                   ELSE '其他文件' END, count(*)
               FROM staging.spot_knowledge_docs
               WHERE active AND created_at > now() - %s * interval '1 day' GROUP BY 1 ORDER BY 2 DESC""",
            (days,))
        intake = cur.fetchall()
        cur.execute(
            """SELECT (created_at AT TIME ZONE 'Asia/Shanghai')::date d, count(*)
               FROM staging.spot_knowledge_docs
               WHERE source_name IN (SELECT name FROM hermes.news_sources)
                 AND created_at > now() - %s * interval '1 day' GROUP BY 1""", (days,))
        news_by_day = dict(cur.fetchall())

    today = datetime.now(_CST).date()
    lines = [f"🧠 本周学习摘要（{(today - timedelta(days=days - 1)).isoformat()} → {today.isoformat()}）", ""]
    lines.append("📚 新增知识库文档：" + ("、".join(f"{k} {n}" for k, n in intake) if intake else "无"))
    news_days = [news_by_day.get(today - timedelta(days=i), 0) for i in range(days - 1, -1, -1)]
    lines.append(f"📰 新闻采集（近{days}日逐日入库）：{' / '.join(map(str, news_days))}"
                 + ("  ⚠️ 本周未采集到任何新闻" if not any(news_days) else ""))
    lines.append("")
    if insights:
        lines.append(f"💡 本周新记住的要点（{len(insights)}条）：")
        for i, cat, subj, content in insights[:40]:
            lines.append(f"#{i} [{cat}] {subj}：{content}")
        if len(insights) > 40:
            lines.append(f"…另有 {len(insights) - 40} 条")
        lines += ["", "回复「记住 12 15」→ 写入长期记忆（每次对话都会参考）；"
                      "「忘记 13」→ 删除。未处理的保留在待审记忆中，仅按相关性调用。"]
    else:
        lines.append("💡 本周没有提取到新的要点。")
    return "\n".join(lines)


def _vault_client():
    from services.hermes.onedrive_client import get_shared_onedrive_client
    return get_shared_onedrive_client()


def _read_memory_note() -> str:
    from services.knowledge_pool.vault_writer import VAULT_ROOT
    client = _vault_client()
    if client is None:
        return ""
    try:
        return client.read_file_by_path(f"{VAULT_ROOT}/{MEMORY_AREA}/{MEMORY_FILE}").decode("utf-8", "replace")
    except Exception:
        return ""  # first write creates it


def apply_review(pg_url: str, text: str) -> str | None:
    """Handle 「记住 …」/「忘记 …」. Returns the reply, or None when `text` is not a review command."""
    m = REVIEW_RE.match(text or "")
    if not m:
        return None
    verb, ids = m.group(1), sorted({int(x) for x in re.findall(r"\d+", m.group(2))})
    with _conn(pg_url) as c, c.cursor() as cur:
        cur.execute("SELECT id, category, subject, content FROM hermes.insights WHERE id = ANY(%s) AND active",
                    (ids,))
        rows = cur.fetchall()
        if not rows:
            return f"没有找到这些编号的要点：{' '.join(map(str, ids))}"
        if verb == "忘记":
            cur.execute("UPDATE hermes.insights SET active = FALSE WHERE id = ANY(%s)", ([r[0] for r in rows],))
            c.commit()
            return f"🗑️ 已删除 {len(rows)} 条：" + "；".join(r[2] for r in rows)
    from services.knowledge_pool.vault_writer import _upload
    existing = _read_memory_note() or "# Hermes 长期记忆（主人审核通过）\n\n"
    stamp = datetime.now(_CST).strftime("%Y-%m-%d")
    added = [f"- [{cat}] {subj}：{content}  <!-- #{i} {stamp} -->" for i, cat, subj, content in rows
             if f"#{i} " not in existing]
    if not added:
        return "这些要点已经在长期记忆里了。"
    if _upload(MEMORY_AREA, MEMORY_FILE, existing.rstrip("\n") + "\n" + "\n".join(added) + "\n") is None:
        return "⚠️ 写入长期记忆失败（OneDrive 不可用），稍后再试。"
    _CACHE["t"] = 0.0
    return f"✅ 已写入长期记忆 {len(added)} 条：" + "；".join(r[2] for r in rows)


def approved_memory_context() -> str:
    """The reviewed memory note for system-prompt injection ('' when none). Cached 15 min."""
    if time.time() - _CACHE["t"] > 900:
        text = _read_memory_note()
        if len(text) > _MEMORY_MAX_CHARS:  # keep the newest lines
            text = "…\n" + text[-_MEMORY_MAX_CHARS:]
        _CACHE.update(t=time.time(), text=text)
    return _CACHE["text"]
