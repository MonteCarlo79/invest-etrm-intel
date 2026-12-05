"""Nightly librarian: one Obsidian source note per new knowledge-base doc + a daily 入库 digest.

Runs inside Hermes (ECS). One psycopg2 connection per run; every read ends its
transaction. Never raises: fatal problems come back as stats["error"].
"""
from __future__ import annotations

import json
import logging
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.parse import quote

from services.knowledge_pool import beliefs
from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_ledger as vl
from services.knowledge_pool import vault_writer as vw

logger = logging.getLogger(__name__)

MAX_NOTES = lr.DEFAULTS["max_notes"]
MAX_OWN_SUMMARIES = lr.DEFAULTS["max_own_summaries"]
START_KEY = "librarian_start"
DIGEST_KEY = "librarian_digest_through"   # upper bound of the last digest's window
INACTIVE_KEY = "librarian_inactive_listed"  # JSON list of doc ids already shown under 来源已停用
DIGEST_FROM_KEY = "librarian_digest_from"  # its lower bound (a same-day re-run rewrites in full)
SUMMARY_MAX_CHARS = 600
DAILY_AREA = "daily"

_CST = timezone(timedelta(hours=8))
_GRAPH = "https://graph.microsoft.com/v1.0"
_HAIKU = "claude-haiku-4-5-20251001"
_MAX_CHUNKS = 8
_MAX_PROMPT_CHARS = 6000
_UNCLASSIFIED = "未分类"

_DOC_COLS = ("id", "file_name", "category", "title", "created_at", "source_name",
             "province", "region_province", "published_at", "ai_summary", "active")

_Q_LEDGER_READY = "SELECT to_regclass('staging.vault_notes')"
_NEW_DOCS_FROM = (
    "FROM staging.spot_knowledge_docs d "
    "WHERE d.created_at > %s AND d.active IS DISTINCT FROM FALSE "
    "AND NOT EXISTS (SELECT 1 FROM staging.vault_notes v WHERE v.doc_id = d.id)"
)
_Q_NEW_DOCS = (
    f"SELECT {', '.join('d.' + c for c in _DOC_COLS)} {_NEW_DOCS_FROM} "
    "ORDER BY d.created_at, d.id LIMIT %s"
)
_Q_NEW_COUNT = f"SELECT COUNT(*) {_NEW_DOCS_FROM}"
_Q_SETTING = "SELECT value FROM hermes_settings WHERE key = %s"
_Q_NOW = "SELECT NOW()"
_Q_DOCS = f"SELECT {', '.join(_DOC_COLS)} FROM staging.spot_knowledge_docs WHERE id = ANY(%s)"
_Q_KP = (
    "SELECT summary_text FROM staging.kp_doc_summaries "
    "WHERE doc_id = %s AND COALESCE(summary_text, '') <> '' "
    "ORDER BY synthesized_at DESC NULLS LAST, id DESC LIMIT 1"
)
_Q_CHUNKS = (
    "SELECT chunk_text FROM staging.spot_knowledge_chunks "
    "WHERE doc_id = %s ORDER BY page_no NULLS LAST, chunk_index LIMIT 8"
)
_Q_LEDGER_ROWS = (
    "SELECT path, doc_id, channel, origin, sender, etag FROM staging.vault_notes "
    "WHERE path = ANY(%s)"
)
_Q_DIGEST = (
    "SELECT v.path, v.doc_id, v.channel, v.summary_state, d.title, "
    "COALESCE(NULLIF(d.province, ''), d.region_province), d.category, d.active "
    "FROM staging.vault_notes v LEFT JOIN staging.spot_knowledge_docs d ON d.id = v.doc_id "
    "WHERE v.doc_id IS NOT NULL AND v.written_at >= %s AND v.written_at < %s "
    "ORDER BY v.written_at, v.path"
)

_Q_INACTIVE = (
    "SELECT v.path, v.doc_id, d.title FROM staging.vault_notes v "
    "JOIN staging.spot_knowledge_docs d ON d.id = v.doc_id "
    "WHERE v.doc_id IS NOT NULL AND d.active = FALSE ORDER BY v.path"
)

_SUMMARY_PROMPT = (
    "请用中文概括以下文档，不超过120字，分两部分：\n"
    "核心观点：……\n关键数据：……（数字、电价、容量、日期；没有则写“无”）\n"
    "只依据文档内容，不要补充外部信息。\n\n{rules}文档标题：{title}\n\n{text}"
)


# ── DB helpers ───────────────────────────────────────────────────────────────

def _connect(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                            connect_timeout=5)


def _read(conn, sql, params=None) -> list:
    """Run a SELECT and end the transaction (no idle-in-transaction sessions)."""
    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        try:
            cur.close()
        except Exception:
            pass
        try:
            conn.rollback()
        except Exception:
            pass


def _ledger_ready(conn) -> bool:
    rows = _read(conn, _Q_LEDGER_READY)
    return bool(rows and rows[0][0])


def _load_docs(conn, ids) -> dict:
    if not ids:
        return {}
    return {r[0]: dict(zip(_DOC_COLS, r)) for r in _read(conn, _Q_DOCS, (list(ids),))}


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _start_ts(conn, now: datetime) -> datetime:
    """Raising read: a DB error must not reset the start (that would drop carry-over)."""
    rows = _read(conn, _Q_SETTING, (START_KEY,))
    raw = rows[0][0] if rows else None
    if raw:
        try:
            return _as_utc(datetime.fromisoformat(raw))
        except ValueError:
            logger.warning("librarian: bad %s=%r, resetting", START_KEY, raw)
    start = now - timedelta(hours=24)
    vl.set_setting(conn, START_KEY, start.isoformat())
    return start


# ── Public pieces ────────────────────────────────────────────────────────────

def select_new_docs(conn, start_ts: datetime, limit: int) -> tuple[list[dict], int]:
    """Active docs created after start_ts with no ledger row, oldest first; + overflow count.

    Raises on DB errors (dedup must never silently degrade to "nothing noted yet").
    """
    docs = [dict(zip(_DOC_COLS, r)) for r in _read(conn, _Q_NEW_DOCS, (start_ts, limit))]
    total = _read(conn, _Q_NEW_COUNT, (start_ts,))[0][0]
    return docs, max(int(total) - len(docs), 0)


def _cap(text: str) -> str:
    """Cap a stored summary at SUMMARY_MAX_CHARS, cutting at a sentence end when possible."""
    text = text.strip()
    if len(text) <= SUMMARY_MAX_CHARS:
        return text
    head = text[:SUMMARY_MAX_CHARS]
    cut = max(head.rfind(ch) for ch in "。！？!?.\n")
    head = head[:cut + 1] if cut > 0 else head
    return head.rstrip() + "…"


def resolve_summary(conn, doc: dict, client, budget: dict,
                    info: Optional[dict] = None, rules_block: str = "") -> Optional[str]:
    """kp_doc_summaries → ai_summary → own Haiku summary (budgeted) → None.

    On None, info["reason"] says why: "budget" (own summary needed but no budget or
    no LLM client — retry later), "empty" (nothing to summarise: no chunks) or "error".
    """
    info = {} if info is None else info
    try:
        rows = _read(conn, _Q_KP, (doc["id"],))
        if rows and (rows[0][0] or "").strip():
            return _cap(rows[0][0])
    except Exception as exc:
        logger.warning("librarian: kp summary read failed (doc %s): %s", doc.get("id"), exc)
    if (doc.get("ai_summary") or "").strip():
        return _cap(doc["ai_summary"])
    try:
        chunks = [r[0] for r in _read(conn, _Q_CHUNKS, (doc["id"],)) if (r[0] or "").strip()]
    except Exception as exc:
        logger.warning("librarian: chunk read failed (doc %s): %s", doc.get("id"), exc)
        info["reason"] = "error"
        return None
    if not chunks:
        info["reason"] = "empty"
        return None
    if client is None or budget.get("own", 0) <= 0:
        info["reason"] = "budget"
        return None
    budget["own"] -= 1
    text = "\n\n".join(chunks[:_MAX_CHUNKS])[:_MAX_PROMPT_CHARS]
    prompt = _SUMMARY_PROMPT.format(rules=f"{rules_block}\n\n" if rules_block else "",
                                    title=doc.get("title") or "", text=text)
    try:
        resp = client.messages.create(model=_HAIKU, max_tokens=300,
                                      messages=[{"role": "user", "content": prompt}])
        out = (resp.content[0].text or "").strip() or None
    except Exception as exc:
        logger.warning("librarian: own summary failed (doc %s): %s", doc.get("id"), exc)
        out = None
    if out is None:
        info["reason"] = "error"
    return out


def render_daily_digest(day: str, written: list[dict], overflow: int, failures: int,
                        by_channel: dict, inactive: Optional[list] = None) -> str:
    created = datetime.now(tz=_CST).isoformat(timespec="seconds")
    lines = ["---", "note_type: daily", f"date: {day}", f"created: {created}", "---", "",
             f"# {day} 入库", "", "## 概览", "",
             f"- 新笔记: {len(written)}"]
    for ch, n in sorted(by_channel.items(), key=lambda kv: (-kv[1], kv[0])):
        lines.append(f"  - {ch}: {n}")
    lines += [f"- 顺延到下次运行(超出上限): {overflow}", f"- 写入失败: {failures}", ""]

    groups: dict = {}
    for w in written:
        prov = (w.get("province") or "").strip() or _UNCLASSIFIED
        cat = (w.get("category") or "").strip() or _UNCLASSIFIED
        groups.setdefault(prov, {}).setdefault(cat, []).append(w)

    def _order(k):
        return (k == _UNCLASSIFIED, k)

    for prov in sorted(groups, key=_order):
        lines += [f"### {prov}", ""]
        for cat in sorted(groups[prov], key=_order):
            lines.append(f"#### {cat}")
            for w in groups[prov][cat]:
                target = w["path"][:-3] if w["path"].endswith(".md") else w["path"]
                title = " ".join((w.get("title") or "").split()).replace("|", "/").replace("]", ")")
                title = title or target.rsplit("/", 1)[-1]
                tags = []
                if w.get("active") is False:
                    tags.append("来源已停用")
                if w.get("summary_state") == "pending":
                    tags.append("摘要待生成")
                suffix = f" · {' · '.join(tags)}" if tags else ""
                lines.append(f"- [[{target}|{title}]] · {w.get('channel') or 'other'}{suffix}")
            lines.append("")
    if inactive:
        lines += ["## 来源已停用", ""]
        for r in inactive:
            target = r["path"][:-3] if r["path"].endswith(".md") else r["path"]
            title = " ".join((r.get("title") or "").split()).replace("|", "/").replace("]", ")")
            lines.append(f"- [[{target}|{title or target.rsplit('/', 1)[-1]}]]")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# ── Run ──────────────────────────────────────────────────────────────────────

def _remote_meta(path: str) -> dict:
    """Graph item metadata (eTag) of a vault note. Raises when it cannot be read."""
    client = vw._client()
    if client is None:
        raise RuntimeError("OneDrive not configured")
    enc = quote(f"{vw.VAULT_ROOT}/{path}", safe="/")
    return client._get(f"{_GRAPH}/me/drive/root:/{enc}", params={"$select": "eTag"})


def _remote_etag(path: str) -> Optional[str]:
    """Current eTag of a vault note via Graph. Raises when it cannot be read."""
    return _remote_meta(path).get("eTag")


def _existing_etag(path: str) -> tuple[bool, Optional[str]]:
    """(exists, eTag) of a vault note: (False, None) on a Graph 404; raises on other errors."""
    try:
        return True, _remote_meta(path).get("eTag")
    except Exception as exc:
        if getattr(getattr(exc, "response", None), "status_code", None) == 404:
            return False, None
        raise


class _Outcome:
    """Failure counter bookkeeping: bump per failure; the first success clears a stale counter,
    but once this run has failed nothing clears it (so its failures stay visible to patrol/alerts)."""

    def __init__(self, conn, stats):
        self.conn, self.stats, self.need_clear = conn, stats, True

    def ok(self):
        if self.need_clear:
            vl.clear_failures(self.conn)
            self.need_clear = False

    def fail(self, error: str, count: bool = True):
        if count:
            self.stats["failed"] += 1
        vl.bump_failure(self.conn, error)
        self.need_clear = False

    def upload_failed(self, what: str, count: bool = True):
        self.fail(f"vault upload failed ({what}): {vw.last_error or 'unknown error'}", count)

    def record(self, path, doc_id, channel, origin, sender, etag, state) -> bool:
        if vl.record(self.conn, path, doc_id, channel, origin, sender, etag, state):
            return True
        self.fail(f"ledger record failed: {path}")
        return False


def _complete_pending(conn, client, budget, outcome, stats, max_notes=MAX_NOTES,
                      rules_block: str = "") -> None:
    # Fetch past the own-summary budget: rows that need no LLM call must not starve behind it.
    pend = vl.pending_summaries(conn, max_notes)
    if not pend:
        return
    rows = {r[0]: r for r in _read(conn, _Q_LEDGER_ROWS, ([p["path"] for p in pend],))}
    docs = _load_docs(conn, {p["doc_id"] for p in pend})
    for p in pend:
        row, doc = rows.get(p["path"]), docs.get(p["doc_id"])
        if row is None:
            continue
        path, doc_id, channel, origin, sender, etag = row
        if doc is None or doc.get("active") is False:
            # Source doc gone/deactivated: nothing to complete, stop retrying.
            outcome.record(path, doc_id, channel, origin, sender, etag, "done")
            continue
        try:
            remote = _remote_etag(path)
        except Exception as exc:
            # Cannot verify the note is untouched: count it, retry next run.
            outcome.fail(f"eTag read failed ({path}): {type(exc).__name__}: {exc}"[:300])
            continue
        if not etag or remote != etag:
            # Owner edited the note: leave it alone, stop retrying.
            outcome.record(path, doc_id, channel, origin, sender, etag, "done")
            continue
        info: dict = {}
        summary = resolve_summary(conn, doc, client, budget, info, rules_block)
        if not summary:
            if info.get("reason") == "empty":
                # Nothing to summarise: keep the note as is, stop retrying.
                # "budget" and "error" (transient LLM / chunk-read failure) stay pending.
                outcome.record(path, doc_id, channel, origin, sender, etag, "done")
            continue
        area, filename = path.rsplit("/", 1)
        text = vw.render_source_note(doc, summary, channel or "other", origin or "", sender or "")
        item = vw._upload_item(area, filename, text)
        if not item:
            outcome.upload_failed(path)
            continue
        if not outcome.record(path, doc_id, channel, origin, sender, item.get("etag"), "done"):
            continue
        stats["completed"] += 1
        outcome.ok()


def _write_new(conn, docs, client, budget, outcome, stats, rules_block: str = "") -> None:
    for doc in docs:
        channel, origin = vw.derive_channel(doc)
        area, filename = vw.source_note_path(doc)
        path = f"{area}/{filename}"
        try:
            exists, etag = _existing_etag(path)
        except Exception as exc:
            outcome.fail(f"note existence check failed ({path}): {type(exc).__name__}: {exc}"[:300])
            continue
        if exists:
            # A note is already there (e.g. the owner's): never overwrite it, just ledger it.
            if outcome.record(path, doc["id"], channel, origin, "", etag, "done"):
                stats["existing"] += 1
                outcome.ok()
            continue
        summary = resolve_summary(conn, doc, client, budget, rules_block=rules_block)
        item = vw.write_source_note(doc, summary, channel=channel, origin=origin)
        if not item:
            outcome.upload_failed(f"doc {doc['id']}")
            continue
        state = "done" if summary else "pending"
        if not outcome.record(item["path"], doc["id"], channel, origin, "", item.get("etag"), state):
            continue
        stats["written"] += 1
        if state == "pending":
            stats["pending_summary"] += 1
        outcome.ok()


def _digest_rows(conn, lo: datetime, hi: datetime) -> list[dict]:
    rows = _read(conn, _Q_DIGEST, (lo, hi))
    keys = ("path", "doc_id", "channel", "summary_state", "title", "province", "category", "active")
    return [dict(zip(keys, r)) for r in rows]


def _unlisted_inactive(conn) -> tuple[list[dict], list]:
    """(ledger rows whose doc is deactivated and not yet listed, ids already listed)."""
    try:
        listed = json.loads(vl.get_setting(conn, INACTIVE_KEY) or "[]")
        if not isinstance(listed, list):
            listed = []
    except ValueError:
        listed = []
    try:
        rows = _read(conn, _Q_INACTIVE)
    except Exception as exc:
        logger.warning("librarian: inactive-source read failed: %s", exc)
        return [], listed
    fresh = [{"path": r[0], "doc_id": r[1], "title": r[2]} for r in rows if r[1] not in listed]
    return fresh, listed


def _parse_ts(raw) -> Optional[datetime]:
    try:
        return _as_utc(datetime.fromisoformat(raw)) if raw else None
    except ValueError:
        return None


def _digest_window(conn, now: datetime) -> tuple[datetime, datetime]:
    """[previous digest run, DB now). First run: now - 24 h. A re-run on the same CST
    date reuses that date's lower bound so the day's file is rewritten in full."""
    through = _parse_ts(vl.get_setting(conn, DIGEST_KEY))
    since = _parse_ts(vl.get_setting(conn, DIGEST_FROM_KEY))
    if through is None:
        lo = now - timedelta(hours=24)
    elif since is not None and through.astimezone(_CST).date() == now.astimezone(_CST).date():
        lo = since
    else:
        lo = through
    hi = _as_utc(_read(conn, _Q_NOW)[0][0])
    return lo, hi


def _write_digest(conn, now: datetime, outcome, stats) -> None:
    local = now.astimezone(_CST)
    day = f"{local:%Y-%m-%d}"
    lo, hi = _digest_window(conn, now)
    written = _digest_rows(conn, lo, hi)
    by_channel = dict(Counter(w.get("channel") or "other" for w in written))
    inactive, listed = _unlisted_inactive(conn)
    text = render_daily_digest(day, written, stats["overflow"], stats["failed"], by_channel,
                               inactive)
    filename = f"{day}-入库.md"
    item = vw._upload_item(DAILY_AREA, filename, text)
    if not item:
        outcome.upload_failed(f"{DAILY_AREA}/{filename}", count=False)
        return
    stats["digest_path"] = item["path"]
    if inactive:
        vl.set_setting(conn, INACTIVE_KEY,
                       json.dumps(sorted(set(listed) | {r["doc_id"] for r in inactive})))
    vl.set_setting(conn, DIGEST_FROM_KEY, lo.isoformat())
    vl.set_setting(conn, DIGEST_KEY, hi.isoformat())
    outcome.ok()


def run(pg_url: str, api_key: str, now: Optional[datetime] = None, client=None) -> dict:
    stats = {"written": 0, "pending_summary": 0, "failed": 0, "overflow": 0,
             "completed": 0, "existing": 0, "digest_path": None}
    now = _as_utc(now) if now else datetime.now(timezone.utc)
    conn = None
    try:
        conn = _connect(pg_url)
        if not _ledger_ready(conn):
            stats["error"] = "staging.vault_notes missing — librarian not started"
            logger.warning("librarian: %s", stats["error"])
            return stats
        if client is None:
            try:
                from shared.anthropic_client import is_llm_available, make_client
                if is_llm_available(api_key):
                    client = make_client(api_key)
            except Exception as exc:
                logger.warning("librarian: no LLM client, notes stay pending: %s", exc)
                client = None
        start = _start_ts(conn, now)
        rules = lr.load_rules()
        block = lr.prompt_block(rules)
        budget = {"own": rules.params["max_own_summaries"]}
        outcome = _Outcome(conn, stats)
        _complete_pending(conn, client, budget, outcome, stats, rules.params["max_notes"], block)
        stats["beliefs"] = beliefs.merge_reviewed(conn)
        for err in stats["beliefs"].get("errors") or []:
            outcome.fail(f"认知合并: {err}"[:300])
        sync_err = (stats["beliefs"].get("sync") or {}).get("error")
        if sync_err:
            outcome.fail(f"认知同步: {sync_err}"[:300], count=False)
        docs, stats["overflow"] = select_new_docs(conn, start, rules.params["max_notes"])
        _write_new(conn, docs, client, budget, outcome, stats, block)
        _write_digest(conn, now, outcome, stats)
    except Exception as exc:
        logger.exception("librarian run failed")
        stats["error"] = f"{type(exc).__name__}: {exc}"[:300]
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    logger.info("librarian: %s", stats)
    return stats
