"""Write Hermes-authored markdown notes into the knowledge vault via OneDrive.

Briefings land directly in hermes/briefings/ (operational record).
Insights land in hermes/inbox/ with review_status: pending for human
review/promotion in Obsidian (Stage 4 review loop).

All functions return None on any failure — never break the chat/scheduler loop.
"""
from __future__ import annotations

import json
import logging
import re
import unicodedata
from datetime import datetime, timezone, timedelta
from typing import Optional

logger = logging.getLogger(__name__)

VAULT_ROOT = "etrm/bess-platform/knowledge"
BRIEFINGS_AREA = "hermes/briefings"
INBOX_AREA = "hermes/inbox"

_CST = timezone(timedelta(hours=8))


def _client():
    """Shared OneDriveClient or None. Isolated for tests to monkeypatch."""
    from services.hermes.onedrive_client import get_shared_onedrive_client
    return get_shared_onedrive_client()


def _slug(text: str, max_len: int = 24) -> str:
    """Filename-safe slug: keep CJK + alnum, collapse everything else to '-'."""
    text = unicodedata.normalize("NFKC", text).strip()
    out = []
    for ch in text:
        if ch.isalnum():
            out.append(ch)
        else:
            out.append("-")
    slug = re.sub(r"-{2,}", "-", "".join(out)).strip("-")
    return slug[:max_len].strip("-") or "note"


def _frontmatter(**fields) -> str:
    lines = ["---"]
    for k, v in fields.items():
        if v is None or v == "":
            continue
        lines.append(f"{k}: {v}")
    lines.append("---")
    return "\n".join(lines)


# Text of the most recent upload failure (None after a success) — callers surface it.
last_error: Optional[str] = None


def _upload_item(area: str, filename: str, text: str,
                 if_match: Optional[str] = None,
                 conflict_behavior: str = "replace") -> Optional[dict]:
    """Upload and return {"path", "etag"}; None on any failure (reason in `last_error`).
    `conflict_behavior="fail"` makes creating an existing file fail with 409."""
    global last_error
    client = _client()
    if client is None:
        last_error = "OneDrive not configured"
        logger.debug("vault write skipped (%s/%s) — OneDrive not configured", area, filename)
        return None
    folder = f"{VAULT_ROOT}/{area}"
    try:
        kw = {"if_match": if_match} if if_match else {}
        resp = client.upload_file(folder, filename, text.encode("utf-8"),
                                  conflict_behavior=conflict_behavior, **kw)
    except Exception as exc:
        last_error = f"{type(exc).__name__}: {exc}"[:300]
        logger.warning("vault note upload failed (%s/%s): %s", area, filename, exc)
        return None
    last_error = None
    etag = resp.get("eTag") if isinstance(resp, dict) else None
    return {"path": f"{area}/{filename}", "etag": etag}


def _upload(area: str, filename: str, text: str) -> Optional[str]:
    item = _upload_item(area, filename, text)
    return item["path"] if item else None


def write_briefing_note(kind: str, content: str, note_date: str = "") -> Optional[str]:
    """Write a scheduled-output note (morning briefing / daily report)."""
    if kind not in ("morning", "daily_report"):
        raise ValueError(f"unknown briefing kind: {kind}")
    now = datetime.now(tz=_CST)
    date_str = note_date or now.strftime("%Y-%m-%d")
    fm = _frontmatter(
        note_type="briefing",
        kind=kind,
        date=date_str,
        source="hermes",
        created=now.isoformat(timespec="seconds"),
    )
    return _upload(BRIEFINGS_AREA, f"{date_str}-{kind}.md", fm + "\n\n" + content.strip() + "\n")


def write_insight_note(
    category: str,
    content: str,
    source_app: str,
    province: str = "",
    confidence: str = "medium",
) -> Optional[str]:
    """Write an auto-extracted insight to the review inbox."""
    now = datetime.now(tz=_CST)
    date_str = now.strftime("%Y-%m-%d")
    slug = _slug(province + "-" + content if province else content)
    fm = _frontmatter(
        note_type="insight",
        category=category,
        province=province,
        confidence=confidence,
        source_app=source_app,
        review_status="pending",
        created=now.isoformat(timespec="seconds"),
    )
    body = fm + f"\n\n# {category}: {_slug(content, 48)}\n\n{content.strip()}\n"
    return _upload(INBOX_AREA, f"{date_str}-{now.strftime('%H%M%S')}-{slug}.md", body)


# ── Source notes (one per knowledge-base document) ───────────────────────────

def derive_channel(doc: dict) -> tuple[str, str]:
    """(channel, origin) from source_name / category / file_name."""
    source = doc.get("source_name")
    file_name = doc.get("file_name") or ""
    if source and source.startswith("feishu:"):
        return "feishu_doc", source[len("feishu:"):]
    if doc.get("category") == "futures_weekly":
        return "citic", source or ""
    if file_name.startswith("field_note_"):
        return "field_note", source or ""
    if source:
        origin = f"{source} · {file_name}" if file_name.startswith("http") else source
        return "news", origin
    return "other", ""


def _created_cst(doc: dict) -> datetime:
    dt = doc.get("created_at")
    if not isinstance(dt, datetime):
        return datetime.now(tz=_CST)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(_CST)


def _note_title(doc: dict) -> str:
    """Doc title; an untitled doc falls back to its file_name stem ("" when neither)."""
    title = " ".join((doc.get("title") or "").split())
    if title:
        return title
    name = (doc.get("file_name") or "").rstrip("/").rsplit("/", 1)[-1]
    return " ".join((name.rsplit(".", 1)[0] if "." in name else name).split())


def source_note_path(doc: dict) -> tuple[str, str]:
    """(area, filename): sources/YYYY/MM, <CST date>-<slug>-<doc_id>.md."""
    dt = _created_cst(doc)
    slug = _slug(_note_title(doc), 24)
    return f"sources/{dt:%Y/%m}", f"{dt:%Y-%m-%d}-{slug}-{doc['id']}.md"


_FREE_TEXT = {"title", "origin", "sender", "province", "category"}


def _yq(key: str, value) -> str:
    """Free-text fields are always JSON-quoted (valid single-line YAML, no type coercion)."""
    if key in _FREE_TEXT:
        return json.dumps(" ".join(str(value).split()), ensure_ascii=False)
    return str(value)


def render_source_note(doc: dict, summary: Optional[str], channel: str, origin: str,
                       sender: str = "") -> str:
    province = doc.get("province") or doc.get("region_province") or ""
    created = _created_cst(doc)
    published = doc.get("published_at")
    if hasattr(published, "strftime"):
        published = published.strftime("%Y-%m-%d")
    fields = [
        ("note_type", "source"),
        ("doc_id", doc["id"]),
        ("channel", channel),
        ("title", _note_title(doc)),
        ("province", province),
        ("category", doc.get("category") or ""),
        ("published", published or ""),
        ("origin", origin or ""),
        ("sender", sender or "未知"),
        ("created", created.isoformat(timespec="seconds")),
        ("review_status", "draft"),
    ]
    if not summary:
        fields.append(("summary", "pending"))
    lines = ["---"]
    for k, v in fields:
        if v is None or v == "":
            continue
        lines.append(f"{k}: {_yq(k, v)}")
    lines.append("---")
    title = _note_title(doc) or f"文档 {doc['id']}"
    body = [
        "\n".join(lines), "", f"# {title}", "",
        "## 摘要", "", (summary or "").strip() or "（摘要待生成）", "",
        "## 来源", "",
        f"- 渠道: {channel}",
        f"- 出处: {origin or '—'}",
        f"- 发送人: {sender or '未知'}",
        f"- 入库时间: {created.strftime('%Y-%m-%d %H:%M')} CST", "",
        "## 关联", "",
    ]
    if province:
        body.append(f"- [[provinces/{province}]]")
    if doc.get("category"):
        body.append(f"- #{doc['category']}")
    return "\n".join(body).rstrip() + "\n"


def write_source_note(doc: dict, summary: Optional[str], channel: Optional[str] = None,
                      origin: Optional[str] = None, sender: str = "") -> Optional[dict]:
    """Render and upload a source note. {"path", "etag"} or None on failure."""
    try:
        if channel is None:
            channel, derived = derive_channel(doc)
            if origin is None:
                origin = derived
        area, filename = source_note_path(doc)
        text = render_source_note(doc, summary, channel, origin or "", sender)
        return _upload_item(area, filename, text)
    except Exception as exc:
        global last_error
        last_error = f"{type(exc).__name__}: {exc}"[:300]
        logger.warning("source note write failed (doc %s): %s", doc.get("id"), exc)
        return None


INBOX_NOTE_AREA = "inbox"


def write_inbox_note(text: str, sender: str, channel: str,
                     now: Optional[datetime] = None) -> Optional[str]:
    """Save a raw quick note (记一下) to inbox/<CST YYYYMMDD-HHMMSS>-<slug>.md.

    Body is the text verbatim. Returns the vault path, or None on failure
    (reason in `last_error`). Never raises.
    """
    global last_error
    try:
        dt = (now or datetime.now(timezone.utc)).astimezone(_CST)
        stripped = re.sub(r"^\s*记一下[\s:：,，、.。]*", "", text or "")
        slug = _slug(stripped, 20)
        fields = [
            ("note_type", "inbox"),
            ("sender", _yq("sender", sender or "未知")),
            ("channel", channel),
            ("created", dt.isoformat(timespec="seconds")),
            ("review_status", "draft"),
        ]
        head = "\n".join(["---"] + [f"{k}: {v}" for k, v in fields] + ["---"])
        return _upload(INBOX_NOTE_AREA, f"{dt:%Y%m%d-%H%M%S}-{slug}.md", f"{head}\n\n{text}\n")
    except Exception as exc:
        last_error = f"{type(exc).__name__}: {exc}"[:300]
        logger.warning("inbox note write failed: %s", exc)
        return None
