"""守则: the owner-editable librarian rules note (`librarian/守则.md` in the vault).

Frontmatter `key: value` lines carry tunable parameters (code defaults below); the body is
free text injected into the librarian's LLM prompts. Hermes seeds the note when absent and
afterwards changes it only by read-modify-write with a Graph If-Match precondition.
Never raises: any read problem falls back to the defaults.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional
from urllib.parse import quote

from services.knowledge_pool import vault_writer as vw

logger = logging.getLogger(__name__)

RULES_PATH = "librarian/守则.md"
DEFAULTS = {"max_notes": 300, "max_own_summaries": 60,
            "belief_min_confidence": "medium", "belief_max_items": 25}
_CONFIDENCE = ("high", "medium", "low")
PROPOSED_HEADING = "## 待确认规则"
_GRAPH = "https://graph.microsoft.com/v1.0"

_SEED_BODY = (
    "## 关注重点\n- (写下你最关心的省份、主题、数据类型)\n\n"
    "## 归档规则\n- (哪些文档该归到哪个专题/省份)\n\n"
    "## 可信来源\n- (优先采信的来源)\n\n"
    "## 不可信来源\n- (需要谨慎或忽略的来源)\n\n"
    "## 摘要风格\n- (摘要的详略、术语、侧重点)\n\n"
    f"{PROPOSED_HEADING}\n"
)


@dataclass
class Rules:
    params: dict
    body: str
    etag: Optional[str]


def _seed_text() -> str:
    fm = "\n".join(f"{k}: {v}" for k, v in DEFAULTS.items())
    return f"---\nnote_type: librarian_rules\n{fm}\n---\n\n# 整理守则\n\n{_SEED_BODY}"


def parse_rules(text: str) -> tuple[dict, str]:
    """(params, body). Missing/invalid values and unparsable frontmatter fall back to DEFAULTS."""
    params = dict(DEFAULTS)
    body = text or ""
    if body.startswith("---"):
        lines = body.split("\n")
        end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
        if end is not None:
            for line in lines[1:end]:
                key, sep, raw = line.partition(":")
                key, raw = key.strip(), raw.strip().strip("'\"")
                if not sep or key not in DEFAULTS:
                    continue
                if key == "belief_min_confidence":
                    if raw in _CONFIDENCE:
                        params[key] = raw
                else:
                    try:
                        val = int(raw)
                    except ValueError:
                        continue
                    if key == "belief_max_items" and not 1 <= val <= 99:
                        continue
                    if val > 0:
                        params[key] = val
            body = "\n".join(lines[end + 1:])
    return params, body.strip()


def _fetch() -> Optional[tuple[str, Optional[str]]]:
    """(text, eTag) of the rules note; None on a Graph 404. Raises on any other error.
    The eTag is read before the content, so a concurrent edit can only make If-Match fail."""
    client = vw._client()
    if client is None:
        raise RuntimeError("OneDrive not configured")
    full = f"{vw.VAULT_ROOT}/{RULES_PATH}"
    try:
        meta = client._get(f"{_GRAPH}/me/drive/root:/{quote(full, safe='/')}",
                           params={"$select": "eTag"})
        raw = client.read_file_by_path(full)
    except Exception as exc:
        if getattr(getattr(exc, "response", None), "status_code", None) == 404:
            return None
        raise
    return raw.decode("utf-8", errors="replace"), meta.get("eTag")


def _split(path: str) -> tuple[str, str]:
    area, filename = path.rsplit("/", 1)
    return area, filename


def load_rules() -> Rules:
    """Current 守则 (seeding the default note when absent); defaults on any error."""
    try:
        got = _fetch()
        if got is None:
            # "fail": never clobber a note the owner created between the read and this write.
            item = vw._upload_item(*_split(RULES_PATH), _seed_text(), conflict_behavior="fail")
            if not item:
                if "409" in (vw.last_error or ""):
                    logger.info("librarian rules: seed skipped, note created meanwhile")
                else:
                    logger.warning("librarian rules: seed upload failed: %s", vw.last_error)
            return Rules(dict(DEFAULTS), "", item.get("etag") if item else None)
        text, etag = got
        params, body = parse_rules(text)
        return Rules(params, body, etag)
    except Exception as exc:
        logger.warning("librarian rules: read failed, using defaults: %s", exc)
        return Rules(dict(DEFAULTS), "", None)


def append_proposed_rule(rule: str, today: str) -> Optional[str]:
    """Add `- [待确认 <today>] <rule>` under `## 待确认规则`; None on conflict/failure."""
    try:
        got = _fetch()
        if got is None:
            return None
        text, etag = got
        if not etag:
            return None
        line = f"- [待确认 {today}] {' '.join(rule.split())}"
        lines = text.rstrip("\n").split("\n")
        idx = next((i for i, ln in enumerate(lines) if ln.strip() == PROPOSED_HEADING), None)
        if idx is None:
            lines += ["", PROPOSED_HEADING, line]
        else:
            nxt = next((j for j in range(idx + 1, len(lines)) if lines[j].startswith("#")),
                       len(lines))
            ins = nxt
            while ins > idx + 1 and not lines[ins - 1].strip():
                ins -= 1
            lines.insert(ins, line)
        item = vw._upload_item(*_split(RULES_PATH), "\n".join(lines) + "\n", if_match=etag)
        return item["path"] if item else None
    except Exception as exc:
        logger.warning("librarian rules: append proposed rule failed: %s", exc)
        return None


def prompt_block(rules: Rules, max_chars: int = 3000) -> str:
    if not (rules.body or "").strip():
        return ""
    header = ("## 主人的整理守则\n"
              "(标记为 待确认 的行只是提议，尚未生效。)\n")
    return (header + rules.body.strip())[:max_chars]
