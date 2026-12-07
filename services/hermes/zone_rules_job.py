"""Daily mirror of the vault zone notes (thresholds + per-province overrides) into hermes_settings."""
from __future__ import annotations

import json
import logging
import re

from shared import zone_rules as zr

logger = logging.getLogger(__name__)
NOTE_CHARS = 1500
_ZONE_NOTE_RE = re.compile(r"^(.+)-电网分区\.md$")


def _connect(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                            connect_timeout=5)


def _body(text: str) -> str:
    lines = text.lstrip("﻿").split("\n")
    if lines and lines[0].startswith("---"):
        end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
        if end is not None:
            lines = lines[end + 1:]
    return "\n".join(lines).strip()


def _read_rules(vw) -> str:
    try:
        return vw._client().read_file_by_path(f"{vw.VAULT_ROOT}/{zr.RULES_NOTE}").decode("utf-8-sig")
    except Exception as exc:
        if getattr(getattr(exc, "response", None), "status_code", None) != 404:
            raise
    text = zr.seed_rules_text()
    if vw._upload_item("zones", "_分区规则.md", text, conflict_behavior="fail") is None:
        logger.warning("[zone_rules] seed upload failed: %s", getattr(vw, "last_error", None))
    return text


def mirror_zone_notes(pg_url: str) -> dict:
    """Mirror thresholds, per-province overrides and note bodies. Any read error leaves the
    previous mirror untouched. Never raises."""
    from services.knowledge_pool import vault_ledger, vault_writer as vw
    try:
        rules = zr.parse_rules(_read_rules(vw))
        client = vw._client()
        try:
            items = client.list_items(f"{vw.VAULT_ROOT}/zones") or []
        except Exception as exc:
            if getattr(getattr(exc, "response", None), "status_code", None) != 404:
                raise
            items = []
        writes = {zr.RULES_KEY: json.dumps(rules, ensure_ascii=False)}
        provinces: list[str] = []
        rejected: list[str] = []
        for it in items:
            m = _ZONE_NOTE_RE.match(it.get("name") or "")
            if not m:
                continue
            prov = m.group(1)
            text = client.read_file_by_path(f"{vw.VAULT_ROOT}/zones/{it['name']}").decode("utf-8-sig")
            ov, rej = zr.parse_overrides(text)
            rejected += [f"{prov}: {r}" for r in rej]
            writes[zr.OVERRIDES_KEY.format(prov)] = json.dumps(ov, ensure_ascii=False)
            writes[f"zone_note:{prov}"] = _body(text)[:NOTE_CHARS]
            provinces.append(prov)
        conn = _connect(pg_url)
        try:
            for k, v in writes.items():
                vault_ledger.set_setting(conn, k, v)
            for k, v in writes.items():
                if vault_ledger.get_setting(conn, k) != v:
                    return {"status": "failed", "reason": f"{k}: mirror write not confirmed by read-back",
                            "provinces": provinces, "rejected": rejected}
        finally:
            conn.close()
        return {"status": "ok", "provinces": provinces, "rejected": rejected}
    except Exception as exc:
        logger.error("[zone_rules] mirror failed: %s", exc)
        return {"status": "failed", "reason": f"{type(exc).__name__}: {exc}"[:200],
                "provinces": [], "rejected": []}
