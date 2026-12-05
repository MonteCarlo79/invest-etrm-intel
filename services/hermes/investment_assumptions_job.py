"""Daily mirror of the vault investment-assumptions note into hermes_settings."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from shared import investment_assumptions as ia

logger = logging.getLogger(__name__)


def _connect(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                            connect_timeout=5)


def _store(pg_url: str, payload: dict):
    """Write the mirror and read it back (set_setting swallows errors). None on success,
    else a failed-status dict."""
    from services.knowledge_pool import vault_ledger
    value = json.dumps(payload, ensure_ascii=False)
    conn = _connect(pg_url)
    try:
        vault_ledger.set_setting(conn, ia.SETTING_KEY, value)
        if vault_ledger.get_setting(conn, ia.SETTING_KEY) != value:
            return {"status": "failed", "reason": "mirror write not confirmed by read-back"}
    finally:
        conn.close()
    return None


def _mirror_investment_assumptions(pg_url: str) -> dict:
    """Read (or seed) the note and store the parsed JSON. A non-404 read error leaves the
    previous mirror untouched. Never raises."""
    from services.knowledge_pool import vault_writer as vw
    try:
        try:
            text = vw._client().read_file_by_path(f"{vw.VAULT_ROOT}/{ia.NOTE_PATH}").decode("utf-8-sig")
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status != 404:
                logger.error("[investment_assumptions] read failed, mirror kept: %s", exc)
                return {"status": "failed", "reason": str(exc)[:200]}
            text = ia.seed_text()
            if vw._upload_item("investment", "投资假设.md", text, conflict_behavior="fail") is None:
                reason = getattr(vw, "last_error", None) or "seed upload failed"
                logger.warning("[investment_assumptions] seed upload failed: %s", reason)
                # note not (yet) readable: mirror the code defaults; a 409 means it exists, next run reads it
                err = _store(pg_url, {**ia.parse_note(text), "note_asof": None, "source": "default"})
                return err or {"status": "failed", "reason": f"seed upload failed: {reason}"[:200]}
        payload = {**ia.parse_note(text), "note_asof": datetime.now(timezone.utc).isoformat(),
                   "source": "vault"}
        return _store(pg_url, payload) or {"status": "ok"}
    except Exception as exc:
        logger.error("[investment_assumptions] mirror failed: %s", exc)
        return {"status": "failed", "reason": f"{type(exc).__name__}: {exc}"[:200]}
