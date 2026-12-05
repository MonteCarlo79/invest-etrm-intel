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


def _mirror_investment_assumptions(pg_url: str) -> dict:
    """Read (or seed) the note and store the parsed JSON. A non-404 read error leaves the
    previous mirror untouched. Never raises."""
    from services.knowledge_pool import vault_ledger, vault_writer as vw
    try:
        try:
            text = vw._client().read_file_by_path(f"{vw.VAULT_ROOT}/{ia.NOTE_PATH}").decode("utf-8")
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status != 404:
                logger.error("[investment_assumptions] read failed, mirror kept: %s", exc)
                return {"status": "failed", "reason": str(exc)[:200]}
            text = ia.seed_text()
            if vw._upload_item("investment", "投资假设.md", text, conflict_behavior="fail") is None:
                logger.warning("[investment_assumptions] seed upload failed: %s",
                               getattr(vw, "last_error", None))
        parsed = ia.parse_note(text)
        payload = {**parsed, "note_asof": datetime.now(timezone.utc).isoformat(), "source": "vault"}
        conn = _connect(pg_url)
        try:
            vault_ledger.set_setting(conn, ia.SETTING_KEY, json.dumps(payload, ensure_ascii=False))
        finally:
            conn.close()
        return {"status": "ok"}
    except Exception as exc:
        logger.error("[investment_assumptions] mirror failed: %s", exc)
        return {"status": "failed", "reason": f"{type(exc).__name__}: {exc}"[:200]}
