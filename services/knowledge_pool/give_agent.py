"""Harvest `## 给 agent` items from the owner's work-lane notes into the weekly 认知 draft.

The owner's day-job notes live in OneDrive `ETRM/bess-platform/work/<lane>/` (not in the vault,
not in git). Notes in the training lanes end with a section like

    ## 给 agent
    - [correction] investment 陕西 2026-12 系统运行费 is 0.1149, not 0.0196 (source)
    - [rule] trading T = 附件三 fixed schedule (since 2026-12-06)

Each new item becomes a tickable line in the weekly 认知 draft; once the owner ticks it and marks
the draft reviewed, the existing merge puts it on a 认知 page and mirrors it to agent_memory.

Only the four training lanes are read; HR (03) and management (09) are never listed.
Items already harvested are remembered by content hash in the vault state file.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

logger = logging.getLogger(__name__)

WORK_ROOT = "etrm/bess-platform/work"
LANES = ("01_trading", "04_investment_policy", "05_asset_management", "07_group_power_price")
STATE_AREA = "hermes/_state"
STATE_FILE = "give_agent_seen.json"
RECENT_DAYS = 35          # only notes modified this recently are read
MAX_ITEMS = 30
PAGE = {"investment": "工作反馈-投资", "trading": "工作反馈-交易"}
CONF = {"correction": "高", "rule": "高", "decision": "高", "outcome": "高", "belief": "中"}

_HEAD = re.compile(r"(?m)^##\s*给\s*agent\s*$")
_ITEM = re.compile(r"^\s*-\s*\[(correction|rule|decision|outcome|belief)\]\s*"
                   r"(investment\+trading|trading\+investment|investment|trading)?\s*(.+)$", re.I)


def parse_items(text: str) -> list[dict]:
    """Items of the `## 给 agent` section (to the next `## ` heading). Agent defaults to investment."""
    m = _HEAD.search(text or "")
    if not m:
        return []
    body = text[m.end():]
    nxt = re.search(r"(?m)^## ", body)
    out = []
    for line in (body[:nxt.start()] if nxt else body).split("\n"):
        im = _ITEM.match(line)
        if not im:
            continue
        kind, agent, stmt = im.group(1).lower(), (im.group(2) or "investment").lower(), " ".join(im.group(3).split())
        agents = ["investment", "trading"] if "+" in agent else [agent]
        for a in agents:
            out.append({"kind": kind, "agent": a, "statement": stmt})
    return out


def item_hash(it: dict) -> str:
    return hashlib.sha1(f"{it['kind']}|{it['agent']}|{it['statement']}".encode()).hexdigest()[:12]


def route(it: dict, provinces: list[str]) -> str:
    """认知 page stem: investment items with a dossier province → 省份-<p>; else the lane page."""
    if it["agent"] == "investment":
        from services.hermes.province_dossier import dossier_name
        for p in provinces:
            if p in it["statement"]:
                name = dossier_name(p)
                if name:
                    return f"省份-{name}"
    return PAGE[it["agent"]]


def _recent(entry: dict, since: datetime) -> bool:
    ts = entry.get("lastModifiedDateTime") or ""
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")) >= since
    except ValueError:
        return True


def load_seen(client, vault_root: str) -> set[str]:
    try:
        raw = client.read_file_by_path(f"{vault_root}/{STATE_AREA}/{STATE_FILE}")
        return set(json.loads(raw.decode("utf-8")).get("seen", []))
    except Exception:
        return set()


def save_seen(seen: set[str]) -> bool:
    from services.knowledge_pool import vault_writer as vw
    body = json.dumps({"seen": sorted(seen)}, ensure_ascii=False, indent=0)
    return vw._upload_item(STATE_AREA, STATE_FILE, body) is not None


def harvest(client, vault_root: str, now: Optional[datetime] = None) -> tuple[list[dict], list[str]]:
    """New items from the training lanes → (items with page/source/hash, errors). Never raises."""
    from services.hermes.research_prep import PROVINCES
    now = now or datetime.now(timezone.utc)
    since = now - timedelta(days=RECENT_DAYS)
    seen = load_seen(client, vault_root)
    items, errors = [], []
    for lane in LANES:
        try:
            listing = client.list_items(f"{WORK_ROOT}/{lane}")
        except Exception as exc:
            if getattr(getattr(exc, "response", None), "status_code", None) != 404:
                errors.append(f"{lane}: {type(exc).__name__}")
            continue
        for e in sorted(listing, key=lambda x: x.get("name", "")):
            name = e.get("name", "")
            if "folder" in e or not name.endswith(".md") or name == "CLAUDE.md" or not _recent(e, since):
                continue
            src = f"work/{lane}/{name}"
            try:
                text = client.read_file_by_path(f"{WORK_ROOT}/{lane}/{name}").decode("utf-8", "replace")
            except Exception as exc:
                errors.append(f"{src}: {type(exc).__name__}")
                continue
            for it in parse_items(text):
                h = item_hash(it)
                if h in seen or any(x["hash"] == h for x in items):
                    continue
                items.append(dict(it, hash=h, source=src, page=route(it, PROVINCES),
                                  confidence=CONF[it["kind"]]))
    return items[:MAX_ITEMS], errors
