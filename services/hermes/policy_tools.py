"""Shared agent tools: owner-reviewed province dossiers + monthly 系统运行费.

Used by the headless Strategist (market_agent_bridge) and the headless Quant (bess_map).
"""
from __future__ import annotations

import json
import os

TOOLS = [
    {
        "name": "get_province_dossier",
        "description": (
            "Owner-reviewed province market dossier (vault note): rules, capacity price, "
            "系统运行费, storage economics, policy changes, field intelligence. Sections: "
            "Q1–Q16 (Q7 储能价差与调频收益, Q8 系统运行费, ...). Takes precedence over "
            "search_reference_docs snippets. Chinese province names, e.g. 陕西, 河北南网, 蒙西."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "province": {"type": "string"},
                "sections": {"type": "array", "items": {"type": "string"},
                             "description": "Optional section ids or keywords, e.g. ['Q7','Q8']. Omit for the whole dossier."},
            },
            "required": ["province"],
        },
    },
    {
        "name": "get_sysopfee",
        "description": (
            "Monthly 系统运行费 (代理购电价格表 系统运行费折合度电, 元/kWh) by province from "
            "province_sysopfee_monthly, with source file and ingest date. Chinese province names "
            "(陕西, 河北南网, 冀北, 深圳, 蒙西, ...). A month that is not returned has no data."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "provinces":   {"type": "array", "items": {"type": "string"}},
                "start_month": {"type": "string", "description": "YYYY-MM"},
                "end_month":   {"type": "string", "description": "YYYY-MM"},
            },
            "required": [],
        },
    },
]
NAMES = {t["name"] for t in TOOLS}

PROMPT_RULES = (
    "For a province's rules, policy, capacity price (容量电价/容量补偿), 系统运行费 or storage "
    "economics, call get_province_dossier FIRST (owner-reviewed; it wins over KB snippets), then "
    "search the KB only for detail the dossier lacks. For monthly 系统运行费 values, call "
    "get_sysopfee; if the month is not returned, say there is no data — never substitute another "
    "month, a forecast, or a KB figure."
)

# Appended by every headless agent (Strategist, Quant, Trader) — run 3 of the test set (2026-12-10)
# showed confident causal stories built from general knowledge when tools returned nothing decisive.
GROUNDING_RULES = (
    "FIELD RECORDS: a dossier's 现场情报 section is the owner's own field record — use it, cite it "
    "as 主人现场记录, and prefer it over KB snippets.\n"
    "CAUSES: when asked why something happened (a price going to zero, a value looking high), state "
    "a cause only if a tool result shows it; otherwise say 数据中未能确定原因 and list what data would "
    "establish it — never fill the gap with general market knowledge.\n"
    "SPREADS: a province-wide RT daily max−min is a price range, not a storage spread. For storage "
    "spread or revenue use realised station or capture-adjusted figures, and say whether a quoted "
    "figure includes subsidies or capacity compensation."
)


def run(name: str, inputs: dict, pg_url: str = "") -> dict:
    """Execute one of TOOLS; returns a JSON-serialisable dict."""
    if name == "get_province_dossier":
        from services.hermes.province_dossier import dossier_for_tool
        return dossier_for_tool(inputs.get("province", ""), inputs.get("sections"))
    if name == "get_sysopfee":
        from services.hermes.sysopfee_etl import read_sysopfee
        url = (pg_url or os.environ.get("PGURL") or os.environ.get("DATABASE_URL", "")).replace(
            "postgresql+psycopg2://", "postgresql://")
        rows = read_sysopfee(url,
                             inputs.get("provinces"), inputs.get("start_month"), inputs.get("end_month"))
        return {"count": len(rows), "rows": rows}
    return {"error": f"Unknown tool: {name}"}


def agent_notes_block(agent: str) -> str:
    """Prompt block from knowledge/agents/<agent>.md: the live vault copy (owner edits in Obsidian
    apply without a rebuild), falling back to the copy shipped in the image."""
    from shared.agent_notes import reviewed_notes
    live = ""
    try:
        from services.hermes.province_dossier import read_dossier
        live = read_dossier("", f"agents/{agent}.md")
    except Exception:
        pass
    return reviewed_notes(agent, text=live or None)[0]


def run_json(name: str, inputs: dict, pg_url: str = "") -> str:
    try:
        return json.dumps(run(name, inputs, pg_url), ensure_ascii=False, default=str)
    except Exception as exc:
        return json.dumps({"error": f"{type(exc).__name__}: {exc}"})
