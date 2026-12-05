"""Investment assumptions note (`investment/投资假设.md` in the vault) and its DB mirror.

Frontmatter `key: value` lines = global defaults; body lines `- <省>.<key>: <number>` = per-province
overrides. Hermes mirrors the note into `hermes_settings` (key `investment_assumptions`); consumers
read the mirror with `load_from_db`. Never raises on bad input: falls back to DEFAULTS.
Must not import from `services.*` (runs in images without it).
"""
from __future__ import annotations

import json
import re

NOTE_PATH = "investment/投资假设.md"
SETTING_KEY = "investment_assumptions"
DEFAULTS: dict = {
    "capex_yuan_kwh_bess": 600,
    "capex_yuan_kw_solar": 5500,
    "capex_yuan_kw_wind": 5500,
    "opex_pct_of_capex": 0,
    "hurdle_rate_pct": 8,
    "asset_life_years": 15,
}
_ALIAS = {"冀南": "河北南网"}
_OVERRIDE_RE = re.compile(r"^\s*[-*]\s*([^\s.:：]+)\.([A-Za-z0-9_]+)\s*[:：]\s*(\S+)\s*$")


def _valid(key: str, v: float) -> bool:
    if key.startswith("capex_") or key == "asset_life_years":
        return v > 0
    return v >= 0


def _num(raw):
    try:
        v = float(str(raw).strip().strip("'\""))
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def parse_note(text) -> dict:
    defaults = dict(DEFAULTS)
    overrides: dict = {}
    lines = (text or "").lstrip("\ufeff").split("\n")  # BOM would hide the frontmatter
    start = 0
    if lines and lines[0].startswith("---"):
        end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
        if end is not None:
            for line in lines[1:end]:
                key, sep, raw = line.partition(":")
                key = key.strip()
                if sep and key in DEFAULTS and (v := _num(raw)) is not None and _valid(key, v):
                    defaults[key] = v
            start = end + 1
    for line in lines[start:]:
        m = _OVERRIDE_RE.match(line)
        if not m:
            continue
        prov, key, raw = m.groups()
        v = _num(raw)
        if key in DEFAULTS and v is not None and _valid(key, v):
            overrides.setdefault(_ALIAS.get(prov, prov), {})[key] = v
    return {"defaults": defaults, "overrides": overrides}


def seed_text() -> str:
    fm = "\n".join(f"{k}: {v}" for k, v in DEFAULTS.items())
    return (
        f"---\nnote_type: investment_assumptions\nlabel: 沿用代码现值，待主人修订\n{fm}\n---\n\n"
        "# 投资假设\n\n"
        "上方 frontmatter 为全国默认值（capex 单位见键名；opex 为 capex 的年度百分比）。\n"
        "省份覆盖写在正文，每行一条，格式 `- <省>.<键>: <数字>`，例如：\n\n"
        "<!-- - 山东.capex_yuan_kwh_bess: 550 -->\n"
    )


def for_cell(assumptions: dict, province: str, key: str) -> float:
    a = assumptions or {}
    ov = (a.get("overrides") or {}).get(_ALIAS.get(province, province), {})
    if key in ov:
        return ov[key]
    d = a.get("defaults") or {}
    return d[key] if key in d else DEFAULTS[key]


def _default() -> dict:
    return {"defaults": dict(DEFAULTS), "overrides": {}, "note_asof": None, "source": "default"}


def load_from_db(eng_or_conn) -> dict:
    conn = None
    try:
        from sqlalchemy import text
        conn = eng_or_conn.connect() if hasattr(eng_or_conn, "connect") else eng_or_conn
        row = conn.execute(text("SELECT value FROM hermes_settings WHERE key = :k"),
                           {"k": SETTING_KEY}).fetchone()
        if not row or not row[0]:
            return _default()
        data = json.loads(row[0])
        if not isinstance(data, dict):
            return _default()
        return {
            "defaults": {**DEFAULTS, **(data.get("defaults") or {})},
            "overrides": data.get("overrides") or {},
            "note_asof": data.get("note_asof"),
            "source": data.get("source") or "vault",
        }
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return _default()
    finally:
        try:
            conn.close()
        except Exception:
            pass
