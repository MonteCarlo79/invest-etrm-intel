"""Node zone classifier: owner-editable thresholds (`zones/_分区规则.md`) and per-province
overrides (`- <substring>: type=… play=… grade=… crowding=… note=…` lines in
`zones/<省>-电网分区.md`), mirrored by Hermes into `hermes_settings`
(`zone_rules`, `zone_overrides:<省>`). Never raises on bad input: falls back to DEFAULTS / [].
Must not import from `services.*` (runs in images without it).
"""
from __future__ import annotations

import json
import re

RULES_NOTE = "zones/_分区规则.md"
RULES_KEY = "zone_rules"
OVERRIDES_KEY = "zone_overrides:{}"
ZONE_TYPES = ("负荷中心", "光伏富集", "风电富集", "平衡", "分区受限", "送出受限", "数据不足")
GRADES = ("A", "B", "C")
OVERRIDE_KEYS = ("type", "play", "grade", "crowding", "note")
DEFAULTS: dict[str, float] = {
    "separation_abs": 15,
    "export_night_gap": -10,
    "export_evening_gap": -10,
    "export_midday_gap": -20,
    "congestion_neg_share": 0.3,
    "solar_midday_gap": -20,
    "wind_evening_gap": -15,
    "wind_night_gap": -15,
    "load_evening_gap": 15,
    "load_price_gap": 5,
    "two_sided_freq": 0.10,
    "min_days": 60,
    "grade_a_rank": 75,
    "grade_b_rank": 40,
    "grade_a_min_premium": 10,
    "window_days": 90,
}
_UNIT = {"congestion_neg_share", "two_sided_freq"}
_RANK = {"grade_a_rank", "grade_b_rank"}
_POSITIVE = {"separation_abs", "min_days", "window_days"}


def _valid(key: str, v: float) -> bool:
    if key in _UNIT:
        return 0 <= v <= 1
    if key in _RANK:
        return 0 <= v <= 100
    if key in _POSITIVE:
        return v > 0
    return True


def _num(raw):
    try:
        v = float(str(raw).strip().strip("'\""))
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def parse_rules(text) -> dict:
    out = dict(DEFAULTS)
    lines = (text or "").lstrip("﻿").split("\n")  # BOM would hide the frontmatter
    if lines and lines[0].startswith("---"):
        end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
        for line in lines[1:end] if end is not None else []:
            key, sep, raw = line.partition(":")
            key = key.strip()
            if sep and key in DEFAULTS and (v := _num(raw)) is not None and _valid(key, v):
                out[key] = v
    return out


def seed_rules_text() -> str:
    fm = "\n".join(f"{k}: {v}" for k, v in DEFAULTS.items())
    return (
        f"---\nnote_type: zone_rules\nlabel: 沿用代码现值，待主人修订\n{fm}\n---\n\n"
        "# 节点分区规则\n\n"
        "上方 frontmatter 为分区判定阈值（价差单位 ¥/MWh；频率/占比 0–1；排名 0–100）。\n"
        "规则顺序：数据不足 → 送出受限 → 风电富集 → 光伏富集 → 负荷中心 → 分区受限 → 平衡。\n"
        "省份节点人工覆盖写在 `<省>-电网分区.md` 中，每行 `- <节点名子串>: type=… play=… grade=… crowding=… note=…`。\n"
    )


_LINE_RE = re.compile(r"^\s*[-*]\s+([^:：]+?)\s*[:：]\s*(\w+=.*)$")
_KEY_RE = re.compile(r"(?:^|\s)(type|play|grade|crowding|note)=")


def parse_overrides(text) -> tuple[list[dict], list[str]]:
    ov: list[dict] = []
    rejected: list[str] = []
    for line in (text or "").lstrip("﻿").split("\n"):
        m = _LINE_RE.match(line)
        if not m:
            continue
        match, rest = m.group(1).strip(), m.group(2).strip()
        toks = list(_KEY_RE.finditer(rest))
        if not toks or toks[0].start() != 0 and rest[: toks[0].start()].strip():
            rejected.append(f"{match}: 未知字段 ({rest[:30]})")
            continue
        item = {"match": match}
        for i, t in enumerate(toks):
            end = toks[i + 1].start() if i + 1 < len(toks) else len(rest)
            item[t.group(1)] = rest[t.end():end].strip()
        if "type" in item and item["type"] not in ZONE_TYPES:
            rejected.append(f"{match}: type={item['type']} 不在 {'/'.join(ZONE_TYPES)}")
        elif "grade" in item and item["grade"] not in GRADES:
            rejected.append(f"{match}: grade={item['grade']} 须为 A/B/C")
        else:
            ov.append(item)
    return ov, rejected


def _load(eng_or_conn, key: str):
    conn = None
    try:
        from sqlalchemy import text
        conn = eng_or_conn.connect() if hasattr(eng_or_conn, "connect") else eng_or_conn
        row = conn.execute(text("SELECT value FROM hermes_settings WHERE key = :k"), {"k": key}).fetchone()
        return json.loads(row[0]) if row and row[0] else None
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def load_rules(eng) -> dict:
    data = _load(eng, RULES_KEY)
    if not isinstance(data, dict):
        return dict(DEFAULTS)
    out = dict(DEFAULTS)
    for k, raw in data.items():
        if k in DEFAULTS and (v := _num(raw)) is not None and _valid(k, v):
            out[k] = v
    return out


def load_overrides(eng, province: str) -> list[dict]:
    data = _load(eng, OVERRIDES_KEY.format(province))
    return [d for d in data if isinstance(d, dict) and d.get("match")] if isinstance(data, list) else []


def load_zone_note(eng, province: str) -> str | None:
    """Raw text of hermes_settings `zone_note:<省>` (mirrored, not JSON); None on any error."""
    try:
        from sqlalchemy import text
        with eng.connect() as conn:
            row = conn.execute(text("SELECT value FROM hermes_settings WHERE key = :k"),
                               {"k": f"zone_note:{province}"}).fetchone()
        return str(row[0]) if row and row[0] else None
    except Exception:
        return None
