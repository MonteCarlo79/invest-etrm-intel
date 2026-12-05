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
    # Wind/solar revenue mix (owner's note only; 0 = all volume sold at spot).
    "mlt_share_pct_wind": 0,
    "mlt_price_yuan_mwh_wind": 0,
    "mechanism_volume_share_pct_wind": 0,
    "mechanism_price_yuan_mwh_wind": 0,
    "mlt_share_pct_solar": 0,
    "mlt_price_yuan_mwh_solar": 0,
    "mechanism_volume_share_pct_solar": 0,
    "mechanism_price_yuan_mwh_solar": 0,
}
_MIX_ASSETS = {"wind": "风电", "solar": "光伏"}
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
    notes: list[str] = []
    for asset in _MIX_ASSETS:
        keys = _mix_keys(asset)
        # Provinces first, against the raw defaults, so a province price can
        # complete a default share; the validated four are pinned in the override.
        for prov, ov in overrides.items():
            if any(k in ov for k in keys):
                vals, n = _check_mix({k: ov.get(k, defaults[k]) for k in keys}, asset, prov)
                ov.update(vals)
                notes += n
        vals, n = _check_mix({k: defaults[k] for k in keys}, asset, "默认")
        defaults.update(vals)
        notes += n
    return {"defaults": defaults, "overrides": overrides, "notes": notes}


def _mix_keys(asset: str) -> tuple:
    return (f"mechanism_volume_share_pct_{asset}", f"mechanism_price_yuan_mwh_{asset}",
            f"mlt_share_pct_{asset}", f"mlt_price_yuan_mwh_{asset}")


def _check_mix(vals: dict, asset: str, scope: str) -> tuple[dict, list[str]]:
    """Validate one asset's 机制/中长期 pairs: a share > 0 without a price > 0
    falls back to 0; then any share > 100 or share sum > 100 sets both shares
    to 0. Returns (validated values, notes)."""
    ms_k, mp_k, ls_k, lp_k = _mix_keys(asset)
    out = {k: float(v) for k, v in vals.items()}
    label = f"{scope} {_MIX_ASSETS[asset]}"
    notes = []
    for share, price, name in ((ms_k, mp_k, "机制电量"), (ls_k, lp_k, "中长期")):
        if out[share] > 0 and out[price] <= 0:
            notes.append(f"{label}：{name}比例 {out[share]:g}% 未填电价，按 0 计")
            out[share] = 0.0
    if out[ms_k] > 100 or out[ls_k] > 100 or out[ms_k] + out[ls_k] > 100:
        notes.append(f"{label}：机制 {out[ms_k]:g}% + 中长期 {out[ls_k]:g}% 超过 100%，均按 0 计")
        out[ms_k] = out[ls_k] = 0.0
    return out, notes


def revenue_mix(assumptions: dict, province: str, asset: str) -> dict:
    """Validated revenue mix of one province × wind/solar (reads only that
    asset's keys): shares in pct, prices in ¥/MWh, plus ``notes``."""
    keys = _mix_keys(asset)
    vals, notes = _check_mix({k: _raw(assumptions, province, k) for k in keys}, asset, province)
    ms, mp, ls, lp = (vals[k] for k in keys)
    return {"mechanism_pct": ms, "mechanism_price": mp, "mlt_pct": ls, "mlt_price": lp,
            "spot_pct": 100.0 - ms - ls, "notes": notes}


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
    for asset in _MIX_ASSETS:
        keys = _mix_keys(asset)
        if key in keys:
            mix = revenue_mix(assumptions, province, asset)
            return mix[("mechanism_pct", "mechanism_price", "mlt_pct", "mlt_price")[keys.index(key)]]
    return _raw(assumptions, province, key)


def _raw(assumptions: dict, province: str, key: str) -> float:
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
            "notes": data.get("notes") or [],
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
