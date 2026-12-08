"""136 机制竞价 auto-collection (2026-12-08).

News-screener hook: a newly ingested article whose title mentions 机制电价/竞价/电量 is run through a
forced-tool extraction (results: clearing price, volume, projects; notices: floor/cap, volume, term,
ratio limit). Rows are appended to the vault data file topics/_data/mech_auction_rows.json, and the
note topics/136机制竞价结果.md is rebuilt from it plus the 国网 summary-sheet rows
(topics/_data/mech_auction_gw.json). New rows are announced on Feishu. Vault only (KB-derived).
"""
from __future__ import annotations

import json
import logging
import re

logger = logging.getLogger(__name__)

GATE = re.compile(r"机制(电价|竞价|电量)")
DATA_AREA = "topics/_data"
ROWS_FILE = "mech_auction_rows.json"
GW_FILE = "mech_auction_gw.json"
NOTE_PATH = "topics/136机制竞价结果.md"
ALIAS = {"河北": "河北南网", "河北（冀北电网）": "冀北", "河北（河北南网）": "河北南网", "冀北电网": "冀北",
         "内蒙古（蒙西）": "蒙西", "内蒙古（蒙东）": "蒙东"}
REGIONS = [("华北", ["山西", "河北南网", "冀北", "北京", "天津", "山东", "蒙西"]), ("东北", ["辽宁", "吉林", "黑龙江", "蒙东"]),
           ("西北", ["甘肃", "宁夏", "青海", "陕西", "新疆"]), ("华东", ["上海", "江苏", "浙江", "安徽", "福建"]),
           ("华中", ["河南", "湖北", "湖南", "江西", "四川", "重庆"]), ("南方", ["广东", "广西", "云南", "贵州", "海南"])]
_NUM = re.compile(r"\d+(?:\.\d+)?")

TOOL = {"name": "submit_rows", "description": "提交文章中的机制竞价通告/结果记录",
        "input_schema": {"type": "object", "properties": {"rows": {"type": "array", "items": {"type": "object", "properties": {
            "province": {"type": "string"}, "batch": {"type": "string", "description": "如 2027年、2027年上半年、2026年第2次"},
            "kind": {"type": "string", "enum": ["结果", "通告"]},
            "tech": {"type": "string", "description": "风电/光伏/分布式光伏/集中式光伏/海上风电/全部 等"},
            "price": {"type": "string", "description": "出清机制电价 元/kWh（结果）"},
            "price_floor": {"type": "string"}, "price_cap": {"type": "string"},
            "volume": {"type": "string", "description": "机制电量规模，保留原文单位"},
            "projects": {"type": "string"}, "ratio_limit": {"type": "string"}, "term_years": {"type": "string"},
            "date": {"type": "string", "description": "公示/发布日期 YYYY-MM-DD"},
            "change": {"type": "string", "description": "原文给出的同比/环比变化"}},
            "required": ["province", "batch", "kind", "tech"]}}}, "required": ["rows"]}}
SYSTEM = ("从这篇文章中提取各省新能源机制电价竞价的「结果」（出清电价、电量、项目数）和「通告」（竞价启动：上下限、电量规模、"
          "执行期限、比例上限）。只提取标题和正文中明确写出的数字，照抄，不推算不换算；没写的字段留空。按省份、批次、技术类型各一行；"
          "跨省汇总文章中的各省数据也要逐省提取。没有机制竞价数据时提交空列表。")


def _norm_list(raw) -> list[dict]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            items = []
            for m in re.finditer(r"\{[^{}]*\}", raw):
                try:
                    items.append(json.loads(m.group(0)))
                except ValueError:
                    pass
            raw = items
    return [r for r in (raw if isinstance(raw, list) else []) if isinstance(r, dict)]


def extract_rows(title: str, text: str, date: str, api_key: str) -> list[dict]:
    from shared.anthropic_client import make_client
    resp = make_client(api_key).messages.create(
        model="claude-sonnet-4-6", max_tokens=6000, system=SYSTEM, tools=[TOOL],
        tool_choice={"type": "tool", "name": "submit_rows"},
        messages=[{"role": "user", "content": f"标题：{title}\n发布日期：{date}\n\n正文：\n{(text or '')[:14000]}"}])
    rows = []
    for b in resp.content:
        if getattr(b, "type", None) == "tool_use":
            rows = _norm_list(b.input.get("rows"))
    src = (title + "\n" + (text or "")).replace(",", "")
    for r in rows:  # numbers not found verbatim in the article are flagged, not dropped
        nums = [n for k in ("price", "price_floor", "price_cap", "volume", "projects", "ratio_limit", "term_years")
                for n in _NUM.findall(str(r.get(k) or "").replace(",", ""))]
        r["unverified"] = [n for n in nums if n not in src]
    return rows


def _key(r: dict) -> tuple:
    return (ALIAS.get(r.get("province", ""), r.get("province", "")), r.get("batch", ""), r.get("kind", ""),
            r.get("tech", ""), price(r.get("price")), num(r.get("price_floor")), num(r.get("price_cap")))


def merge_rows(store: dict, rows: list[dict], art: dict) -> int:
    """Add rows from one article to the store (dedup by province/batch/kind/tech/prices). Returns rows added."""
    arts = store.setdefault("articles", [])
    hit = next((a for a in arts if a.get("url") == art.get("url")), None)
    if not hit:
        hit = {"n": max([a["n"] for a in arts], default=0) + 1, "title": art.get("title", ""),
               "date": art.get("date", ""), "url": art.get("url", "")}
        arts.append(hit)
    have = {_key(r) for r in store.setdefault("rows", [])}
    added = 0
    for r in rows:
        if _key(r) in have:
            continue
        have.add(_key(r))
        store["rows"].append({**r, "src_n": hit["n"], "src_url": art.get("url", "")})
        added += 1
    return added


def num(s) -> str:
    return re.sub(r"元/(千瓦时|kWh)", "", str(s or "")).strip()


def price(s) -> str:
    s = num(s)
    m = re.match(r"^(\d+(?:\.\d+)?)元?/兆瓦时$", s)
    return f"{float(m.group(1)) / 1000:g}" if m else s


def vol(s) -> str:
    s = str(s or "").strip()
    m = re.match(r"^([\d.,]+)\s*(MWh|兆瓦时)$", s.replace(" ", ""))
    if m:
        mwh = float(m.group(1).replace(",", ""))
        return f"{mwh / 1e5:,.2f} 亿度（{mwh:,.0f} MWh）"
    return s.replace("亿千瓦时", " 亿度").replace("亿kWh", " 亿度")


def _yr(batch: str) -> float:
    m = re.search(r"(20\d\d)", batch or "")
    h = 0.2 if ("下半年" in batch or "第二批" in batch) else (0.1 if "上半年" in batch else 0)
    return (int(m.group(1)) if m else 0) + h


def render_note(store: dict, gw: list, dossiers: set, updated: str = "") -> str:
    res: dict[str, list] = {}
    notices: dict[str, list] = {}
    for p, yr, typ, n, mwh, pr in gw:
        if p == "北":
            continue
        res.setdefault(ALIAS.get(p, p), []).append((f"{yr} 年", typ, f"{pr:g}", f"{mwh / 1e5:,.2f} 亿度", f"{n:,}", "—", "②"))
    for r in store.get("rows", []):
        p = ALIAS.get(r["province"], r["province"])
        tag = r.get("src_tag") or f"#{r.get('src_n')}"
        if r.get("kind") == "结果" and r.get("price"):
            res.setdefault(p, []).append((r["batch"], r["tech"], price(r["price"]), vol(r.get("volume")) or "—",
                                          r.get("projects") or "—",
                                          (r.get("date") or "—") + (f"；{r['change']}" if r.get("change") else ""), tag))
        elif r.get("kind") == "通告":
            rng = "–".join(x for x in (num(r.get("price_floor")), num(r.get("price_cap"))) if x) or "—"
            notices.setdefault(p, []).append((r["batch"], r["tech"], rng, vol(r.get("volume")) or "—",
                                              r.get("ratio_limit") or "—", r.get("term_years") or "—",
                                              r.get("date") or "—", tag))

    def link(p):
        return f"[[provinces/{p}\\|{p}]]" if p in dossiers else p

    out = ["---", "note_type: topic", "topic: Q3", f"updated: {updated}", "tags: [topic, Q3, 136机制, 机制竞价]", "---", "",
           "# 136 机制竞价结果汇总（按省、按批次）", "",
           "> 各省新能源机制电价竞价的出清结果与竞价通告，每行注明来源。② 汇总表按「执行年度 × 项目类型」给出平均机制电价；"
           "#n 为文章编号（见文末）。Hermes 每日自动收录智汇光伏等来源的新文章（标注 ⚠️ 的数字未在原文中逐字找到，需核对）。"
           "相关：[[topics/Q3 136机制电价|Q3 跨省对比]] · [[topics/_index|主题总览]]", "",
           "## 跨省速览（最新一批出清，元/kWh）", "", "| 省份 | 风电 | 光伏 | 批次 |", "|---|---|---|---|"]
    for _, ps in REGIONS:
        for p in ps:
            if p not in res:
                continue
            rows = sorted(res[p], key=lambda x: -_yr(x[0]))
            w = next(((x[2], x[0]) for x in rows if "风" in x[1]), None)
            s = next(((x[2], x[0]) for x in rows if "光" in x[1] or x[1] in ("全部", "新能源")), None)
            b = max([x[1] for x in (w, s) if x], key=_yr) if (w or s) else "—"
            out.append(f"| {link(p)} | {w[0] if w else '—'} | {s[0] if s else '—'} | {b} |")
    for reg, ps in REGIONS:
        present = [p for p in ps if p in res or p in notices]
        if not present:
            continue
        out += ["", f"## {reg}"]
        for p in present:
            out += ["", f"### {p} → " + (f"[[provinces/{p}|{p}档案]]" if p in dossiers else "无档案")]
            if p in res:
                out += ["", "**出清结果**", "", "| 批次/年度 | 类型 | 机制电价（元/kWh） | 机制电量 | 项目数 | 公示/发布 | 来源 |",
                        "|---|---|---|---|---|---|---|"]
                out += [f"| {' | '.join(x)} |" for x in sorted(res[p], key=lambda x: -_yr(x[0]))]
            if p in notices:
                out += ["", "**竞价通告**", "", "| 批次 | 类型 | 上下限（元/kWh） | 电量规模 | 单项目比例上限 | 执行期限（年） | 发布 | 来源 |",
                        "|---|---|---|---|---|---|---|---|"]
                out += [f"| {' | '.join(x)} |" for x in sorted(notices[p], key=lambda x: -_yr(x[0]))]
    out += ["", "## 来源", "- ② 国网区域机制竞价情况（汇总表，2026-10-13 更新，KB #10554），不含南方电网与蒙西"]
    out += [f"- {s}" for s in store.get("fixed_sources", [])]
    out += ["", "**文章**", ""] + [f"- #{a['n']} {a['title']}（{a['date']}）{a['url']}" for a in sorted(store.get("articles", []), key=lambda a: a["n"])]
    return "\n".join(out) + "\n"


def _read_json(name: str):
    from services.hermes.province_dossier import read_dossier
    txt = read_dossier("", f"{DATA_AREA}/{name}")
    return json.loads(txt) if txt else None


def rebuild_note(store: dict) -> bool:
    from datetime import datetime, timedelta, timezone
    from services.hermes.province_dossier import DOSSIER_PROVINCES, write_note
    gw = _read_json(GW_FILE) or []
    md = render_note(store, gw, set(DOSSIER_PROVINCES), datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d"))
    return write_note(NOTE_PATH, md)


def process_article(art: dict, *, api_key: str, feishu=None, owner_open_id: str = "") -> int:
    """Hook for a newly ingested article. Returns rows added (0 when gated out or nothing new)."""
    title = art.get("title") or ""
    if not GATE.search(title):
        return 0
    from services.hermes.province_dossier import write_note
    store = _read_json(ROWS_FILE)
    if store is None:
        logger.warning("mech_auction: %s/%s unreadable — skip (never overwrite the store on a failed read)",
                       DATA_AREA, ROWS_FILE)
        return 0
    rows = extract_rows(title, art.get("body") or art.get("text") or "",
                        str(art.get("published_at") or art.get("date") or "")[:10], api_key)
    added = merge_rows(store, rows, {"title": title, "url": art.get("url", ""),
                                     "date": str(art.get("published_at") or art.get("date") or "")[:10]})
    if not added:
        return 0
    if not write_note(f"{DATA_AREA}/{ROWS_FILE}", json.dumps(store, ensure_ascii=False, indent=1)):
        return 0
    rebuild_note(store)
    if feishu and owner_open_id:
        new = store["rows"][-added:]
        lines = [f"🏷️ 机制竞价新收录（{title[:40]}）"]
        for r in new[:8]:
            what = (f"出清 {price(r.get('price'))} 元/kWh" if r.get("kind") == "结果" and r.get("price") else
                    f"通告 {num(r.get('price_floor'))}–{num(r.get('price_cap'))}".rstrip("–"))
            lines.append(f"• {ALIAS.get(r['province'], r['province'])} {r['batch']} {r['tech']}：{what}"
                         + (" ⚠️数字待核" if r.get("unverified") else ""))
        lines.append("已更新 knowledge/topics/136机制竞价结果.md")
        try:
            feishu.send_text(owner_open_id, "\n".join(lines))
        except Exception as e:  # notification is best-effort
            logger.warning("mech_auction feishu notify failed: %s", e)
    logger.info("mech_auction: %d rows added from %r", added, title[:60])
    return added
