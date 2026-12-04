"""Province market dossiers — one living markdown note per power market (all 27 spot markets).

Vault (OneDrive, also an Obsidian vault): knowledge/provinces/<省>.md, owned by the owner.
- First build writes the dossier directly. Weekly rebuilds go to provinces/_drafts/<省>-<date>.md and
  the owner replies 「采纳 <省>」 to apply (old version kept in provinces/_archive/).
- Hermes injects the dossier whenever a message names the province (dossier_context()).

Content = data snapshot (database, deterministic) + 16-topic sections drafted by Sonnet from the
province's own knowledge-base excerpts (research_prep), every fact with source and date.
"""
from __future__ import annotations

import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

# Every market with a spot price series (spot_prices_hourly). Weekly rebuild only when the KB has
# new documents for the province since the dossier's `updated` date (keeps Sonnet calls near zero).
DOSSIER_PROVINCES = [
    "山西", "河北南网", "山东", "蒙西", "辽宁", "吉林", "黑龙江", "蒙东", "甘肃", "宁夏", "青海", "陕西", "新疆",
    "江苏", "浙江", "安徽", "福建", "河南", "湖北", "湖南", "江西", "四川", "广东", "广西", "云南", "贵州", "海南",
]
AREA = "provinces"
_CST = timezone(timedelta(hours=8))
_CACHE: dict[str, tuple[float, str]] = {}
ADOPT_RE = re.compile(r"^\s*采纳\s*(\S{2,4})\s*$")


def _num(v, nd=1):
    try:
        f = float(v)
        return "—" if math.isnan(f) else f"{f:,.{nd}f}"
    except (TypeError, ValueError):
        return "—"


MIN_THEO_FOR_CAPTURE = 50.0  # 元/MWh/天 — below this the capture ratio is noise (四川 2026-11: 36 → −0.27)


def capture_text(theo, cap, days) -> str:
    base = f"理论收益 {_num(theo)} 元/MWh/天；"
    try:
        low = float(theo) < MIN_THEO_FOR_CAPTURE
    except (TypeError, ValueError):
        low = False
    if low:
        return base + f"理论收益低于 {MIN_THEO_FOR_CAPTURE:.0f}，无实质套利空间，捕获率不具意义（{days} 天）"
    return base + f"捕获率 {_num(cap, 2)}（Σ实现/Σ理论，ols_fundamentals_v1，{days} 天）"


def data_snapshot(province: str, pg_url: str) -> str:
    """Deterministic database facts (no LLM)."""
    import psycopg2
    rows: list[tuple[str, str, str]] = []
    with psycopg2.connect(pg_url, options="-c statement_timeout=30000") as c, c.cursor() as cur:
        def one(sql, args):
            try:
                cur.execute(sql, args)
                return cur.fetchone()
            except Exception as e:  # keep the snapshot partial rather than failing the dossier
                c.rollback()
                logger.warning("dossier snapshot query failed (%s): %s", province, e)
                return None

        r = one("""WITH d AS (SELECT datetime::date AS d_day, avg(rt_price) rt, avg(da_price) da,
                                     max(rt_price) - min(rt_price) spread
                              FROM marketdata.spot_prices_hourly
                              WHERE province = %s AND datetime > now() - interval '30 days' GROUP BY 1)
                   SELECT max(d_day), avg(rt), avg(da), avg(spread), count(rt) FROM d""", (province,))
        if r and r[0]:
            rows.append(("现货价格（近30天）", f"实时均价 {_num(r[1])} / 日前均价 {_num(r[2])} 元/MWh；"
                         f"实时日内峰谷差均值 {_num(r[3])} 元/MWh（实时价 {r[4]} 天）", f"spot_prices_hourly，截至 {r[0]}"))
        # Pooled capture = Σrealized / Σtheoretical (as bess-map Province Ranking). A mean of daily
        # ratios is dominated by flat-price days (蒙西 2026-11: −0.32 vs pooled +0.32). NaN must be
        # excluded with <> 'NaN' — in Postgres NaN = NaN is TRUE, so x = x does not filter it.
        r = one("""SELECT max(date), avg(theoretical_profit_per_mwh_day) FILTER (WHERE theoretical_profit_per_mwh_day <> 'NaN'),
                          sum(CASE WHEN realized_profit_per_mwh_day <> 'NaN' THEN realized_profit_per_mwh_day ELSE 0 END)
                            / NULLIF(sum(theoretical_profit_per_mwh_day) FILTER (WHERE theoretical_profit_per_mwh_day <> 'NaN'), 0),
                          count(*)
                   FROM marketdata.bess_capture_daily
                   WHERE province = %s AND duration_h = 4 AND model = 'ols_fundamentals_v1'
                     AND date > current_date - 30""", (province,))
        if r and r[0]:
            rows.append(("4h储能套利（近30天）", capture_text(r[1], r[2], r[3]), f"bess_capture_daily，截至 {r[0]}"))
        r = one("""SELECT effective_date, cap_comp_yuan_kw, peak_duration_hours, status, notes
                   FROM marketdata.province_cap_comp
                   WHERE (province = %s OR province LIKE %s) AND cap_comp_yuan_kw IS NOT NULL
                   ORDER BY effective_date DESC, notes IS NULL LIMIT 1""", (province, f"%（{province}）"))
        if r:
            rows.append(("容量补偿", f"{_num(r[1], 4)}（单位见来源：元/kW·年 或 元/kWh 放电补偿）"
                         + (f"；{r[4]}" if r[4] else ""), f"province_cap_comp，生效 {r[0]}，{r[3]}"))
        r = one("""SELECT effective_date, fr_price_yuan_kw_h, fr_pool_billion_yuan, status
                   FROM marketdata.province_fr_market WHERE province = %s
                   ORDER BY effective_date DESC LIMIT 1""", (province,))
        if r:
            rows.append(("调频市场", f"调频价格 {_num(r[1], 2)}；资金池 {_num(r[2], 2)} 亿元",
                         f"province_fr_market，{r[0]}，{r[3]}"))
        r = one("""SELECT year_month, fee_yuan_kwh FROM public.province_sysopfee_monthly
                   WHERE province = %s ORDER BY year_month DESC LIMIT 1""", (province,))
        if r:
            rows.append(("系统运行费", f"{_num(r[1], 4)} 元/kWh", f"province_sysopfee_monthly，{r[0]}"))
        r = one("""SELECT year_month, wind_mw, solar_mw, thermal_mw, bess_mw
                   FROM marketdata.province_installed_monthly WHERE province = %s
                   ORDER BY year_month DESC LIMIT 1""", (province,))
        if r:
            rows.append(("装机（MW）", f"风电 {_num(r[1], 0)} / 光伏 {_num(r[2], 0)} / 火电 {_num(r[3], 0)} / "
                         f"储能 {_num(r[4], 0)}", f"province_installed_monthly，{r[0]}"))
    if not rows:
        return "_数据库中暂无该省结构化数据。_"
    return "\n".join(["| 指标 | 数值 | 来源 |", "|---|---|---|"] + [f"| {a} | {b} | {s} |" for a, b, s in rows])


_DRAFT_SYSTEM = """你是电力市场分析师，为{prov}维护一份市场档案（dossier）。只能使用下面提供的知识库摘录，
禁止使用任何外部或训练知识陈述事实。按《省份调研主线框架》Q1–Q16 输出 Markdown：

## Q1 装机/电量/外来电/储能基本盘
- 事实要点（具体数字/机制/时点）。每条末尾注明来源：（《文档名》，入库 YYYY-MM-DD）
...（依次 Q1–Q16，标题与下方列表一致）

规则：
1. 只写摘录中明确出现的事实；数字照抄，不推算。
2. 同一主题摘录互相矛盾时，两条都列出并标注「⚠️待核实」。
3. 摘录中没有该主题信息时，只写一行：「- 知识库未覆盖」。
4. 文档明显过时（2024年及以前）的事实，标注「（旧）」。
5. 摘录中的日期是入库日期，不是发布日期；文件发布时点只在标题或正文写明时注明。
6. 不要输出一级标题或前言，直接从「## Q1」开始；每个主题最多 6 条，保持精炼。
7. 最后输出「## 开放问题」：列出 5–10 个需要现场或后续资料确认的具体问题。
主题顺序：
{topics}
"""


def _draft_sections(province: str, pg_url: str, api_key: str) -> str:
    from services.hermes.research_prep import TOPICS, research_prep_context
    from shared.anthropic_client import make_client
    excerpts = research_prep_context(f"{province}调研", pg_url, max_chars=20000)
    topics = "\n".join(f"Q{i + 1} {t[1]}" for i, t in enumerate(TOPICS))
    resp = make_client(api_key).messages.create(
        model="claude-sonnet-4-6", max_tokens=12000,
        system=_DRAFT_SYSTEM.format(prov=province, topics=topics),
        messages=[{"role": "user", "content": excerpts}],
    )
    return resp.content[0].text.strip()


def build_dossier(province: str, pg_url: str, api_key: str) -> str:
    now = datetime.now(_CST)
    body = _draft_sections(province, pg_url, api_key)
    text = (f"---\nnote_type: province_dossier\nprovince: {province}\nupdated: {now:%Y-%m-%d}\n"
            f"tags: [province, {province}]\n---\n\n# {province} 电力市场档案\n\n"
            f"> 自动起草于 {now:%Y-%m-%d %H:%M}；事实均来自知识库与平台数据库。主人审核后生效，可直接在 Obsidian 中编辑。\n\n"
            f"## 数据快照\n\n{data_snapshot(province, pg_url)}\n\n{body}\n")
    return with_related(text, province)


def _vault():
    from services.hermes.onedrive_client import get_shared_onedrive_client
    from services.knowledge_pool.vault_writer import VAULT_ROOT
    return get_shared_onedrive_client(), VAULT_ROOT


def read_dossier(province: str, path: str = "") -> str:
    client, root = _vault()
    if client is None:
        return ""
    try:
        return client.read_file_by_path(f"{root}/{path or f'{AREA}/{province}.md'}").decode("utf-8", "replace")
    except Exception:
        return ""


def write_note(path: str, text: str) -> bool:
    from services.knowledge_pool.vault_writer import _upload
    folder, name = path.rsplit("/", 1)
    return _upload(folder, name, text) is not None


FIELD_INTEL_HEAD = "## 现场情报（主人记录，未核实）"
_ALIASES = {"河北": "河北南网", "冀南": "河北南网", "内蒙古（蒙西）": "蒙西", "内蒙古（蒙东）": "蒙东"}


def dossier_name(province: str | None) -> str | None:
    """Map an extractor/DB province label to a dossier name (None when there is no dossier)."""
    if not province:
        return None
    name = _ALIASES.get(province, province)
    return name if name in DOSSIER_PROVINCES else None


def _field_section(text: str) -> tuple[int, int] | None:
    i = text.find(FIELD_INTEL_HEAD)
    if i < 0:
        return None
    nxt = text.find("\n## ", i + len(FIELD_INTEL_HEAD))
    return i, (nxt + 1 if nxt >= 0 else len(text))


def add_field_intel(text: str, day: str, fact_type: str, note: str) -> str:
    """Append a dated, unverified field-intel line (owner's 「记一下」) to the dossier text."""
    note = " ".join((note or "").split())
    line = f"- {day} [{fact_type or 'other'}] {note} ⚠️未核实\n"
    sec = _field_section(text)
    if sec:
        start, end = sec
        if f"] {note} ⚠️未核实" in text[start:end]:
            return text
        body = text[start:end].rstrip("\n") + "\n" + line + "\n"
        return text[:start] + body + text[end:]
    block = f"{FIELD_INTEL_HEAD}\n\n{line}\n"
    j = text.find("## 开放问题")
    return text[:j] + block + text[j:] if j >= 0 else text.rstrip("\n") + "\n\n" + block


def carry_field_intel(old: str, new: str) -> str:
    """Keep the owner's field-intel section when a dossier is rebuilt or a draft is adopted.
    The live dossier's section is the most complete, so it replaces the one in `new`."""
    sec = _field_section(old or "")
    if not sec:
        return new
    block = old[sec[0]:sec[1]].rstrip("\n") + "\n\n"
    nsec = _field_section(new)
    if nsec:
        return new[:nsec[0]] + block + new[nsec[1]:]
    j = new.find("## 开放问题")
    return new[:j] + block + new[j:] if j >= 0 else new.rstrip("\n") + "\n\n" + block


def record_field_intel(province: str | None, day: str, fact_type: str, note: str) -> str | None:
    """Write field intel into the live dossier. Returns the dossier name on success, else None."""
    name = dossier_name(province)
    if not name:
        return None
    current = read_dossier(name)
    if not current:
        return None
    if not write_note(f"{AREA}/{name}.md", add_field_intel(current, day, fact_type, note)):
        return None
    _CACHE.pop(name, None)
    return name


RELATED_HEAD = "## 相关"
_RELATED_TOPICS = ["Q2", "Q3", "Q7", "Q8", "Q11", "Q12"]


def with_related(text: str, province: str) -> str:
    """Dossier text with a (re)built '## 相关' footer linking topic notes, playbooks and the index."""
    from services.hermes.research_prep import TOPICS
    from services.hermes.topic_notes import note_path
    labels = {q: lbl for q, lbl, _ in TOPICS}
    i = text.find("\n" + RELATED_HEAD + "\n")
    base = (text[:i] if i >= 0 else text).rstrip("\n")
    topics = " · ".join(f"[[{note_path(q, labels[q])[:-3]}|{q} {labels[q]}]]" for q in _RELATED_TOPICS)
    lines = [RELATED_HEAD, "",
             f"- 跨省主题：{topics} · [[topics/_index|全部主题]] · [[topics/数据总览|27 省数据总览]]",
             "- 方法：[[research/province_research_framework|调研框架 Q1–Q16]] · [[playbooks/储能投资评估框架|投资评估框架]]"
             " · [[playbooks/数据口径与陷阱|数据口径与陷阱]]"]
    if province == "蒙西":
        lines.append("- 资产：[[playbooks/蒙西资产运营手册|蒙西资产运营手册]] · [[mengxi/bess_node_registry|储能节点登记]]")
    lines.append("- [[provinces/_index|省份档案总览]]")
    return base + "\n\n" + "\n".join(lines) + "\n"


def _dossier_updated(text: str) -> str | None:
    m = re.search(r"^updated:\s*(\d{4}-\d{2}-\d{2})\s*$", text or "", re.M)
    return m.group(1) if m else None


def new_kb_docs_since(province: str, since: str, pg_url: str) -> int:
    """Active KB documents about `province` created after `since` (YYYY-MM-DD)."""
    import psycopg2
    like = f"%{province}%"
    with psycopg2.connect(pg_url, options="-c statement_timeout=20000") as c, c.cursor() as cur:
        cur.execute("""SELECT count(*) FROM staging.spot_knowledge_docs
                       WHERE active AND created_at > %s::date + 1
                         AND (province = %s OR title ILIKE %s OR file_name ILIKE %s OR source_name ILIKE %s)""",
                    (since, province, like, like, like))
        return cur.fetchone()[0]


def refresh(province: str, pg_url: str, api_key: str, only_if_new: bool = False) -> str:
    """Build the dossier; first build goes live, later builds become a draft. Returns a status line.
    only_if_new: skip (no LLM call) when the KB has no new documents since the dossier's `updated` date."""
    current = read_dossier(province)
    n_new = None
    if current and only_if_new:
        since = _dossier_updated(current)
        if since:
            n_new = new_kb_docs_since(province, since, pg_url)
            if n_new == 0:
                return f"{province}：自 {since} 无新资料，跳过"
    text = carry_field_intel(current, build_dossier(province, pg_url, api_key))
    stamp = datetime.now(_CST).strftime("%Y-%m-%d")
    if not current:
        if not write_note(f"{AREA}/{province}.md", text):
            return f"{province}：⚠️ 写入失败（OneDrive 不可用）"
        _CACHE.pop(province, None)
        return f"{province}：首版档案已写入 knowledge/{AREA}/{province}.md"
    if not write_note(f"{AREA}/_drafts/{province}-{stamp}.md", text):
        return f"{province}：⚠️ 草稿写入失败（OneDrive 不可用）"
    extra = f"，新增资料 {n_new} 篇" if n_new else ""
    return f"{province}：新草稿 knowledge/{AREA}/_drafts/{province}-{stamp}.md{extra}（回复「采纳 {province}」生效）"


def adopt(text: str) -> str | None:
    """「采纳 <省>」: replace the dossier with the newest draft, archiving the old one."""
    m = ADOPT_RE.match(text or "")
    if not m:
        return None
    from services.hermes.research_prep import PROVINCES
    prov = m.group(1)
    if prov not in PROVINCES:
        return None
    client, root = _vault()
    if client is None:
        return "⚠️ OneDrive 不可用，无法采纳。"
    try:
        drafts = sorted(i["name"] for i in client.list_items(f"{root}/{AREA}/_drafts")
                        if "folder" not in i and i["name"].startswith(prov + "-"))
    except Exception:
        drafts = []
    if not drafts:
        return f"没有找到 {prov} 的待采纳草稿。"
    stamp = datetime.now(_CST).strftime("%Y-%m-%d")
    old = read_dossier(prov)
    if old:
        write_note(f"{AREA}/_archive/{prov}-{stamp}.md", old)
    new = carry_field_intel(old, read_dossier(prov, f"{AREA}/_drafts/{drafts[-1]}"))
    if not new or not write_note(f"{AREA}/{prov}.md", new):
        return f"⚠️ 读取或写入草稿 {drafts[-1]} 失败，档案未改动。"
    _CACHE.pop(prov, None)
    return f"✅ 已采纳 {drafts[-1]} 为 {prov} 档案（旧版存于 {AREA}/_archive/）。"


def dossier_context(text: str, max_chars: int = 7000) -> str:
    """The dossier of the province named in `text`, for prompt injection ('' when none). Cached 15 min."""
    from services.hermes.research_prep import find_province
    prov = find_province(text)
    if not prov:
        return ""
    hit = _CACHE.get(prov)
    if not hit or time.time() - hit[0] > 900:
        _CACHE[prov] = (time.time(), read_dossier(prov))
    doc = _CACHE[prov][1]
    if not doc:
        return ""
    return f"--- {prov} 市场档案（主人审核的长期知识）---\n{doc[:max_chars]}\n--- END {prov} 档案 ---"
