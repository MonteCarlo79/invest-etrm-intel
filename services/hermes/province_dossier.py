"""Province market dossiers — one living markdown note per power market (all 27 spot markets).

Vault (OneDrive, also an Obsidian vault): knowledge/provinces/<省>.md, owned by the owner.
- First build writes the dossier directly. Incremental updates (weekly job, news fast path) go to one
  cumulative draft per province, provinces/_drafts/<省>-<date>.md, and are accepted by default
  AUTO_ADOPT_DAYS (3) days after the first pending change (owner 2026-12-18; adopt_due_drafts, daily 20:00
  Beijing). Key changes per province are listed in the weekly memo provinces/_采纳备忘/<YYYY-Www>.md when the
  draft is written. The owner can edit or delete a draft, hold it (property review_status: hold) or accept
  it early (「采纳 <省>」). Old versions go to provinces/_archive/. Full rebuilds never auto-adopt.
- Hermes injects the dossier whenever a message names the province (dossier_context()).

Content = data snapshot (database, deterministic) + 16-topic sections drafted by Sonnet from the
province's own knowledge-base excerpts (research_prep), every fact with source and date.
"""
from __future__ import annotations

import difflib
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
MEMO_AREA = f"{AREA}/_采纳备忘"
AUTO_ADOPT_DAYS = 3      # owner 2026-12-18: drafts are accepted by default after 3 days
ADOPT_HOUR_CST = 20      # the daily adopt_due_drafts run (app.py, 12:00 UTC)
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


def cap_comp_text(conf, draft) -> str:
    """conf/draft: (rate, peak_hours, effective_date, source) or None. Rates < 1 are 元/kWh discharge
    compensation; otherwise 元/kW·年 capacity price, shown with 顶峰时长 and the 4h equivalent
    rate × min(4, h) / h (capacity_stack's formula, before any 供需系数)."""
    def one_(r):
        rate, h = float(r[0]), (float(r[1]) if r[1] is not None else None)
        if rate < 1:
            return f"{rate:g} 元/kWh（放电量补偿）"
        if not h:
            return f"{rate:g} 元/kW·年，顶峰时长未明确"
        return f"{rate:g} 元/kW·年，顶峰时长 {h:g}h（4h 折算 {round(rate * min(4.0, h) / h, 1):g}，未含供需系数）"
    parts = []
    if conf:
        parts.append(one_(conf))
    if draft and not (conf and float(draft[0]) == float(conf[0]) and draft[1] == conf[1]):
        parts.append("征求意见：" + one_(draft))
    return "；".join(parts)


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
        # Capacity compensation: latest CONFIRMED row (what revenue calcs use) + any newer 征求意见 draft.
        names = [province, f"内蒙古（{province}）"] + (["河北"] if province == "河北南网" else [])
        cap_sql = """SELECT cap_comp_yuan_kw, peak_duration_hours, effective_date, source
                     FROM marketdata.province_cap_comp
                     WHERE province = ANY(%s) AND cap_comp_yuan_kw IS NOT NULL AND status = %s
                     ORDER BY effective_date DESC, ingested_at DESC LIMIT 1"""
        conf, draft = one(cap_sql, (names, "confirmed")), one(cap_sql, (names, "draft"))
        if draft and conf and draft[2] <= conf[2]:
            draft = None
        if conf or draft:
            src = ", ".join(f"{k} {r[2]}（{(r[3] or '')[:24]}）" for k, r in (("confirmed", conf), ("draft", draft)) if r)
            rows.append(("容量补偿", cap_comp_text(conf, draft), f"province_cap_comp：{src}"))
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


def _kb_checked(text: str) -> str | None:
    """ISO time up to which the KB has been read into this dossier (frontmatter kb_checked), or None."""
    m = re.search(r"^kb_checked:\s*(\S+)\s*$", text or "", re.M)
    return m.group(1) if m else None


def _meta(text: str, key: str) -> str | None:
    """Value of a frontmatter line `key: value` (None when absent)."""
    m = re.search(rf"^{key}:[ \t]*(.*?)[ \t]*$", text or "", re.M)
    return m.group(1) if m else None


def _set_meta(text: str, key: str, value: str) -> str:
    """Replace `key: …`, or insert it after the `updated:` line."""
    line = f"{key}: {value}"
    if re.search(rf"^{key}:.*$", text, re.M):
        return re.sub(rf"^{key}:.*$", lambda m: line, text, count=1, flags=re.M)
    return re.sub(r"^(updated:.*)$", lambda m: m.group(1) + "\n" + line, text, count=1, flags=re.M)


def _parse_ts(value: str | None):
    try:
        return datetime.fromisoformat(value) if value else None
    except ValueError:
        return None


def _stamp_kb_checked(text: str, ts: datetime) -> str:
    return _set_meta(text, "kb_checked", ts.isoformat(timespec="seconds"))


def new_kb_docs(province: str, since: str, pg_url: str, after_ts: str | None = None) -> list[tuple]:
    """Active KB documents about `province` created after `since`: (id, title, created date).
    since = YYYY-MM-DD (documents from the following day on) or an ISO timestamp (kb_checked: documents
    created after that moment — auto-adoption can advance a dossier several times a day).
    after_ts (ISO timestamp) additionally requires created_at later than that moment."""
    import psycopg2
    like = f"%{province}%"
    since_cond = "created_at > %s::timestamptz" if "T" in since else "created_at > %s::date + 1"
    extra = " AND created_at > %s::timestamptz" if after_ts else ""
    args = (since, province, like, like, like) + ((after_ts,) if after_ts else ())
    with psycopg2.connect(pg_url, options="-c statement_timeout=20000") as c, c.cursor() as cur:
        cur.execute(f"""SELECT id, coalesce(title, file_name), created_at::date FROM staging.spot_knowledge_docs
                       WHERE active AND {since_cond}
                         AND (province = %s OR title ILIKE %s OR file_name ILIKE %s OR source_name ILIKE %s)
                         AND coalesce(title, file_name) NOT LIKE '%%归档%%'{extra}
                       ORDER BY created_at LIMIT 40""", args)
        return cur.fetchall()


def kb_docs_by_id(ids, pg_url: str) -> list[tuple]:
    """(id, title, created date) of the active KB documents with these ids (news fast path: must-cite docs)."""
    import psycopg2
    if not ids:
        return []
    with psycopg2.connect(pg_url, options="-c statement_timeout=20000") as c, c.cursor() as cur:
        cur.execute("""SELECT id, coalesce(title, file_name), created_at::date FROM staging.spot_knowledge_docs
                       WHERE active AND id = ANY(%s) ORDER BY created_at""", (list(ids),))
        return cur.fetchall()


def new_doc_excerpts(docs: list[tuple], pg_url: str, max_chars: int = 16000, must_ids=None) -> str:
    """Text of the new documents (first chunks of each), headed by [#id], title and intake date.
    Documents in must_ids are marked 【必引】 (the draft must cite them)."""
    import psycopg2
    must_ids = must_ids or set()
    per_doc = max(1500, max_chars // max(1, len(docs)))
    parts = []
    with psycopg2.connect(pg_url, options="-c statement_timeout=20000") as c, c.cursor() as cur:
        for doc_id, title, created in docs:
            cur.execute("""SELECT chunk_text FROM staging.spot_knowledge_chunks WHERE doc_id = %s
                           ORDER BY page_no NULLS FIRST, chunk_index LIMIT 12""", (doc_id,))
            text = re.sub(r"\s+", " ", " ".join(r[0] or "" for r in cur.fetchall())).strip()
            if text:
                mark = "【必引】" if doc_id in must_ids else ""
                parts.append(f"### [#{doc_id}]{mark}《{(title or '')[:80]}》（入库 {created}）\n{text[:per_doc]}")
    out = "\n\n".join(parts)
    return out[:max_chars]


_CHANGE_TOOL = {
    "name": "submit_changes",
    "description": "提交对省份市场档案的增量修改（只针对新资料带来的新事实）。",
    "input_schema": {
        "type": "object",
        "properties": {"changes": {"type": "array", "items": {
            "type": "object",
            "properties": {
                "qid": {"type": "string", "description": "主题编号，如 Q7"},
                "action": {"type": "string", "enum": ["add", "replace"]},
                "old_bullet": {"type": "string", "description": "replace 时：档案中被取代的要点原文（不含开头的「- 」），逐字复制"},
                "new_bullet": {"type": "string", "description": "新要点，末尾注明来源：（《文档名》，入库 YYYY-MM-DD）"},
                "source_doc_id": {"type": "integer", "description": "该要点主要依据的资料编号（资料标题前的 #数字）"},
            },
            "required": ["qid", "action", "new_bullet"],
        }}},
        "required": ["changes"],
    },
}

_CHANGE_SYSTEM = """你在维护{prov}的电力市场档案。下面先给出现行档案，再给出自上次更新以来新入库的资料原文。
只依据新资料原文，找出档案里尚未包含的新事实（具体数字、机制、时点、政策变化），用 submit_changes 提交：
- add：在对应主题 Q1–Q16 下新增一条要点；
- replace：新资料明确更新或推翻了档案某条要点时，给出被取代要点的逐字原文与新要点。
规则：只写新资料中明确出现的事实，数字照抄不推算；档案已有的内容不要重复、不要改写措辞；
每条新要点末尾注明来源（《文档名》，入库 日期），并用 source_doc_id 填写依据资料的编号（标题前的 #数字）；
标注【必引】的资料必须被引用：只要其中有档案尚未包含的事实，就至少提交一条依据它的要点；
新资料没有带来新事实时提交空列表。"""


def propose_changes(live: str, excerpts: str, province: str, api_key: str) -> list[dict]:
    from shared.anthropic_client import make_client
    body = re.sub(r"\A---\n.*?\n---\n", "", live, flags=re.S)
    resp = make_client(api_key).messages.create(
        model="claude-sonnet-4-6", max_tokens=8000,
        system=_CHANGE_SYSTEM.format(prov=province),
        tools=[_CHANGE_TOOL], tool_choice={"type": "tool", "name": "submit_changes"},
        messages=[{"role": "user", "content": f"## 现行档案\n\n{body[:24000]}\n\n## 新入库资料\n\n{excerpts}"}],
    )
    for block in resp.content:
        if getattr(block, "type", None) == "tool_use" and getattr(block, "name", None) == "submit_changes":
            return normalise_changes(block.input.get("changes"))
    return []


def normalise_changes(raw) -> list[dict]:
    """Tool input can arrive as a JSON string or a list of JSON strings — coerce to a list of dicts."""
    import json
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:  # truncated/malformed: salvage every complete flat {...} object
            items = []
            for m in re.finditer(r"\{[^{}]*\}", raw):
                try:
                    items.append(json.loads(m.group(0)))
                except ValueError:
                    continue
            raw = items
    out = []
    for item in raw if isinstance(raw, list) else []:
        if isinstance(item, str):
            try:
                item = json.loads(item)
            except ValueError:
                continue
        if isinstance(item, dict):
            out.append(item)
    return out


NUM_FLAG = " ⚠️数字未在原文中找到"
_NUM = re.compile(r"\d+(?:\.\d+)?")


def flag_unverified_numbers(changes: list[dict], source: str) -> list[dict]:
    """Mark proposed bullets containing any number that does not appear verbatim in the source
    excerpts (copy errors like 5.01% → 5.501%). The citation part（《…》，入库 …）is not checked."""
    src = source.replace(",", "")
    # 国网 settlement PDFs carry a text watermark (「…源有限公司」) interleaved into the extracted text,
    # splitting digits: 2256.42 → 「225 源 6.有4 限 2」. Also accept a match after removing up to 3
    # CJK/space characters between digit fragments (digits inside the watermark still fail → flagged).
    joined = re.sub(r"(?<=[\d.])[\s\u4e00-\u9fff]{1,3}(?=[\d.])", "", src)
    out = []
    for ch in changes:
        bullet = ch.get("new_bullet") or ""
        claim = re.sub(r"（《[^》]*》[^（）]*）\s*$", "", bullet).replace(",", "")
        if any(n not in src and n not in joined for n in _NUM.findall(claim)) and not bullet.endswith(NUM_FLAG):
            ch = {**ch, "new_bullet": bullet + NUM_FLAG}
        out.append(ch)
    return out


NEW_MARK = " 🆕"
_GAP_LINE = re.compile(r"^- .*(知识库未覆盖|未提供|未披露).*$")


def _section_bounds(text: str, qid: str) -> tuple[int, int] | None:
    m = re.search(rf"^## {re.escape(qid)}\b.*$", text, re.M)
    if not m:
        return None
    nxt = text.find("\n## ", m.end())
    return m.end(), (nxt + 1 if nxt >= 0 else len(text))


def apply_changes(text: str, changes: list[dict]) -> tuple[str, int]:
    """Apply proposed add/replace changes deterministically; untouched lines stay byte-identical.
    Returns (new text, number of changes applied). Unmatched replaces / unknown sections are skipped."""
    n = 0
    for ch in normalise_changes(changes):
        qm = re.search(r"Q\d+", ch.get("qid") or "")
        qid, new = (qm.group(0) if qm else ""), " ".join((ch.get("new_bullet") or "").split())
        if not qid or not new:
            continue
        b = _section_bounds(text, qid)
        if not b:
            continue
        start, end = b
        sec = text[start:end]
        line = f"- {new}{NEW_MARK}"
        old = " ".join((ch.get("old_bullet") or "").split()).lstrip("- ").strip()
        hit = next((l for l in sec.splitlines() if old and l.startswith("- ") and old in l), None) \
            if ch.get("action") == "replace" else None
        if hit:
            sec = sec.replace(hit, line, 1)
        else:  # add — also the fallback when a replace's quoted bullet is not found verbatim
            lines = sec.rstrip("\n").split("\n")
            lines = [l for l in lines if not _GAP_LINE.match(l)]          # a filled gap is no longer a gap
            last = max((i for i, l in enumerate(lines) if l.startswith("- ")), default=len(lines) - 1)
            lines.insert(last + 1, line)
            sec = "\n".join(lines) + "\n\n"
        text = text[:start] + sec + text[end:]
        n += 1
    return text, n


def strip_new_markers(text: str) -> str:
    return text.replace(NEW_MARK + "\n", "\n").replace(NEW_MARK, "")


def _with_snapshot(text: str, snapshot: str, stamp: str) -> str:
    i = text.find("## 数据快照\n")
    if i >= 0:
        j = text.find("\n## ", i + 5)
        text = text[:i] + "## 数据快照\n\n" + snapshot + "\n" + (text[j:] if j >= 0 else "")
    return re.sub(r"^updated:\s*\S+\s*$", f"updated: {stamp}", text, count=1, flags=re.M)


def _parse_draft_built(text: str):
    """Build time stamped into a draft's frontmatter (draft_built: ISO), or None."""
    m = re.search(r"^draft_built:\s*(\S+)\s*$", text or "", re.M)
    try:
        return datetime.fromisoformat(m.group(1)) if m else None
    except ValueError:
        return None


def _stamp_draft_built(text: str, now: datetime) -> str:
    line = f"draft_built: {now.isoformat(timespec='seconds')}"
    if re.search(r"^draft_built:.*$", text, re.M):
        return re.sub(r"^draft_built:.*$", line, text, count=1, flags=re.M)
    return re.sub(r"^(updated:.*)$", lambda m: m.group(1) + "\n" + line, text, count=1, flags=re.M)


_DRAFT_META = ("draft_built", "pending_since", "review_status", "draft_kind")


def strip_draft_meta(text: str) -> str:
    """Draft-only frontmatter (draft_built, pending_since, review_status, draft_kind) must not leak into the
    live dossier on 采纳. kb_checked stays: it is the live dossier's KB read mark."""
    return re.sub(rf"^(?:{'|'.join(_DRAFT_META)}):.*\n", "", text, flags=re.M)


def _adopt_at(pending_since: datetime) -> datetime:
    """When the daily run will adopt a draft first pending at `pending_since` (3 days later, at 20:00 Beijing)."""
    due = pending_since.astimezone(_CST) + timedelta(days=AUTO_ADOPT_DAYS)
    at = due.replace(hour=ADOPT_HOUR_CST, minute=0, second=0, microsecond=0)
    return at if at >= due else at + timedelta(days=1)


# ── Default adoption + weekly memo (owner 2026-12-17/18: accept drafts by default after 3 days, keep a memo
#    of the key changes per province) ──
_MEMO_SKIP = ("数据快照", "相关")      # deterministic DB table / link footer — not adopted knowledge
_MEMO_HEAD = ("---\nnote_type: dossier_adoption_memo\nweek: {week}\n---\n\n# 省份档案变更要点 · {week}\n\n"
              "周日周更和当天高相关新闻生成的各省档案草稿，在下面逐省列出关键变化。草稿写入满 3 天、当晚 20:00 "
              "自动采纳，旧版进 `provinces/_archive/`。要拦截：在草稿属性里写 `review_status: hold`，或直接修改、删除草稿；"
              "要提前生效：飞书回复「采纳 <省>」。⚠️ 需核对 = 数字未在原文中找到（采纳后档案里保留 ⚠️）；"
              "修订 = 旧要点被新资料取代；新增 = 新要点。\n")


def _sections(text: str) -> dict[str, list[str]]:
    """'## ' heading → its bullet lines ('- …') in order."""
    out: dict[str, list[str]] = {}
    head = None
    for line in (text or "").splitlines():
        if line.startswith("## "):
            head = line[3:].strip()
            out.setdefault(head, [])
        elif head is not None and line.startswith("- "):
            out[head].append(line.rstrip())
    return out


def change_summary(old: str, new: str) -> list[dict]:
    """Bullet-level changes old → new, per section (数据快照/相关 and filled gap lines ignored):
    [{section, kind 修订|新增|删除, old, new, flagged}]; flagged = carries the unverified-number mark."""
    a, b = _sections(old), _sections(strip_new_markers(new))
    items = []
    for head in list(b) + [h for h in a if h not in b]:
        if head.startswith(_MEMO_SKIP):
            continue
        olds, news = a.get(head, []), b.get(head, [])
        for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(None, olds, news, autojunk=False).get_opcodes():
            if tag == "equal":
                continue
            gone = [l for l in olds[i1:i2] if not _GAP_LINE.match(l)]
            came = news[j1:j2]
            for k in range(max(len(gone), len(came))):
                o = gone[k][2:] if k < len(gone) else ""
                n = came[k][2:] if k < len(came) else ""
                items.append({"section": head, "kind": "修订" if o and n else ("新增" if n else "删除"),
                              "old": o, "new": n, "flagged": NUM_FLAG.strip() in n})
    return items


def _counts(items: list[dict]) -> str:
    kinds = {k: sum(1 for i in items if i["kind"] == k) for k in ("修订", "新增", "删除")}
    flagged = sum(1 for i in items if i["flagged"])
    return " · ".join([f"修订 {kinds['修订']}", f"新增 {kinds['新增']}"]
                      + ([f"删除 {kinds['删除']}"] if kinds["删除"] else [])
                      + ([f"⚠️ 需核对 {flagged}"] if flagged else []))


def memo_path(now: datetime | None = None) -> str:
    """This week's adoption memo (ISO week, Beijing time): provinces/_采纳备忘/<YYYY-Www>.md."""
    y, w, _ = (now or datetime.now(_CST)).astimezone(_CST).isocalendar()
    return f"{MEMO_AREA}/{y}-W{w:02d}.md"


def memo_block(province: str, when: datetime, trigger: str, items: list[dict], docs=(), archive: str = "",
               draft: str = "", adopt_at: datetime | None = None, cumulative: bool = False) -> str:
    """One memo entry: what a draft (or an adoption) changes in `province` — numbers to check first, then
    revised facts (old → new), then additions. `adopt_at` marks a pending draft with its default-accept time."""
    def qid(i):
        return i["section"].split()[0]
    touched: dict[str, int] = {}
    for i in items:
        touched[i["section"]] = touched.get(i["section"], 0) + 1
    head = f"## {province} · {when.astimezone(_CST):%m-%d %H:%M} · {trigger}"
    if adopt_at:
        head += f" · 待采纳（{adopt_at.astimezone(_CST):%m-%d %H:%M} 自动采纳）"
    out = [head, "",
           _counts(items) + (f" · 新资料 {len(docs)} 篇" if docs else "")
           + ("（累计：含此前未采纳草稿的改动）" if cumulative else ""),
           "涉及：" + (" · ".join(f"{h}（{n}）" for h, n in touched.items()) or "无要点变化")]
    if draft:
        out.append(f"草稿：[[{draft[:-3]}]]")
    if archive:
        out.append(f"旧版：[[{archive[:-3]}]]")
    flagged = [i for i in items if i["flagged"]]
    if flagged:
        out += ["", "**⚠️ 需核对**（数字未在原文中找到；采纳后档案里保留 ⚠️）"]
        out += [f"- {qid(i)}：{i['new']}" + (f"（取代：{i['old']}）" if i["old"] else "") for i in flagged]
    rest = [i for i in items if not i["flagged"]]
    for kind, fmt in (("修订", "- {q}：~~{o}~~ → {n}"), ("新增", "- {q}：{n}"), ("删除", "- {q}：~~{o}~~")):
        sel = [i for i in rest if i["kind"] == kind]
        if sel:
            out += ["", f"**{kind}**"] + [fmt.format(q=qid(i), o=i["old"], n=i["new"]) for i in sel]
    if docs:
        out += ["", "资料：" + "；".join(f"《{(d[1] or '')[:40]}》#{d[0]}" for d in docs[:10])
                + (f" 等 {len(docs)} 篇" if len(docs) > 10 else "")]
    return "\n".join(out) + "\n"


def _append_memo(block: str, now: datetime, province: str) -> str | None:
    """Append `block` to this week's memo; returns the path written (None on failure). A memo that exists
    but cannot be read is never overwritten — the entry then goes to its own note next to it."""
    path = memo_path(now)
    week = path.rsplit("/", 1)[1][:-3]
    client, root = _vault()
    if client is None:
        return None
    try:
        text = client.read_file_by_path(f"{root}/{path}").decode("utf-8", "replace").rstrip("\n") + "\n\n" + block
    except Exception as exc:
        if getattr(getattr(exc, "response", None), "status_code", None) == 404:
            text = _MEMO_HEAD.format(week=week) + "\n" + block
        else:
            logger.warning("dossier memo %s unreadable (%s) — writing the entry to its own note", path, exc)
            path = f"{MEMO_AREA}/{week}-{now.astimezone(_CST):%m%d-%H%M%S}-{province}.md"
            text = block
    return path if write_note(path, text) else None


def _go_live(province: str, current: str, new_text: str, now: datetime,
             kb_checked: datetime | None = None) -> tuple[bool, str, list[dict]]:
    """Make `new_text` the live dossier: archive `current` first (no live write when that fails), strip 🆕
    and the draft-only frontmatter, keep the live field-intel section, stamp kb_checked.
    Returns (adopted, archive path, change items)."""
    live = strip_draft_meta(strip_new_markers(carry_field_intel(current, new_text)))
    live = _stamp_kb_checked(live, kb_checked or now)
    items = change_summary(current, live)
    archive = f"{AREA}/_archive/{province}-{now.astimezone(_CST):%Y-%m-%d-%H%M}.md"
    if not write_note(archive, current) or not write_note(f"{AREA}/{province}.md", live):
        return False, archive, items
    _CACHE.pop(province, None)
    return True, archive, items


def _pending_drafts(province: str) -> list[str] | None:
    """Names of the province's pending drafts, oldest first. [] when there are none or OneDrive is not
    configured; None when the folder could not be listed (callers then skip rather than fork a second draft)."""
    client, root = _vault()
    if client is None:
        return []
    try:
        return sorted(i["name"] for i in client.list_items(f"{root}/{AREA}/_drafts")
                      if "folder" not in i and i["name"].startswith(province + "-"))
    except Exception as exc:
        logger.warning("dossier %s: drafts folder unreadable: %s", province, exc)
        return None


def _move_drafts(names: list[str], dest: str) -> None:
    client, root = _vault()
    if client is None:
        return
    for name in names:
        try:
            client.move_item(f"{root}/{AREA}/_drafts/{name}", f"{root}/{AREA}/_drafts/{dest}")
        except Exception as exc:
            logger.warning("dossier: could not move draft %s to %s: %s", name, dest, exc)


def _latest_draft_built(province: str):
    """(file name, build time) of the newest draft of `province` that carries a draft_built stamp, else None."""
    try:
        client, root = _vault()
        if client is None:
            return None
        names = sorted(i["name"] for i in client.list_items(f"{root}/{AREA}/_drafts")
                       if "folder" not in i and i["name"].startswith(province + "-"))
        if not names:
            return None
        built = _parse_draft_built(read_dossier(province, f"{AREA}/_drafts/{names[-1]}"))
        return (names[-1], built) if built else None
    except Exception:
        return None


def refresh(province: str, pg_url: str, api_key: str, only_if_new: bool = False, must_cite_doc_ids=None) -> str:
    """First build writes the dossier. With only_if_new (weekly job, news fast path) an existing dossier gets
    an INCREMENTAL draft: only the KB documents since the last read (kb_checked) are read, the model proposes
    add/replace changes, and they are applied — everything else stays verbatim. The draft is cumulative: if
    the province already has a pending draft, the new changes go on top of it (one draft holds every pending
    change; older drafts move to _drafts/_superseded/) and its pending_since is kept, so the 3-day
    default-accept clock (adopt_due_drafts) starts at the first pending change. The key changes versus the
    live dossier are appended to the weekly memo. No new docs / no new facts → nothing written.
    must_cite_doc_ids (news fast path): these KB documents are always read (first, marked 【必引】) even
    when nothing else is new, and the draft is asked to cite them; the result reports how many were cited."""
    current = read_dossier(province)
    now = datetime.now(_CST)
    stamp = now.strftime("%Y-%m-%d")
    if only_if_new and not current:
        # Weekly mode never writes the live note: an empty read is far more likely a transient
        # OneDrive failure than a missing dossier (贵州 was overwritten this way on 2026-12-08).
        return f"{province}：⚠️ 档案读取失败，本周跳过"
    if current and only_if_new:
        pending = _pending_drafts(province)
        if pending is None:
            return f"{province}：⚠️ 草稿目录读取失败，本次跳过"
        base = read_dossier(province, f"{AREA}/_drafts/{pending[-1]}") if pending else current
        if pending and not base:
            return f"{province}：⚠️ 草稿 {pending[-1]} 读取失败，本次跳过"
        if pending and _meta(base, "draft_kind") == "full":
            return f"{province}：有待「采纳 {province}」的全量重建草稿 {pending[-1]}，本次跳过"
        since = (_kb_checked(base) or (_meta(base, "draft_built") if pending else None)
                 or _dossier_updated(current) or "2000-01-01")
        docs = new_kb_docs(province, since, pg_url)
        must = kb_docs_by_id(must_cite_doc_ids, pg_url) if must_cite_doc_ids else []
        if must:
            seen = {d[0] for d in must}
            docs = must + [d for d in docs if d[0] not in seen]
        elif not docs:
            return f"{province}：自 {since[:10]} 无新资料，跳过"
        must_ids = {d[0] for d in must}
        excerpts = new_doc_excerpts(docs, pg_url, **({"must_ids": must_ids} if must_ids else {}))
        changes = flag_unverified_numbers(normalise_changes(propose_changes(base, excerpts, province, api_key)), excerpts)
        draft, n = apply_changes(base, changes)
        if n == 0:
            return f"{province}：新资料 {len(docs)} 篇未带来新事实（提议 {len(changes)} 条，应用 0 条），未生成草稿"
        cited_note = ""
        if must_ids:
            cited = {int(c["source_doc_id"]) for c in changes if str(c.get("source_doc_id") or "").isdigit()} & must_ids
            for d in must:
                if d[0] not in cited:
                    logger.warning("dossier %s: must-cite doc #%s 《%s》 not cited by any change", province, d[0], d[1])
            cited_note = f"（必引 {len(cited)}/{len(must_ids)} 已引用）"
        pending_since = (_parse_ts(_meta(base, "pending_since")) or (_parse_draft_built(base) if pending else None)
                         or now)
        draft = _with_snapshot(draft, data_snapshot(province, pg_url), stamp)
        draft = _set_meta(_stamp_kb_checked(_stamp_draft_built(draft, now), now),
                          "pending_since", pending_since.isoformat(timespec="seconds"))
        name = f"{province}-{stamp}.md"
        if not write_note(f"{AREA}/_drafts/{name}", draft):
            return f"{province}：⚠️ 草稿写入失败（OneDrive 不可用）"
        _move_drafts([p for p in pending if p != name], "_superseded")
        items = change_summary(current, draft)
        at = _adopt_at(pending_since)
        _append_memo(memo_block(province, now, "新闻触发" if must_ids else "每周更新", items, docs,
                                draft=f"{AREA}/_drafts/{name}", adopt_at=at, cumulative=bool(pending)),
                     pending_since, province)
        return (f"{province}：草稿 {n} 处更新（新资料 {len(docs)} 篇；{_counts(items)}）→ "
                f"{at:%m-%d %H:%M} 自动采纳{cited_note}")
    text = carry_field_intel(current, build_dossier(province, pg_url, api_key))
    if not current:
        if not write_note(f"{AREA}/{province}.md", text):
            return f"{province}：⚠️ 写入失败（OneDrive 不可用）"
        _CACHE.pop(province, None)
        return f"{province}：首版档案已写入 knowledge/{AREA}/{province}.md"
    text = _set_meta(text, "draft_kind", "full")      # full rebuilds never auto-adopt
    if not write_note(f"{AREA}/_drafts/{province}-{stamp}.md", text):
        return f"{province}：⚠️ 草稿写入失败（OneDrive 不可用）"
    return f"{province}：新草稿（全量重建）knowledge/{AREA}/_drafts/{province}-{stamp}.md（回复「采纳 {province}」生效）"


# ── News fast path ─────────────────────────────────────────────────────────────
MAX_TRIGGER_PROVINCES = 8   # per screener run; the rest wait for the Sunday job
_TRAD = {"江蘇": "江苏", "貴州": "贵州", "廣東": "广东", "廣西": "广西", "雲南": "云南", "陝西": "陕西", "遼寧": "辽宁",
         "寧夏": "宁夏", "甘肅": "甘肃", "山東": "山东", "黑龍江": "黑龙江"}   # spellings seen in region_province


def _norm_province(p: str | None) -> str | None:
    return dossier_name(_TRAD.get((p or "").strip(), (p or "").strip()))


def _last_checked(province: str):
    """When this province last read the KB: the later of the live kb_checked and the newest draft's build."""
    marks = [t for t in (_parse_ts(_kb_checked(read_dossier(province))),
                         (_latest_draft_built(province) or (None, None))[1]) if t]
    return max(marks) if marks else None


def trigger_from_news(items: list[dict], pg_url: str, api_key: str, feishu=None, owner_open_id: str = "",
                      min_relevance: int = 8) -> dict:
    """Daily news screener → province dossier draft the same day. `items` = this run's results
    ({doc_id, title, relevance, region_province, is_new}). A NEW article with relevance >= min_relevance and
    a dossier province triggers one incremental update for that province (same-run triggers are batched;
    the doc ids are must-cite context), written to the province's cumulative draft (accepted by default
    after 3 days) with a memo entry. A province already updated today is skipped (its new documents go into
    the next run). One Feishu text per updated province."""
    groups: dict[str, list[tuple[int, str]]] = {}
    for it in items:
        if not it.get("is_new") or (it.get("relevance") or 0) < min_relevance or not it.get("doc_id"):
            continue
        prov = _norm_province(it.get("region_province"))
        if prov:
            groups.setdefault(prov, []).append((int(it["doc_id"]), it.get("title") or ""))
    stats = {"triggers": sum(len(v) for v in groups.values()), "provinces": len(groups), "refresh_calls": 0,
             "rebuilds": 0, "skipped_today": 0, "deferred": 0, "errors": 0}
    today = datetime.now(_CST).date()
    for n, (prov, docs) in enumerate(groups.items()):
        if n >= MAX_TRIGGER_PROVINCES:
            stats["deferred"] += 1
            continue
        last = _last_checked(prov)
        if last and last.astimezone(_CST).date() == today:
            stats["skipped_today"] += 1
            logger.info("dossier_trigger: %s already updated today (%s) — merged into the next run", prov, last.isoformat())
            continue
        try:
            stats["refresh_calls"] += 1
            msg = refresh(prov, pg_url, api_key, only_if_new=True, must_cite_doc_ids=[d for d, _ in docs])
        except Exception as e:  # one province failing must not stop the others
            stats["errors"] += 1
            logger.warning("dossier_trigger: %s failed: %s", prov, e)
            continue
        logger.info("dossier_trigger: %s", msg)
        drafted = re.search(r"：草稿 (\d+) 处更新.*?→ (\d\d-\d\d \d\d:\d\d) 自动采纳", msg)
        if drafted:
            stats["rebuilds"] += 1
            titles = [t for _, t in docs if t]
            shown = "；".join(titles[:3]) + (f" 等{len(titles)}篇" if len(titles) > 3 else "")
            text = (f"📁 {prov}档案草稿 +{drafted.group(1)} 处（含：{shown}）— {drafted.group(2)} 自动采纳；"
                    f"要点见 knowledge/{MEMO_AREA}/；回复「采纳 {prov}」立即生效")
            if feishu and owner_open_id:
                try:
                    feishu.send_text(owner_open_id, text)
                except Exception as e:
                    logger.warning("dossier_trigger: feishu notify failed: %s", e)
    logger.info("dossier_trigger: date=%s %s (Sonnet calls=%d)", today, stats, stats["refresh_calls"])
    return stats


def adopt_draft(prov: str, trigger: str = "手动采纳") -> str:
    """Make the newest draft of `prov` the live dossier (owner edits in the draft included): old version
    archived, a ✅ line in the memo week where the draft's changes were listed, all of the province's drafts
    moved to _drafts/_adopted/."""
    drafts = _pending_drafts(prov)
    if drafts is None:
        return "⚠️ 草稿目录读取失败，无法采纳。"
    if not drafts:
        return f"没有找到 {prov} 的待采纳草稿。"
    old, new = read_dossier(prov), read_dossier(prov, f"{AREA}/_drafts/{drafts[-1]}")
    if not old or not new:   # an empty read is a transient OneDrive failure far more often than a missing note
        return f"⚠️ 读取档案或草稿 {drafts[-1]} 失败，档案未改动。"
    now = datetime.now(_CST)
    ok, archive, items = _go_live(prov, old, new, now,
                                  kb_checked=_parse_ts(_kb_checked(new)) or _parse_draft_built(new))
    if not ok:
        return f"⚠️ 写入 {prov} 档案失败，档案未改动。"
    _move_drafts(drafts, "_adopted")
    week_of = _parse_ts(_meta(new, "pending_since")) or _parse_draft_built(new) or now
    memo = _append_memo(f"## ✅ {prov} 已采纳 · {now:%m-%d %H:%M} · {trigger}\n\n{_counts(items)} · "
                        f"草稿 {drafts[-1]} · 旧版 [[{archive[:-3]}]]\n", week_of, prov) or ""
    return (f"✅ 已采纳 {drafts[-1]} 为 {prov} 档案（{_counts(items)}；旧版存于 {AREA}/_archive/"
            + (f"，记录见 {memo}" if memo else "") + "）。")


def adopt_due_drafts(now: datetime | None = None) -> list[str]:
    """Daily (20:00 Beijing): adopt every incremental draft whose first pending change is AUTO_ADOPT_DAYS old,
    unless the owner set `review_status: hold` in its properties. Full rebuilds (draft_kind: full) always
    wait for 「采纳 <省>」. Returns one line per province acted on (empty when nothing was due)."""
    now = now or datetime.now(_CST)
    client, root = _vault()
    if client is None:
        return []
    try:
        names = sorted(i["name"] for i in client.list_items(f"{root}/{AREA}/_drafts")
                       if "folder" not in i and i["name"].endswith(".md"))
    except Exception as exc:
        return [f"⚠️ 草稿目录读取失败：{exc}"]
    out = []
    for prov in sorted({n[:-3].rsplit("-", 3)[0] for n in names} & set(DOSSIER_PROVINCES)):
        newest = [n for n in names if n.startswith(prov + "-")][-1]
        text = read_dossier(prov, f"{AREA}/_drafts/{newest}")
        if not text:
            out.append(f"{prov}：⚠️ 草稿 {newest} 读取失败，未采纳")
            continue
        if _meta(text, "draft_kind") == "full":
            continue
        since = _parse_ts(_meta(text, "pending_since")) or _parse_draft_built(text)
        if not since or now < since + timedelta(days=AUTO_ADOPT_DAYS):
            continue
        if (_meta(text, "review_status") or "").lower() in ("hold", "暂缓"):
            if now < since + timedelta(days=AUTO_ADOPT_DAYS + 1):   # remind once, on the due day
                out.append(f"{prov}：草稿 {newest} 已满 {AUTO_ADOPT_DAYS} 天，按 review_status: hold 暂缓")
            continue
        out.append(adopt_draft(prov, trigger=f"满 {AUTO_ADOPT_DAYS} 天自动采纳"))
    return out


def adopt(text: str) -> str | None:
    """「采纳 <省>」: adopt the newest draft (full rebuilds, or an update whose automatic adoption failed)."""
    m = ADOPT_RE.match(text or "")
    if not m:
        return None
    from services.hermes.research_prep import PROVINCES
    prov = m.group(1)
    if prov not in PROVINCES:
        return None
    return adopt_draft(prov)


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


def select_sections(text: str, sections: list[str] | None) -> str:
    """Keep the title block plus the '## ' sections whose heading starts with or contains any of
    `sections` (e.g. ["Q8"], ["系统运行费"]). Whole text when `sections` is empty. The owner's
    现场情报 section is always kept: it often corrects the topic sections."""
    if not sections:
        return text
    parts = re.split(r"(?m)^(?=## )", text)
    keep = [parts[0]] if parts and not parts[0].startswith("## ") else []
    for p in parts:
        head = p.split("\n", 1)[0][3:].strip() if p.startswith("## ") else ""
        if head and (head.startswith("现场情报") or any(head.startswith(s) or s in head for s in sections)):
            keep.append(p)
    return "".join(keep)


def dossier_for_tool(province: str, sections: list[str] | None = None, max_chars: int = 15000) -> dict:
    """get_province_dossier tool payload: the owner-reviewed dossier (optionally only some sections)."""
    name = dossier_name((province or "").strip())
    if not name:
        return {"error": f"no dossier for '{province}'", "available": DOSSIER_PROVINCES}
    hit = _CACHE.get(name)
    if not hit or time.time() - hit[0] > 900:
        _CACHE[name] = (time.time(), read_dossier(name))
    doc = _CACHE[name][1]
    if not doc:
        return {"error": f"dossier for {name} could not be read"}
    body = select_sections(doc, sections)
    return {"province": name, "truncated": len(body) > max_chars, "text": body[:max_chars]}
