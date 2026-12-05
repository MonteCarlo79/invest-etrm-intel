"""Weekly 认知 draft: Sonnet turns the week's expert insights into candidate beliefs.

Writes `认知/_drafts/<ISO year>-W<ww>.md` (review_status: draft) with evidence links and a
"图书管理员的问题" section. The owner ticks items and flips review_status; a later job merges.
Never raises: problems come back as report["error"]. Imports from `librarian` are
function-local (librarian imports this module in Task 4).
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_writer as vw

logger = logging.getLogger(__name__)

DRAFT_AREA = "认知/_drafts"
ARCHIVE_AREA = "认知/_archive"
PAGE_AREA = "认知"
MODEL = "claude-sonnet-4-6"
MAX_TOKENS = 6000
MAX_PAGES = 10
PAGE_CHARS = 2000
UNFILED_LINKS = 10
EVIDENCE_LINKS = 6

_CST = timezone(timedelta(hours=8))
_EXCLUDED_TOPICS = {"_index", "数据总览"}
_CONF_FLOOR = {"high": ["high"], "medium": ["high", "medium"], "low": ["high", "medium", "low"]}
_CONF_ZH = {"high": "高", "medium": "中", "low": "低"}
_TAGS = ("新增", "修订", "矛盾")

_Q_INSIGHTS = (
    "SELECT id, insight_text, insight_type, province, confidence, source_doc_ids "
    "FROM staging.kp_expert_insights WHERE active IS NOT FALSE AND created_at >= %s "
    "AND confidence = ANY(%s) ORDER BY id"
)
_Q_LEDGER_BY_DOC = "SELECT doc_id, path FROM staging.vault_notes WHERE doc_id = ANY(%s) ORDER BY path"
_Q_LEDGER_WEEK = (
    "SELECT path, doc_id FROM staging.vault_notes "
    "WHERE doc_id IS NOT NULL AND written_at >= %s ORDER BY written_at, path"
)

_PROMPT = (
    "你是图书管理员。下面是本周新增的专家洞见（只能依据这些洞见和已有认知页，不要补充外部信息）。\n"
    "请提炼成可审核的“认知”条目：每条一句完整陈述，指明归入哪个页面。\n"
    "页面只能从允许列表中选；已有认知页中已有的内容不要重复；与已有内容冲突时 tag 用“矛盾”，"
    "补充/改写已有结论用“修订”，全新结论用“新增”。confidence 用 高|中|低。\n"
    "只输出 JSON，不要代码块：\n"
    '{{"items":[{{"statement":"","confidence":"高|中|低","page":"省份-山东","tag":"新增|修订|矛盾",'
    '"insight_ids":[1]}}],"report":{{"unsure":[],"proposed_rules":[],"useless_sources":[]}}}}\n'
    "report.unsure：你拿不准、需要主人判断的问题；proposed_rules：建议新增的整理规则；"
    "useless_sources：本周价值低的来源。\n\n"
    "{rules}\n\n## 允许的页面\n{pages}\n\n## 已有认知页（节选）\n{existing}\n\n## 本周洞见\n{insights}\n"
)


def iso_week(now: datetime) -> str:
    """'2026-W49' for the CST date of `now`."""
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    y, w, _ = now.astimezone(_CST).isocalendar()
    return f"{y}-W{w:02d}"


def allowed_pages(topics: list[str]) -> list[str]:
    from services.hermes.province_dossier import DOSSIER_PROVINCES
    stems = [t for t in topics if t and t not in _EXCLUDED_TOPICS]
    return [f"省份-{p}" for p in DOSSIER_PROVINCES] + [f"专题-{t}" for t in stems]


def _topic_stems(client) -> list[str]:
    try:
        items = client.list_items(f"{vw.VAULT_ROOT}/topics")
    except Exception as exc:
        logger.warning("beliefs: topics listing failed: %s", exc)
        return []
    return [i["name"][:-3] for i in items if i.get("name", "").endswith(".md")]


def _existing_pages(client, provinces: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for prov in provinces[:MAX_PAGES]:
        page = f"省份-{prov}"
        try:
            raw = client.read_file_by_path(f"{vw.VAULT_ROOT}/{PAGE_AREA}/{page}.md")
            out[page] = raw.decode("utf-8", errors="replace")[:PAGE_CHARS]
        except Exception:
            continue  # missing/unreadable page: skip, not fatal
    return out


def _parse_json(text: str) -> dict:
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    data = json.loads(t)
    if not isinstance(data, dict):
        raise ValueError("LLM output is not a JSON object")
    return data


def _strs(v) -> list[str]:
    return [" ".join(str(x).split()) for x in v if str(x).strip()] if isinstance(v, list) else []


def _link(path: str) -> str:
    return f"[[{path[:-3] if path.endswith('.md') else path}]]"


def render_draft(week: str, items: list[dict], report: dict, evidence: dict) -> str:
    """`evidence` is keyed by the item's 1-based sequence number -> list of link/KB# strings."""
    compact = week.replace("-", "")
    created = datetime.now(tz=_CST).isoformat(timespec="seconds")
    lines = ["---", "note_type: belief_draft", f"week: {week}", f"created: {created}",
             "review_status: draft", "---", "", f"# {week} 认知草稿", "",
             "勾选要保留的条目，可改写措辞或 → 目标页，完成后把 review_status 改为 reviewed。", ""]
    for n, it in enumerate(items, 1):
        lines.append(f"- [ ] (B-{compact}-{n:02d}) {it['statement']} · 置信度:{it['confidence']}"
                     f" · → {PAGE_AREA}/{it['page']}")
        ev = " ".join(evidence.get(n, [])) or "无"
        lines.append(f"  证据: {ev} #{it['tag']}")
    lines += ["", "## 图书管理员的问题", ""]
    unfiled = report.get("unfiled") or []
    lines.append(f"### 本周未归类笔记: {report.get('unfiled_count', len(unfiled))}")
    lines += [f"- {_link(p)}" for p in unfiled[:UNFILED_LINKS]]
    lines += ["", "### 守则", f"- 待确认规则: {report.get('pending_rules', 0)} 条"]
    for key, title in (("unsure", "拿不准的问题"), ("proposed_rules", "建议新增的规则"),
                       ("useless_sources", "价值低的来源"), ("dropped", "被丢弃的条目(页面不在允许列表)")):
        vals = report.get(key) or []
        if vals:
            lines += ["", f"### {title}"] + [f"- {v}" for v in vals]
    return "\n".join(lines).rstrip() + "\n"


def _unfiled(conn, lib, since: datetime) -> list[str]:
    rows = lib._read(conn, _Q_LEDGER_WEEK, (since,))
    docs = lib._load_docs(conn, {r[1] for r in rows})
    out = []
    for path, doc_id in rows:
        d = docs.get(doc_id)
        if d is None:
            continue
        if (d.get("province") or d.get("region_province") or "").strip():
            continue
        if (d.get("category") or "") in ("other", ""):
            out.append(path)
    return out


def build_weekly_draft(pg_url: str, api_key: str, now: Optional[datetime] = None,
                       client=None) -> dict:
    res = {"path": None, "items": 0, "skipped": None, "error": None}
    from services.knowledge_pool import librarian as lib
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    week = iso_week(now)
    path = f"{DRAFT_AREA}/{week}.md"
    conn = None
    try:
        try:
            exists, _ = lib._existing_etag(path)
        except Exception as exc:
            res["error"] = f"draft existence check failed: {type(exc).__name__}: {exc}"[:300]
            return res
        if exists:
            res["skipped"] = "本周草稿已存在"
            return res
        conn = lib._connect(pg_url)
        rules = lr.load_rules()
        floor = _CONF_FLOOR[rules.params["belief_min_confidence"]]
        since = now - timedelta(days=7)
        ins = lib._read(conn, _Q_INSIGHTS, (since, floor))
        if not ins:
            res["skipped"] = "无新洞见"
            return res
        insights = {r[0]: dict(id=r[0], text=r[1], type=r[2], province=r[3] or "",
                               confidence=r[4], docs=list(r[5] or [])) for r in ins}
        if client is None:
            from shared.anthropic_client import is_llm_available, make_client
            if not is_llm_available(api_key):
                res["error"] = "LLM not available"
                return res
            client = make_client(api_key)
        vclient = vw._client()
        topics = _topic_stems(vclient) if vclient else []
        allowed = allowed_pages(topics)
        provs = sorted({i["province"] for i in insights.values() if i["province"]})
        existing = _existing_pages(vclient, provs) if vclient else {}
        prompt = _PROMPT.format(
            rules=lr.prompt_block(rules),
            pages="\n".join(f"- {p}" for p in allowed),
            existing="\n\n".join(f"### {k}\n{v}" for k, v in existing.items()) or "(无)",
            insights="\n".join(f"[{i['id']}] ({i['type']}/{i['province'] or '全国'}/{i['confidence']}) "
                               f"{i['text']}" for i in insights.values()))
        resp = client.messages.create(model=MODEL, max_tokens=MAX_TOKENS,
                                      messages=[{"role": "user", "content": prompt}])
        data = _parse_json(resp.content[0].text)
        raw_items = data.get("items") if isinstance(data.get("items"), list) else []
        llm_rep = data.get("report") if isinstance(data.get("report"), dict) else {}

        items, dropped = [], []
        for it in raw_items:
            if not isinstance(it, dict):
                continue
            stmt = " ".join(str(it.get("statement") or "").split())
            page = str(it.get("page") or "").strip()
            if not stmt:
                continue
            if page not in allowed:
                dropped.append(f"{page or '(空)'}: {stmt}")
                continue
            conf = str(it.get("confidence") or "")
            tag = str(it.get("tag") or "")
            ids = [i for i in (it.get("insight_ids") or []) if isinstance(i, int) and i in insights]
            items.append(dict(statement=stmt, confidence=conf if conf in ("高", "中", "低") else "中",
                              page=page, tag=tag if tag in _TAGS else "新增", insight_ids=ids))
        items = items[: rules.params["belief_max_items"]]

        doc_ids = sorted({d for it in items for i in it["insight_ids"] for d in insights[i]["docs"]})
        paths = {}
        if doc_ids:
            for doc_id, p in lib._read(conn, _Q_LEDGER_BY_DOC, (doc_ids,)):
                paths.setdefault(doc_id, p)
        evidence = {}
        for n, it in enumerate(items, 1):
            seen = []
            for i in it["insight_ids"]:
                for d in insights[i]["docs"]:
                    link = _link(paths[d]) if d in paths else f"KB#{d}"
                    if link not in seen:
                        seen.append(link)
            evidence[n] = seen[:EVIDENCE_LINKS]

        unfiled = _unfiled(conn, lib, since)
        pending = sum(1 for ln in (rules.body or "").split("\n") if ln.lstrip().startswith("- [待确认"))
        report = dict(unfiled=unfiled, unfiled_count=len(unfiled), pending_rules=pending,
                      unsure=_strs(llm_rep.get("unsure")),
                      proposed_rules=_strs(llm_rep.get("proposed_rules")),
                      useless_sources=_strs(llm_rep.get("useless_sources")), dropped=dropped)
        text = render_draft(week, items, report, evidence)
        item = vw._upload_item(DRAFT_AREA, f"{week}.md", text)
        if not item:
            res["error"] = f"vault upload failed: {vw.last_error or 'unknown error'}"[:300]
            return res
        res["path"], res["items"] = item["path"], len(items)
    except Exception as exc:
        logger.exception("weekly beliefs draft failed")
        res["error"] = f"{type(exc).__name__}: {exc}"[:300]
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return res
