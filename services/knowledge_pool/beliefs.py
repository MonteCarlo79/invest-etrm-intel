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
MAX_TOKENS = 12000
MAX_PAGES = 10
PAGE_CHARS = 2000
UNFILED_LINKS = 10
EVIDENCE_LINKS = 6

_CST = timezone(timedelta(hours=8))
_EXCLUDED_TOPICS = {"_index", "数据总览"}
_CONF_FLOOR = {"high": ["high"], "medium": ["high", "medium"], "low": ["high", "medium", "low"]}
_CONF_ZH = {"high": "高", "medium": "中", "low": "低"}
_TAGS = ("新增", "修订", "矛盾")
_WORK_KIND = {"correction": "纠错", "rule": "规则", "decision": "决定", "outcome": "结果", "belief": "观点"}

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
    "最多 {max_items} 条，按重要性排序；每条 statement 不超过 80 字；report 每类最多 5 条。\n"
    "用 submit_beliefs 工具提交，结构如下：\n"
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


_STRS = {"type": "array", "items": {"type": "string"}}
_TOOL = {
    "name": "submit_beliefs",
    "description": "提交本周认知条目和整理报告",
    "input_schema": {
        "type": "object",
        "properties": {
            "items": {"type": "array", "items": {
                "type": "object",
                "properties": {
                    "statement": {"type": "string"},
                    "confidence": {"type": "string", "enum": ["高", "中", "低"]},
                    "page": {"type": "string"},
                    "tag": {"type": "string", "enum": list(_TAGS)},
                    "insight_ids": {"type": "array", "items": {"type": "integer"}},
                },
                "required": ["statement", "confidence", "page", "tag", "insight_ids"],
            }},
            "report": {"type": "object", "properties": {
                "unsure": _STRS, "proposed_rules": _STRS, "useless_sources": _STRS}},
        },
        "required": ["items", "report"],
    },
}


def _tool_payload(resp) -> dict:
    """Forced tool call → structured args (quotes in Chinese text can't break it); text reply → JSON parse."""
    for block in resp.content:
        if getattr(block, "type", None) == "tool_use" and isinstance(getattr(block, "input", None), dict):
            return block.input
    return _parse_json("".join(getattr(b, "text", "") for b in resp.content))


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


def render_draft(week: str, items: list[dict], report: dict, evidence: dict,
                 code: Optional[str] = None) -> str:
    """`evidence` is keyed by the item's 1-based sequence number -> list of link/KB# strings.
    `code` overrides the id stem (e.g. 2026W51A for a catch-up draft, so ids never collide)."""
    compact = code or week.replace("-", "")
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
        vclient = vw._client()
        work_items, work_errors = [], []
        if vclient:
            from services.knowledge_pool import give_agent
            work_items, work_errors = give_agent.harvest(vclient, vw.VAULT_ROOT, now)
        if not ins and not work_items:
            res["skipped"] = "无新洞见"
            return res
        insights = {r[0]: dict(id=r[0], text=r[1], type=r[2], province=r[3] or "",
                               confidence=r[4], docs=list(r[5] or [])) for r in ins}
        raw_items, llm_rep, allowed = [], {}, []
        if ins:
            if client is None:
                from shared.anthropic_client import is_llm_available, make_client
                if not is_llm_available(api_key):
                    res["error"] = "LLM not available"
                    return res
                client = make_client(api_key)
            topics = _topic_stems(vclient) if vclient else []
            allowed = allowed_pages(topics)
            provs = sorted({i["province"] for i in insights.values() if i["province"]})
            existing = _existing_pages(vclient, provs) if vclient else {}
            prompt = _PROMPT.format(
                max_items=rules.params["belief_max_items"],
                rules=lr.prompt_block(rules),
                pages="\n".join(f"- {p}" for p in allowed),
                existing="\n\n".join(f"### {k}\n{v}" for k, v in existing.items()) or "(无)",
                insights="\n".join(f"[{i['id']}] ({i['type']}/{i['province'] or '全国'}/{i['confidence']}) "
                                   f"{i['text']}" for i in insights.values()))
            resp = client.messages.create(model=MODEL, max_tokens=MAX_TOKENS,
                                          tools=[_TOOL],
                                          tool_choice={"type": "tool", "name": "submit_beliefs"},
                                          messages=[{"role": "user", "content": prompt}])
            if getattr(resp, "stop_reason", None) == "max_tokens":
                res["error"] = "LLM 输出被截断（max_tokens）"
                return res
            data = _tool_payload(resp)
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

        # Owner's work-lane 给 agent items: verbatim (no LLM), after the insight items.
        for w in work_items:
            item, ev = _work_entry(w)
            items.append(item)
            evidence[len(items)] = ev

        unfiled = _unfiled(conn, lib, since)
        pending = sum(1 for ln in (rules.body or "").split("\n") if ln.lstrip().startswith("- [待确认"))
        report = dict(unfiled=unfiled, unfiled_count=len(unfiled), pending_rules=pending,
                      unsure=_strs(llm_rep.get("unsure")),
                      proposed_rules=_strs(llm_rep.get("proposed_rules")),
                      useless_sources=_strs(llm_rep.get("useless_sources")) +
                      [f"工作笔记读取失败: {e}" for e in work_errors], dropped=dropped)
        text = render_draft(week, items, report, evidence)
        item = vw._upload_item(DRAFT_AREA, f"{week}.md", text)
        if not item:
            res["error"] = f"vault upload failed: {vw.last_error or 'unknown error'}"[:300]
            return res
        res["path"], res["items"] = item["path"], len(items)
        if work_items:
            res["work_items"] = len(work_items)
            from services.knowledge_pool import give_agent
            seen = give_agent.load_seen(vclient, vw.VAULT_ROOT) | {w["hash"] for w in work_items}
            if not give_agent.save_seen(seen):
                logger.warning("give_agent: seen-state save failed; items may repeat next week")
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


def _work_entry(w: dict) -> tuple[dict, list[str]]:
    """A harvested 给 agent item as a draft entry (verbatim, no LLM) + its evidence links."""
    kind = _WORK_KIND[w["kind"]] + ("，自动" if w.get("auto") else "")
    stmt = f"（{kind}）{w['statement']}".replace("→", "⇒").replace(" · ", "，")
    item = dict(statement=stmt, confidence=w["confidence"], page=w["page"],
                tag="修订" if w["kind"] == "correction" else "新增", insight_ids=[])
    return item, [f"`{w['source']}`", f"给agent:{w['agent']}"]


# One-off catch-up drafts: (id letter, file label) per lane, 04 first.
_CATCHUP = {"04_investment_policy": ("A", "04投资政策"), "01_trading": ("B", "01交易"),
            "05_asset_management": ("C", "05资管与07集团用电"), "07_group_power_price": ("C", "05资管与07集团用电")}


def build_catchup_drafts(now: Optional[datetime] = None, max_items: int = 500) -> dict:
    """Every waiting 给 agent item, one draft per lane group (`<week>-补课-<label>.md`, 04 first), so the
    weekly draft starts from an empty queue. No LLM. Items are marked harvested once their draft is up."""
    from services.knowledge_pool import give_agent
    res = {"drafts": [], "items": 0, "error": None}
    now = now or datetime.now(timezone.utc)
    vclient = vw._client()
    if vclient is None:
        res["error"] = "vault client unavailable"
        return res
    work, errors = give_agent.harvest(vclient, vw.VAULT_ROOT, now, max_items=max_items)
    week = iso_week(now)
    groups: dict[tuple[str, str], list[dict]] = {}
    for w in work:
        groups.setdefault(_CATCHUP[w["lane"]], []).append(w)
    done: set[str] = set()
    for (letter, label), ws in sorted(groups.items()):
        items, evidence = [], {}
        for w in ws:
            item, ev = _work_entry(w)
            items.append(item)
            evidence[len(items)] = ev
        name = f"{week}-补课-{label}"
        report = dict(unfiled=[], unfiled_count=0, pending_rules=0,
                      useless_sources=[f"工作笔记读取失败: {e}" for e in errors])
        text = render_draft(name, items, report, evidence, code=week.replace("-", "") + letter)
        up = vw._upload_item(DRAFT_AREA, f"{name}.md", text)
        if not up:
            res["error"] = f"vault upload failed ({name}): {vw.last_error or 'unknown error'}"[:300]
            break
        res["drafts"].append(up["path"])
        res["items"] += len(items)
        done |= {w["hash"] for w in ws}
    if done and not give_agent.save_seen(give_agent.load_seen(vclient, vw.VAULT_ROOT) | done):
        res["error"] = ((res["error"] or "") + " seen-state save failed; items may repeat").strip()
    return res


# ── Merge reviewed drafts into 认知 pages; mirror approved beliefs to agent_memory ──

MEMORY_APPS = {"default": ["spot_market", "bess_map"],
               "省份-蒙西": ["spot_market", "bess_map", "mengxi_trader"],
               "工作反馈-交易": ["mengxi_trader"]}
MEMORY_CATEGORY = "approved_belief"
SOURCE_PREFIX = "认知:"
_GRAPH = "https://graph.microsoft.com/v1.0"

_ITEM_RE = re.compile(r"^-\s*\[([xX ])\]\s*\(\s*(B-\d{4}W\d{2}[A-Z]?-\d{2,3})\s*\)\s*(.*)$")
_TICKED_RE = re.compile(r"^-\s*\[[xX]\]")
_ID_RE = re.compile(r"B-\d{4}W\d{2}[A-Z]?-\d{2,3}")
_CONF_RE = re.compile(r"置信度\s*[:：]\s*([^\s·→]+)")

_Q_MIRROR = (
    "INSERT INTO marketdata.agent_memory (app, category, subject, content, source) "
    "SELECT %s, 'approved_belief', %s, %s, %s WHERE NOT EXISTS ("
    "SELECT 1 FROM marketdata.agent_memory WHERE app = %s AND source = %s AND active)"
)
_Q_BELIEF_ROWS = (
    "SELECT id, subject, source FROM marketdata.agent_memory "
    "WHERE category = 'approved_belief' AND active AND source LIKE %s"
)
_Q_DEACTIVATE = "UPDATE marketdata.agent_memory SET active = FALSE WHERE id = ANY(%s)"


def _page_name(target: str) -> tuple[Optional[str], Optional[str]]:
    """(page stem under 认知/, None) or (None, rejection reason)."""
    t = target.strip()
    if t.endswith(".md"):
        t = t[:-3].strip()
    if not t.startswith(f"{PAGE_AREA}/"):
        return None, f"目标页不在 {PAGE_AREA}/ 下: {t or '(空)'}"
    stem = t[len(PAGE_AREA) + 1:].strip()
    if not stem or "/" in stem or ".." in stem or "_drafts" in stem or "_archive" in stem:
        return None, f"目标页不允许: {t}"
    return stem, None


def parse_ticked_items(text: str) -> tuple[list[dict], list[str]]:
    """Ticked `- [x] (B-…) statement · 置信度:x · → 认知/<page>` lines -> (items, rejected reasons).
    Indented lines (evidence) and unticked items are ignored; a ticked line the item pattern
    cannot read is rejected as 无法解析 (so it is reported, never silently dropped)."""
    items, rejected = [], []
    for line in (text or "").split("\n"):
        m = _ITEM_RE.match(line.rstrip())
        if not m:
            if _TICKED_RE.match(line):
                rejected.append(f"{line.strip()[:60]}: 无法解析")
            continue
        if m.group(1) == " ":
            continue
        bid, rest = m.group(2), m.group(3)
        if "→" not in rest:
            rejected.append(f"{bid}: 缺少 → 目标页")
            continue
        cut = min(i for i in (rest.find(" · "), rest.find("→")) if i >= 0)
        statement = " ".join(rest[:cut].split())
        page, why = _page_name(rest.rsplit("→", 1)[1])
        if why:
            rejected.append(f"{bid}: {why}")
            continue
        if not statement:
            rejected.append(f"{bid}: 陈述为空")
            continue
        conf = _CONF_RE.search(rest[:rest.rfind("→")])
        items.append({"id": bid, "statement": statement,
                      "confidence": conf.group(1) if conf else "—", "page": page})
    return items, rejected


def _insert_in_section(lines: list[str], heading: str, new: list[str],
                       before: Optional[str] = None) -> list[str]:
    """Append `new` at the end of section `heading` (created before `before` or at EOF)."""
    idx = next((i for i, ln in enumerate(lines) if ln.strip() == heading), None)
    if idx is None:
        at = next((i for i, ln in enumerate(lines) if before and ln.strip() == before), None)
        block = [heading, ""] + new + [""]
        if at is None:
            while lines and not lines[-1].strip():
                lines.pop()
            return lines + [""] + block
        return lines[:at] + block + lines[at:]
    end = next((i for i in range(idx + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    pos = end
    while pos > idx + 1 and not lines[pos - 1].strip():
        pos -= 1
    if pos == idx + 1:
        new = [""] + new
    return lines[:pos] + new + lines[pos:]


def merge_into_page(page_text: Optional[str], page: str, items: list[dict], today: str) -> str:
    """Add the items whose id is not already on the page: a bullet under `## 认知` and a
    `## 变更记录` line. A missing page (None) is created with belief_page frontmatter."""
    if page_text is None:
        page_text = (f"---\nnote_type: belief_page\nscope: {page}\nreview_status: reviewed\n---\n\n"
                     f"# {page}\n\n## 认知\n\n## 变更记录\n")
    present = set(_ID_RE.findall(page_text))
    fresh = []
    for it in items:
        if it["id"] not in present:
            present.add(it["id"])
            fresh.append(it)
    if not fresh:
        return page_text
    lines = page_text.rstrip("\n").split("\n")
    lines = _insert_in_section(
        lines, "## 认知",
        [f"- {it['statement']}（{it['id']} · 置信度:{it['confidence']} · {today}）" for it in fresh],
        before="## 变更记录")
    lines = _insert_in_section(lines, "## 变更记录", [f"- {today} 新增 {it['id']}" for it in fresh])
    return "\n".join(lines).rstrip("\n") + "\n"


def _status(exc) -> Optional[int]:
    return getattr(getattr(exc, "response", None), "status_code", None)


def _page_path(page: str) -> str:
    return f"{vw.VAULT_ROOT}/{PAGE_AREA}/{page}.md"


def _fetch_page(client, page: str) -> Optional[tuple[str, Optional[str]]]:
    """(text, eTag) of a 认知 page; None on 404; raises otherwise. eTag before content."""
    full = _page_path(page)
    from urllib.parse import quote
    try:
        meta = client._get(f"{_GRAPH}/me/drive/root:/{quote(full, safe='/')}",
                           params={"$select": "eTag"})
        raw = client.read_file_by_path(full)
    except Exception as exc:
        if _status(exc) == 404:
            return None
        raise
    return raw.decode("utf-8", errors="replace"), meta.get("eTag")


def _mirror(conn, page: str, items: list[dict]) -> None:
    """Insert each item once per app (no active app+source row yet); commit. Raises on DB error."""
    apps = MEMORY_APPS.get(page, MEMORY_APPS["default"])
    cur = conn.cursor()
    try:
        for it in items:
            src = f"{SOURCE_PREFIX}{it['id']}"
            for app in apps:
                cur.execute(_Q_MIRROR, (app, page, it["statement"], src, app, src))
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            cur.close()
        except Exception:
            pass


def _review_status(text: str) -> str:
    if not text.startswith("---"):
        return ""
    for line in text.split("\n")[1:]:
        if line.strip() == "---":
            break
        key, sep, val = line.partition(":")
        if sep and key.strip() == "review_status":
            return val.strip().strip("'\"")
    return ""


def _merge_page(conn, client, page: str, items: list[dict], today: str, stats: dict) -> bool:
    """Merge one page's items + mirror them. True when the page is fully done."""
    path = f"{PAGE_AREA}/{page}.md"
    try:
        got = _fetch_page(client, page)
    except Exception as exc:
        stats["errors"].append(f"认知页读取失败 ({path}): {type(exc).__name__}: {exc}"[:300])
        return False
    text, etag = got if got else (None, None)
    present = set(_ID_RE.findall(text or ""))
    fresh = [it for it in items if it["id"] not in present]
    if fresh:
        if got is None:
            try:
                if _fetch_page(client, page) is not None:
                    stats["conflicts"] += 1  # created meanwhile: retry next run
                    return False
            except Exception as exc:
                stats["errors"].append(f"认知页读取失败 ({path}): {type(exc).__name__}: {exc}"[:300])
                return False
        elif not etag:
            stats["errors"].append(f"认知页无 eTag，跳过 ({path})")
            return False
        new_text = merge_into_page(text, page, fresh, today)
        # Existing page: If-Match; new page: "fail" so a page created meanwhile is never clobbered.
        kw = {"if_match": etag} if got else {"conflict_behavior": "fail"}
        item = vw._upload_item(PAGE_AREA, f"{page}.md", new_text, **kw)
        if not item:
            err = vw.last_error or ""
            if "412" in err or "409" in err:
                stats["conflicts"] += 1
            else:
                stats["errors"].append(f"认知页写入失败 ({path}): {vw.last_error or 'unknown error'}"[:300])
            return False
        stats["merged"] += len({it["id"] for it in fresh})
        text = new_text
    stats["skipped_existing"] += len(items) - len(fresh)
    # Mirror only beliefs that are on the page's `## 认知` section now: one the owner deleted
    # (id left only in 变更记录) is not re-inserted into agent_memory.
    section = _belief_section(text or "") or ""
    try:
        _mirror(conn, page, [it for it in items if it["id"] in section])
    except Exception as exc:
        stats["errors"].append(f"agent_memory 同步失败 ({path}): {type(exc).__name__}: {exc}"[:300])
        return False
    return True


def merge_reviewed(conn, today: Optional[str] = None) -> dict:
    """Merge every `review_status: reviewed` draft's ticked items into its 认知 pages, mirror
    them to agent_memory, archive fully-merged drafts, then sync agent_memory with the pages.
    Never raises; problems land in stats["errors"] (conflicts are retried next run)."""
    stats = {"drafts": 0, "merged": 0, "skipped_existing": 0, "conflicts": 0, "archived": 0,
             "rejected": [], "errors": []}
    today = today or datetime.now(tz=_CST).strftime("%Y-%m-%d")
    client = vw._client()
    if client is None:
        return stats
    try:
        try:
            listing = client.list_items(f"{vw.VAULT_ROOT}/{DRAFT_AREA}")
        except Exception as exc:
            if _status(exc) != 404:
                stats["errors"].append(f"草稿目录读取失败: {type(exc).__name__}: {exc}"[:300])
            listing = []
        for entry in sorted(listing, key=lambda e: e.get("name", "")):
            name = entry.get("name", "")
            if "folder" in entry or not name.endswith(".md"):
                continue
            full = f"{vw.VAULT_ROOT}/{DRAFT_AREA}/{name}"
            try:
                text = client.read_file_by_path(full).decode("utf-8", errors="replace")
            except Exception as exc:
                stats["errors"].append(f"草稿读取失败 ({name}): {type(exc).__name__}: {exc}"[:300])
                continue
            if _review_status(text) != "reviewed":
                continue
            stats["drafts"] += 1
            items, rejected = parse_ticked_items(text)
            stats["rejected"] += [f"{name}: {r}" for r in rejected]
            by_page: dict[str, list[dict]] = {}
            for it in items:
                by_page.setdefault(it["page"], []).append(it)
            ok = True
            for page, its in by_page.items():
                ok = _merge_page(conn, client, page, its, today, stats) and ok
            if not ok:
                continue
            try:
                client.move_item(full, f"{vw.VAULT_ROOT}/{ARCHIVE_AREA}")
                stats["archived"] += 1
            except Exception as exc:
                stats["errors"].append(f"草稿归档失败 ({name}): {type(exc).__name__}: {exc}"[:300])
    except Exception as exc:
        logger.exception("beliefs merge failed")
        stats["errors"].append(f"{type(exc).__name__}: {exc}"[:300])
    stats["sync"] = sync_belief_memory(conn)
    return stats


def _belief_section(text: str) -> Optional[str]:
    """Body of the `## 认知` section (to the next `## ` line or EOF); None without the heading.
    The 变更记录 lines keep every id, so presence is only judged inside this section."""
    lines = text.split("\n")
    idx = next((i for i, ln in enumerate(lines) if ln.strip() == "## 认知"), None)
    if idx is None:
        return None
    end = next((i for i in range(idx + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    return "\n".join(lines[idx + 1:end])


def sync_belief_memory(conn) -> dict:
    """Deactivate approved_belief rows whose id is no longer on their 认知 page (or whose page
    is gone). Does nothing when the 认知/ listing fails; never touches rows of an unreadable page."""
    out = {"deactivated": 0, "error": None}
    client = vw._client()
    if client is None:
        return out
    try:
        listing = client.list_items(f"{vw.VAULT_ROOT}/{PAGE_AREA}")
    except Exception as exc:
        out["error"] = f"认知目录读取失败: {type(exc).__name__}: {exc}"[:300]
        logger.warning("beliefs sync: %s", out["error"])
        return out
    pages = {e["name"][:-3] for e in listing
             if "folder" not in e and e.get("name", "").endswith(".md")}
    try:
        from services.knowledge_pool import librarian as lib
        rows = lib._read(conn, _Q_BELIEF_ROWS, (f"{SOURCE_PREFIX}%",))
        by_page: dict[str, list[tuple]] = {}
        for rid, subject, source in rows:
            if _page_name(f"{PAGE_AREA}/{subject or ''}")[0] == subject:
                by_page.setdefault(subject, []).append((rid, source[len(SOURCE_PREFIX):]))
        stale = []
        for page, prow in by_page.items():
            if page not in pages:
                # Unlisted: deactivate only when a direct fetch confirms the page is gone (404).
                try:
                    gone = _fetch_page(client, page) is None
                except Exception as exc:
                    logger.warning("beliefs sync: page check failed (%s): %s", page, exc)
                    gone = False
                if gone:
                    stale += [rid for rid, _ in prow]
                continue
            try:
                text = client.read_file_by_path(_page_path(page)).decode("utf-8", errors="replace")
            except Exception as exc:
                logger.warning("beliefs sync: page read failed (%s): %s", page, exc)
                continue
            section = _belief_section(text)
            if section is None:
                continue  # no `## 认知` heading (or empty page): leave its rows alone
            stale += [rid for rid, bid in prow if bid not in section]
        if stale:
            cur = conn.cursor()
            try:
                cur.execute(_Q_DEACTIVATE, (stale,))
                conn.commit()
            finally:
                cur.close()
            out["deactivated"] = len(stale)
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        out["error"] = f"{type(exc).__name__}: {exc}"[:300]
        logger.warning("beliefs sync failed: %s", exc)
    return out
