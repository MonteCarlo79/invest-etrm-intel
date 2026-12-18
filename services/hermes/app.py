from __future__ import annotations
import asyncio
import collections
import hashlib
import hmac as _hmac
import json as _json
import os
import logging
import threading
import time
from typing import Optional

logging.basicConfig(level=logging.INFO)

# sender_id → [{filename, text, ts}] — last 5 uploaded file texts cached for DRAFT_REPORT (2h TTL)
import time as _time
_report_file_cache: dict[str, list[dict]] = {}
# sender_id → {"files": [{filename, text}], "ts": float} — explicit report session (files tagged by user)
_report_sessions: dict[str, dict] = {}

# sender_id → (folder_path, remaining_count)
# remaining_count: N = save next N files to this folder; -1 = unlimited until cleared
_pending_folders: dict[str, tuple[str, int]] = {}
# sender_id → user hint for AI-based market-fundamentals classification
_pending_classify: dict[str, str] = {}
# sender_id → (category, hint) for knowledge base ingestion
_pending_kb_ingest: dict[str, tuple[str, str]] = {}
# sender_id → remaining image count for capcomp image ingest (KB + province_cap_comp ETL)
_pending_capcomp_ingest: dict[str, int] = {}
# sender_id → {fill_table, fill_province, fill_month} — pending gap fill via file upload
_pending_gap_fill: dict[str, dict] = {}
# message_id → {sender_id, filename, file_key, resource_type, current_folder}
# allows the post-upload routing card to re-route files to a different folder
_pending_reroute: dict[str, dict] = {}
# sender_id → (folder_path, region_label) — survey/research-report mode
_pending_survey: dict[str, tuple[str, str]] = {}
# key=open_id, value={"question": str, "answer": str, "api_key": str, "ts": float}
_pending_internet: dict[str, dict] = {}
from fastapi import FastAPI, BackgroundTasks, Query, Request, Response
from apscheduler.schedulers.background import BackgroundScheduler
from services.hermes.models import InboundMessage
from services.hermes.agent import HermesAgent
from services.hermes.tasks_client import TasksClient
from services.hermes.wecom_client import WeComClient
from services.hermes.feishu_client import FeishuClient
from services.hermes.telegram_client import TelegramClient
from services.hermes.onedrive_client import OneDriveClient
from services.hermes.outlook_client import OutlookClient
from services.hermes.scheduler import send_due_reminders, send_morning_briefing, send_email_digest, summarize_emails
from services.hermes.mengxi_ranking_report import (
    send_daily_ranking as _send_mengxi_ranking,
    compute_and_store_nodal_pf_monthly as _compute_nodal_pf_monthly,
    compute_and_store_nodal_pf_annual as _compute_nodal_pf_annual,
    compute_and_store_nodal_pf_daily as _compute_nodal_pf_daily,
)
from services.hermes.mengxi_bess_screener import screen_new_bess as _screen_new_bess
from services.hermes.news_screener import screen_news_sources as _screen_news_sources, get_sources as _ns_get_sources, backfill_source as _backfill_source
from shared.anthropic_client import is_llm_available as _is_llm_available
from services.hermes.capacity_screener import screen_installed_capacity as _screen_capacity
from services.hermes.market_report import send_daily_report as _send_daily_report, send_monthly_report as _send_monthly_report
from services.hermes.nodal_scraper import scrape_daily as _scrape_nodal_daily, scrape_date as _scrape_nodal_date, format_summary as _nodal_summary
from services.hermes.spot_ingest_bridge import is_spot_pdf, ingest_pdf_bytes
from services.spot_ingest.monthly_report import (
    infer_report_month, ingest_monthly_report, is_spot_monthly_pdf,
)
from services.hermes.market_classifier import classify_to_market_fundamentals, is_document_file
from services.hermes.capacity_etl import upsert_capacity, is_capacity_file
from services.hermes.sysopfee_etl import upsert_sysopfee, is_sysopfee_file
from services.hermes.sysopfee_screener import screen_sysopfee as _screen_sysopfee
from services.hermes.daili_etl import upsert_daili_file as _upsert_daili_file, is_daili_file
from services.exchange_reports.ingestor import ingest_report as _ingest_exchange_report, is_exchange_report
from services.hermes.daili_screener import screen_daili as _screen_daili
from services.hermes.capcomp_screener import screen_capcomp as _screen_capcomp, get_scan_status as _get_capcomp_status
from services.hermes.fuel_fleet_screener import screen_fuel_fleet as _screen_fuel_fleet
from services.hermes.capcomp_etl import resolve_conflict as _resolve_conflict
from services.hermes.capcomp_manual_etl import (
    extract_capcomp_from_text as _capcomp_from_text,
    extract_capcomp_from_file as _capcomp_from_file,
    extract_capcomp_from_url as _capcomp_from_url,
    extract_capcomp_from_image as _capcomp_from_image,
    is_capcomp_file,
    format_result_message as _capcomp_fmt,
)
from services.hermes.capacity_manual_etl import (
    extract_capacity_from_text as _capacity_from_text,
    extract_capacity_from_file as _capacity_from_file,
    extract_capacity_from_url as _capacity_from_url,
    is_capacity_file_extended,
    format_result_message as _capacity_fmt,
)
from services.hermes.thinking_agent import ThinkingAgent
from services.hermes.data_patrol import (
    run_patrol as _run_patrol,
    build_detail_card as _patrol_detail_card,
    build_fill_card as _patrol_fill_card,
    get_last_report as _patrol_last_report,
)
from datetime import datetime

# ── KB digest pipeline shims (module-level so tests can patch them) ──────────
def _synthesis_pipeline_cls(api_key: str, workers: int = 1):
    from services.knowledge_pool.synthesis import SynthesisPipeline
    return SynthesisPipeline(api_key, workers=workers)


def _digest_spot_kb_docs(api_key: str, limit: int = 30) -> int:
    from services.knowledge_pool.expert_memory import digest_spot_kb_docs
    return digest_spot_kb_docs(api_key=api_key, limit=limit)


from shared.usage_meter import with_usage_tag as _with_usage_tag
from services.hermes.investment_assumptions_job import _mirror_investment_assumptions
from services.hermes.zone_rules_job import mirror_zone_notes
from services.hermes.mengxi_pnl_notes import write_mengxi_pnl_notes


# ── Library v1: default document ingest + nightly librarian ──────────────────

_AUTO_INGEST_EXTS = {"pdf", "docx", "doc", "pptx", "ppt", "txt", "md",
                     "png", "jpg", "jpeg", "webp"}


def _should_auto_ingest(filename: str) -> bool:
    """Documents/images sent to Hermes go to the KB by default; spreadsheets never do."""
    if "." not in filename:
        return False
    return filename.rsplit(".", 1)[-1].lower() in _AUTO_INGEST_EXTS


def _default_kb_ingest(filename: str, resource_type: str) -> bool:
    """Default-branch rule in _handle_file_message: documents only, and not the files
    whose own handlers already route them (daily/monthly spot PDFs, exchange reports)."""
    if not _should_auto_ingest(filename):
        return False
    if resource_type == "file" and (is_spot_pdf(filename) or is_spot_monthly_pdf(filename)):
        return False
    return not is_exchange_report(filename)


def _vault_alert_sender(feishu, owner_open_id: str):
    """send(text) → one Feishu text to the owner, or None when Feishu/owner is not set."""
    if not (feishu and owner_open_id):
        return None
    return lambda text: feishu.send_text(open_id=owner_open_id, text=text)


@_with_usage_tag("librarian")
def _run_librarian_job(pg_url: str, api_key: str, feishu, owner_open_id: str) -> dict:
    """Scheduler wrapper: librarian.run + last-run stats in hermes_settings + auth alert.
    Never raises."""
    import psycopg2
    from services.knowledge_pool import librarian, vault_ledger
    _log = logging.getLogger(__name__)
    dsn = pg_url.replace("postgresql+psycopg2://", "postgresql://", 1)

    try:
        stats = librarian.run(pg_url, api_key)
    except Exception as exc:  # librarian.run catches its own errors; belt and braces
        _log.error("[librarian] run raised: %s", exc)
        stats = {"error": f"{type(exc).__name__}: {exc}"[:300]}

    try:
        conn = psycopg2.connect(dsn, connect_timeout=5)
        try:
            vault_ledger.set_setting(conn, "librarian_last_run",
                                     _json.dumps(stats, ensure_ascii=False, default=str))
            vault_ledger.maybe_alert_auth(conn, _vault_alert_sender(feishu, owner_open_id))
        finally:
            conn.close()
    except Exception as exc:
        _log.error("[librarian] post-run bookkeeping failed: %s", exc)

    notice = _belief_merge_notice(stats.get("beliefs"))
    if notice and feishu and owner_open_id:
        try:
            feishu.send_text(open_id=owner_open_id, text=notice)
        except Exception as exc:
            _log.error("[librarian] 认知 notice send failed: %s", exc)
    return stats


def _belief_merge_notice(b) -> str:
    """Owner notice for a 认知 merge with merged/conflict/rejected items; "" when nothing to say."""
    if not isinstance(b, dict):
        return ""
    merged, conflicts = b.get("merged") or 0, b.get("conflicts") or 0
    rejected = b.get("rejected") or []
    if not (merged or conflicts or rejected):
        return ""
    lines = [f"🧠 认知合并：{merged} 条已并入，{conflicts} 页冲突待下次重试"]
    if rejected:
        lines.append("未合并（请在新草稿中重新勾选）：")
        lines += [str(r) for r in rejected[:10]]
    return "\n".join(lines)


@_with_usage_tag("kb_digest")
def _run_kb_digest(api_key: str, limit: int = 30) -> dict:
    """
    Run the two-stage KB pipeline: synthesis then digest.

    Stage 1 — SynthesisPipeline: processes undigested docs into
        staging.kp_doc_summaries + staging.kp_qa_pairs.
    Stage 2 — digest_spot_kb_docs: reads summaries, writes durable
        insights to staging.kp_expert_insights.

    Each stage is fully isolated — a failure in Stage 1 does not prevent
    Stage 2 from running on already-synthesised docs.

    Returns {"synthesized": int, "insights": int}.
    """
    _log = logging.getLogger(__name__)
    result: dict = {"synthesized": 0, "insights": 0}

    if not _is_llm_available(api_key):
        _log.warning("[kb_digest] skipped — no LLM configured (set ANTHROPIC_API_KEY or BEDROCK_REGION)")
        return result

    try:
        r = _synthesis_pipeline_cls(api_key, workers=1).run(limit=limit, verbose=False)
        result["synthesized"] = r.get("ok", 0)
        _log.info("[kb_digest] synthesis done: %s", r)
    except Exception as exc:
        _log.error("[kb_digest] synthesis failed: %s", exc)

    try:
        result["insights"] = _digest_spot_kb_docs(api_key=api_key, limit=limit)
    except Exception as exc:
        _log.error("[kb_digest] digest failed: %s", exc)

    _log.info("[kb_digest] synthesized=%d insights=%d",
              result["synthesized"], result["insights"])
    return result


# ── Jizhi scan pipeline shims (module-level so tests can patch them) ─────────
def _jizhi_run_internet_query(question: str, api_key: str, pg_url: str) -> str:
    from services.hermes.internet_agent import run_internet_query
    return run_internet_query(question=question, api_key=api_key, pg_url=pg_url)


def _jizhi_extract_upcoming(text: str, api_key: str) -> list[dict]:
    from services.knowledge_pool.jizhi_extractor import extract_upcoming
    return extract_upcoming(text=text, api_key=api_key)


def _jizhi_save_upcoming(records: list[dict], pg_url: str) -> int:
    from services.knowledge_pool.jizhi_extractor import save_upcoming
    return save_upcoming(records=records, pg_url=pg_url)


@_with_usage_tag("jizhi_scan")
def _run_jizhi_scan(api_key: str, feishu=None) -> dict:
    """
    Nightly internet scan for 机制竞价 bid announcements.

    Runs 3 broad web searches (via internet_agent) covering all key provinces,
    extracts structured upcoming bid records, upserts to staging.jizhi_upcoming.
    If new records found, sends a Feishu card notification.

    Returns {"new_upcoming": int, "provinces": list[str]}.
    """
    import datetime as _dt
    _log = logging.getLogger(__name__)

    if not _is_llm_available(api_key):
        _log.warning("[jizhi_scan] skipped — no LLM configured (set ANTHROPIC_API_KEY or BEDROCK_REGION)")
        return {"new_upcoming": 0, "provinces": []}

    pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
    year = _dt.datetime.now().year

    # Three broad queries — avoids per-province timeout
    _search_queries = [
        f"各省新能源机制竞价{year}年公告 价格区间 陆风 海风 光伏 申报量 供需比",
        f"广东 山东 浙江 江苏 湖南 机制竞价{year} 竞价结果 中标",
        f"四川 广西 福建 贵州 云南 内蒙古 新疆 机制竞价{year} 公告",
    ]

    total_new = 0
    new_provinces: list[str] = []

    for query in _search_queries:
        try:
            result_text = _jizhi_run_internet_query(
                question=query, api_key=api_key, pg_url=pg_url
            )
            records = _jizhi_extract_upcoming(result_text, api_key)
            if records:
                n = _jizhi_save_upcoming(records, pg_url)
                total_new += n
                for r in records:
                    prov = r.get("province", "")
                    if prov and prov not in new_provinces:
                        new_provinces.append(prov)
        except Exception as exc:
            _log.error("[jizhi_scan] query failed — %s | %s", query[:40], exc)

    if total_new > 0 and feishu:
        _owner = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
        if _owner:
            _provinces_str = "、".join(new_provinces[:8])
            try:
                feishu.send_card(open_id=_owner, card={
                    "header": {
                        "title": {"tag": "plain_text",
                                  "content": f"⚡ 机制竞价新公告 ({total_new}条)"},
                        "template": "orange",
                    },
                    "elements": [{
                        "tag": "markdown",
                        "content": (
                            f"**省份：** {_provinces_str}\n"
                            f"**新增：** {total_new} 条即将竞价记录\n\n"
                            "在 Spot Markets → **机制竞价** → 即将竞价 查看详情"
                        ),
                    }],
                })
            except Exception as exc:
                _log.error("[jizhi_scan] feishu notify failed: %s", exc)

    _log.info("[jizhi_scan] new_upcoming=%d provinces=%s", total_new, new_provinces)
    return {"new_upcoming": total_new, "provinces": new_provinces}


logger = logging.getLogger(__name__)

# ── In-process job progress registry ─────────────────────────────────────────
# Long-running background threads update this dict so /progress can report state.
# Keys: job name (str); values: dict with status/done/total/current/timestamps.
import threading as _registry_threading
_JOB_REGISTRY: dict[str, dict] = {}
_JOB_LOCK = _registry_threading.Lock()

def _job_start(name: str, label: str, total: int = 0) -> None:
    import datetime as _jdt
    with _JOB_LOCK:
        _JOB_REGISTRY[name] = {
            "label": label,
            "status": "running",
            "done": 0,
            "total": total,
            "current": "",
            "started_at": _jdt.datetime.now().strftime("%H:%M"),
            "finished_at": None,
            "note": "",
        }

def _job_update(name: str, done: int, total: int = None, current: str = "") -> None:
    with _JOB_LOCK:
        if name in _JOB_REGISTRY:
            _JOB_REGISTRY[name]["done"] = done
            if total is not None:
                _JOB_REGISTRY[name]["total"] = total
            _JOB_REGISTRY[name]["current"] = current

def _job_finish(name: str, success: bool = True, note: str = "") -> None:
    import datetime as _jdt
    with _JOB_LOCK:
        if name in _JOB_REGISTRY:
            _JOB_REGISTRY[name].update({
                "status": "done" if success else "failed",
                "finished_at": _jdt.datetime.now().strftime("%H:%M"),
                "note": note,
                "current": "",
            })

# ── Hermes category menu ───────────────────────────────────────────────────────
_MENU_TRIGGER_WORDS = {"/start", "/menu", "/help", "start", "menu", "help",
                       "菜单", "帮助菜单", "/菜单", "menu mengxi", "/menu mengxi"}

# Telegram inline keyboard menu (HTML parse mode)
# callback_data must be ≤ 64 bytes — use short keys mapped to full questions below
_MENU_TEXT_HTML = (
    "🤖 <b>Hermes</b> — AI Assistant\n\n"
    "Select a category or just type your question:\n"
    "<i>选择工作领域，或直接发送问题</i>"
)
_MENU_BUTTONS = [
    [
        {"text": "📅 Calendar & Tasks",  "callback_data": "cat:calendar"},
        {"text": "⚡ China Markets",      "callback_data": "cat:china"},
    ],
    [
        {"text": "🌐 Intl Markets",       "callback_data": "cat:intl"},
        {"text": "📊 Trading Ops",        "callback_data": "cat:trading"},
    ],
    [
        {"text": "🔢 Quant Models",       "callback_data": "cat:quant"},
        {"text": "🏗 Deal & DAF",        "callback_data": "cat:struct"},
    ],
    [
        {"text": "📋 Meeting Prep",       "callback_data": "cat:meeting"},
        {"text": "📁 Reports & KB",       "callback_data": "cat:kb"},
    ],
    [
        {"text": "⚙️ App Status",         "callback_data": "cat:status"},
    ],
]
# Maps short callback_data keys → full agent questions
_CALLBACK_MAP: dict[str, str] = {
    "cat:calendar": "你在日历、任务管理和提醒方面能做什么？",
    "cat:china":    "介绍你在中国现货电力市场和BESS省份分析方面的功能",
    "cat:intl":     "你能分析哪些国际电力市场？分别能提供哪些数据？",
    "cat:trading":  "你在BESS交易运营和内蒙古资产管理方面能做什么？",
    "cat:quant":    "你能做哪些量化分析？IRR计算、NPV和调度策略对比怎么用？",
    "cat:struct":   "你在项目投资结构化(DAF投委会分析:市场背景/政策规则/运营实证/经济性测算/风险多角色评估)、交易定价、IRR/NPV/DSCR测算和条款解读方面能做什么?",
    "cat:meeting":  "帮我准备一个会议简报，你需要我提供哪些信息？",
    "cat:kb":       "怎么上传报告到知识库？支持哪些文件格式和分类？",
    "cat:status":   "app status",
}

# Feishu interactive card menu (msg_type=interactive)
_FEISHU_MENU_CARD: dict = {
    "config": {"wide_screen_mode": True},
    "header": {
        "template": "blue",
        "title": {"content": "🤖 Hermes — AI Assistant", "tag": "plain_text"},
    },
    "elements": [
        {"tag": "div", "text": {"tag": "lark_md", "content": "**选择工作领域**，或直接发送问题："}},
        {
            "tag": "action",
            "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "📅 日历与任务"},   "type": "primary", "value": {"cat": "calendar"}},
                {"tag": "button", "text": {"tag": "plain_text", "content": "⚡ 中国电力市场"}, "type": "primary", "value": {"cat": "china"}},
            ],
        },
        {
            "tag": "action",
            "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "🌐 国际市场"},   "type": "default", "value": {"cat": "intl"}},
                {"tag": "button", "text": {"tag": "plain_text", "content": "📊 交易运营"},   "type": "default", "value": {"cat": "trading"}},
            ],
        },
        {
            "tag": "action",
            "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "🔢 量化模型"},   "type": "default", "value": {"cat": "quant"}},
                {"tag": "button", "text": {"tag": "plain_text", "content": "🏗 Deal & DAF"}, "type": "default", "value": {"cat": "struct"}},
            ],
        },
        {
            "tag": "action",
            "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "📋 会议准备"},     "type": "default", "value": {"cat": "meeting"}},
                {"tag": "button", "text": {"tag": "plain_text", "content": "📁 报告与知识库"}, "type": "default", "value": {"cat": "kb"}},
            ],
        },
        {
            "tag": "action",
            "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "⚙️ 应用状态"}, "type": "danger", "value": {"cat": "status"}},
            ],
        },
    ],
}

_BASE_CN_CARD        = "etrm/bess-platform/data/market-fundamentals"
_BASE_INTL_CARD      = "etrm/bess-platform/data/intl-markets"
_SURVEY_REPORT_BASE  = "etrm/bess-platform/data/market-fundamentals/调研报告"
_SURVEY_ASSET_BASE   = "etrm/bess-platform/assets/调研"


def _build_route_card(filename: str, current_folder: str, message_id: str, web_url: str = "") -> dict:  # web_url kept for compat but no longer shown (times out in Feishu browser)
    """Post-upload routing card — lets the user re-route a file with one tap."""

    def _btn(label: str, folder: str, btn_type: str = "default") -> dict:
        return {
            "tag": "button",
            "text": {"tag": "plain_text", "content": label},
            "type": btn_type,
            "value": {"act": "route", "mid": message_id, "to": folder},
        }

    short = current_folder.replace("etrm/bess-platform/data/", "…/")
    # Show local Windows sync path — more useful than the webUrl which
    # requires Microsoft auth and times out in Feishu's in-app browser.
    local_path = "OneDrive\\etrm\\bess-platform\\data\\" + current_folder.replace("etrm/bess-platform/data/", "").replace("/", "\\")
    body = f"已归档至 `{short}`\n📂 本地路径：`{local_path}`\n路径有误？点击下方按钮重新存档："
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "green",
            "title": {"content": f"📁 {filename}", "tag": "plain_text"},
        },
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": body}},
            {"tag": "hr"},
            # Row 1 — confirm + cross-province specials
            {"tag": "action", "actions": [
                {"tag": "button", "text": {"tag": "plain_text", "content": "✓ 路径正确"},
                 "type": "primary", "value": {"act": "confirm", "mid": message_id}},
                _btn("🌐 全国政策",  f"{_BASE_CN_CARD}/【0全国】/1-政策"),
                _btn("📊 各省装机",  f"{_BASE_CN_CARD}/【各省份装机数据】"),
                _btn("📋 政策月报",  f"{_BASE_CN_CARD}/【政策研究月报】"),
            ]},
            # Row 2 — top provincial markets
            {"tag": "action", "actions": [
                _btn("山东", f"{_BASE_CN_CARD}/【15.山东】/1-信息披露"),
                _btn("广东", f"{_BASE_CN_CARD}/【19.广东】/1-信息披露"),
                _btn("蒙西", f"{_BASE_CN_CARD}/【5.1蒙西】/1-信息披露"),
                _btn("山西", f"{_BASE_CN_CARD}/【4.山西】/1-信息披露"),
                _btn("江苏", f"{_BASE_CN_CARD}/【10.江苏】/1-信息披露"),
            ]},
            # Row 3 — international markets
            {"tag": "action", "actions": [
                _btn("🇬🇧 GB",    f"{_BASE_INTL_CARD}/gb/reports"),
                _btn("🇦🇺 AU",    f"{_BASE_INTL_CARD}/au/reports"),
                _btn("ERCOT",   f"{_BASE_INTL_CARD}/ercot/reports"),
                _btn("CAISO",   f"{_BASE_INTL_CARD}/caiso/reports"),
                _btn("PJM",     f"{_BASE_INTL_CARD}/pjm/reports"),
            ]},
            {"tag": "hr"},
            # Custom path input — user types any OneDrive path
            {"tag": "div", "text": {"tag": "lark_md", "content": "或输入自定义路径（etrm/... 或 OneDrive/etrm/...）："}},
            {"tag": "action", "actions": [
                {"tag": "input", "name": "custom_path",
                 "placeholder": {"tag": "plain_text", "content": "etrm/bess-platform/data/..."},
                 "width": "fill"},
                {"tag": "button", "text": {"tag": "plain_text", "content": "→ 存入"},
                 "type": "default",
                 "value": {"act": "route_custom", "mid": message_id}},
            ]},
        ],
    }


def _build_route_confirmed_card(filename: str, folder: str, pending: bool = False) -> dict:
    """Collapsed card shown after the user picks a folder — removes all buttons."""
    short = folder.replace("etrm/bess-platform/data/", "…/")
    local = "OneDrive\\" + folder.strip("/").replace("/", "\\")
    if pending:
        icon, msg = "⏳", f"正在归档到 `{short}`…\n📂 本地路径：`{local}`"
    else:
        icon, msg = "✅", f"路径已确认：`{short}`\n📂 本地路径：`{local}`"
    return {
        "config": {"wide_screen_mode": True},
        "header": {"template": "green", "title": {"content": f"📁 {filename}", "tag": "plain_text"}},
        "elements": [{"tag": "div", "text": {"tag": "lark_md", "content": f"{icon} {msg}"}}],
    }


def _build_internet_approval_card(question: str, answer_preview: str) -> dict:
    """Feishu card asking user to approve saving an internet answer to the KB."""
    q_short = question[:120] + "…" if len(question) > 120 else question
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "orange",
            "title": {"content": "🌐 Save to Knowledge Base?", "tag": "plain_text"},
        },
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": f"**Q:** {q_short}"}},
            {"tag": "div", "text": {"tag": "lark_md", "content": f"**A (preview):** {answer_preview}"}},
            {"tag": "hr"},
            {"tag": "action", "actions": [
                {
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "✓ Approve & Save"},
                    "type": "primary",
                    "value": {"act": "internet_approve"},
                },
                {
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "✗ Skip"},
                    "type": "default",
                    "value": {"act": "internet_reject"},
                },
            ]},
        ],
    }


def _build_save_picker_card() -> dict:
    """Standalone /save picker — tap a button to set the folder for the next upload."""

    def _btn(label: str, folder: str) -> dict:
        return {
            "tag": "button",
            "text": {"tag": "plain_text", "content": label},
            "type": "default",
            "value": {"act": "set_folder", "to": folder},
        }

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "blue",
            "title": {"content": "📁 选择下一个文件的存档位置", "tag": "plain_text"},
        },
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": "点击目标文件夹，然后发送文件："}},
            {"tag": "hr"},
            {"tag": "action", "actions": [
                _btn("🌐 全国政策",  f"{_BASE_CN_CARD}/【0全国】/1-政策"),
                _btn("🌐 全国信披",  f"{_BASE_CN_CARD}/【0全国】/1-信息披露"),
                _btn("📊 各省装机",  f"{_BASE_CN_CARD}/【各省份装机数据】"),
                _btn("📋 政策月报",  f"{_BASE_CN_CARD}/【政策研究月报】"),
            ]},
            {"tag": "action", "actions": [
                _btn("山东", f"{_BASE_CN_CARD}/【15.山东】/1-信息披露"),
                _btn("广东", f"{_BASE_CN_CARD}/【19.广东】/1-信息披露"),
                _btn("蒙西", f"{_BASE_CN_CARD}/【5.1蒙西】/1-信息披露"),
                _btn("山西", f"{_BASE_CN_CARD}/【4.山西】/1-信息披露"),
                _btn("江苏", f"{_BASE_CN_CARD}/【10.江苏】/1-信息披露"),
            ]},
            {"tag": "action", "actions": [
                _btn("湖南", f"{_BASE_CN_CARD}/【18.湖南】/1-信息披露"),
                _btn("浙江", f"{_BASE_CN_CARD}/【11.浙江】/1-信息披露"),
                _btn("安徽", f"{_BASE_CN_CARD}/【12.安徽】/1-信息披露"),
                _btn("湖北", f"{_BASE_CN_CARD}/【17.湖北】/1-信息披露"),
                _btn("河南", f"{_BASE_CN_CARD}/【16.河南】/1-信息披露"),
            ]},
            {"tag": "action", "actions": [
                _btn("🇬🇧 GB data",    f"{_BASE_INTL_CARD}/gb/data"),
                _btn("🇬🇧 GB reports", f"{_BASE_INTL_CARD}/gb/reports"),
                _btn("🇦🇺 AU",         f"{_BASE_INTL_CARD}/au/reports"),
                _btn("ERCOT",        f"{_BASE_INTL_CARD}/ercot/reports"),
                _btn("CAISO",        f"{_BASE_INTL_CARD}/caiso/reports"),
            ]},
            {"tag": "action", "actions": [
                _btn("📤 Hermes Uploads", "Hermes Uploads"),
            ]},
        ],
    }


def _build_llm_selector_card(current: str, available: list[str]) -> dict:
    """Feishu card for tapping to select the active LLM model."""
    _labels = {
        "gpt":      ("🟢", "GPT-4o", "Azure OpenAI — 速度快，日常首选"),
        "deepseek": ("🔵", "DeepSeek", "中文优化，性价比高"),
        "claude":   ("🟣", "Claude Sonnet", "Anthropic — 分析推理强"),
        "auto":     ("🔄", "Auto", "自动降级：GPT → DeepSeek → Claude"),
    }
    current_label = _labels.get(current, ("⬜", current, ""))[1]

    def _btn(alias: str) -> dict:
        icon, name, desc = _labels.get(alias, ("⬜", alias, ""))
        is_current = alias == current
        return {
            "tag": "button",
            "text": {"tag": "plain_text", "content": f"{icon} {name}" + (" ✓" if is_current else "")},
            "type": "primary" if is_current else "default",
            "value": {"act": "set_llm", "model": alias},
        }

    model_buttons = [_btn(m) for m in available if m != "auto"] + [_btn("auto")]
    rows = [model_buttons[i:i+3] for i in range(0, len(model_buttons), 3)]

    desc_lines = "\n".join(
        f"**{_labels[m][0]} {_labels[m][1]}** — {_labels[m][2]}"
        for m in [*[m for m in available if m != "auto"], "auto"]
        if m in _labels
    )

    elements = [
        {"tag": "div", "text": {"tag": "lark_md", "content": f"当前模型：**{current_label}**\n\n{desc_lines}"}},
        {"tag": "hr"},
    ]
    for row in rows:
        elements.append({"tag": "action", "actions": row})
    elements.append({"tag": "note", "elements": [
        {"tag": "plain_text", "content": "所选模型对所有分析任务（包括贝叶斯分析）生效。设置持久保存。"}
    ]})

    return {
        "config": {"wide_screen_mode": True},
        "header": {"template": "indigo", "title": {"content": "🤖 LLM 模型选择", "tag": "plain_text"}},
        "elements": elements,
    }


def _build_survey_card(mode: str) -> dict:
    """Region picker for 调研报告 (mode='report') or 资产调研 (mode='asset')."""
    def _btn(label: str, region: str) -> dict:
        return {
            "tag": "button",
            "text": {"tag": "plain_text", "content": label},
            "type": "default",
            "value": {"act": "survey_region", "mode": mode, "region": region},
        }

    if mode == "report":
        header_color = "orange"
        title = "📋 调研报告 — 选择地区"
        hint = "选择地区后，发送文字或文件，内容将保存到调研报告目录并录入知识库。发送「取消」退出。"
    else:
        header_color = "purple"
        title = "🔍 资产调研 — 选择地区"
        hint = "选择地区后，输入资产名称，再发送文字或文件，内容将保存到资产调研目录并录入知识库。发送「取消」退出。"

    return {
        "config": {"wide_screen_mode": True},
        "header": {"template": header_color, "title": {"content": title, "tag": "plain_text"}},
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": hint}},
            {"tag": "hr"},
            {"tag": "action", "actions": [
                _btn("🇨🇳 全国", "全国"),
                _btn("山东", "山东"), _btn("广东", "广东"), _btn("蒙西", "蒙西"),
            ]},
            {"tag": "action", "actions": [
                _btn("蒙东", "蒙东"), _btn("山西", "山西"), _btn("江苏", "江苏"),
                _btn("浙江", "浙江"), _btn("湖南", "湖南"),
            ]},
            {"tag": "action", "actions": [
                _btn("安徽", "安徽"), _btn("湖北", "湖北"), _btn("河南", "河南"),
                _btn("四川", "四川"), _btn("福建", "福建"),
            ]},
            {"tag": "action", "actions": [
                _btn("🇬🇧 GB", "GB"), _btn("🇦🇺 AU", "AU"), _btn("ERCOT", "ERCOT"),
                _btn("CAISO", "CAISO"), _btn("PJM", "PJM"),
            ]},
        ],
    }


# Feishu / plain-text menu (fallback if send_card fails)
_MENU_TEXT_PLAIN = """\
🤖 Hermes — AI Assistant

📅 Calendar & Tasks / 日历与任务
  任务管理、设置提醒、邮件摘要

⚡ China Markets / 中国电力市场
  现货价差 (spot) · 各省BESS收益 (bess-map)

🌐 International Markets
  GB · AU · ERCOT · CAISO · PJM · PH · PO

📊 Trading Ops / 交易运营
  内蒙古BESS资产 · 蒙西交易P&L

🔢 Quant Models / 量化模型
  BESS IRR/NPV计算 · 调度策略对比

🏗 Deal & DAF / 项目投资结构化
  DAF投委会分析(市场/政策/运营实证/经济性/风险多角色评估)
  交易定价 · IRR/NPV/DSCR测算 · 条款解读

📋 Meeting Prep / 会议准备
  示例: "帮我准备一个关于[主题]的会议简报"

📁 Reports & KB / 报告与知识库
  发文件 → 存OneDrive / 添加知识库 / 自动归类

⚙️ App Control / 应用控制
  "app status" · "开启 bess-map"

发送 /menu 可随时查看此菜单"""


def _make_clients():
    tasks = TasksClient(db_url=os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", ""))

    wecom: Optional[WeComClient] = None
    _corp_id = os.environ.get("WECOM_CORP_ID", "")
    _agent_id = os.environ.get("WECOM_AGENT_ID", "")
    if _corp_id and _agent_id.isdigit():
        wecom = WeComClient(
            corp_id=_corp_id,
            agent_id=int(_agent_id),
            secret=os.environ.get("WECOM_SECRET", ""),
        )

    feishu: Optional[FeishuClient] = None
    _feishu_app_id = os.environ.get("FEISHU_APP_ID", "")
    _feishu_app_secret = os.environ.get("FEISHU_APP_SECRET", "")
    if _feishu_app_id and _feishu_app_secret:
        feishu = FeishuClient(app_id=_feishu_app_id, app_secret=_feishu_app_secret)

    onedrive: Optional[OneDriveClient] = None
    _od_client_id = os.environ.get("ONEDRIVE_CLIENT_ID", "")
    _od_refresh_token = (
        tasks.get_setting("onedrive_refresh_token")
        or os.environ.get("ONEDRIVE_REFRESH_TOKEN", "")
    )
    if _od_client_id and _od_refresh_token:
        def _on_token_rotated(new_token: str) -> None:
            tasks.set_setting("onedrive_refresh_token", new_token)

        onedrive = OneDriveClient(
            client_id=_od_client_id,
            client_secret=os.environ.get("ONEDRIVE_CLIENT_SECRET", ""),
            refresh_token=_od_refresh_token,
            on_token_rotated=_on_token_rotated,
        )
        from services.hermes.onedrive_client import set_shared_onedrive_client
        set_shared_onedrive_client(onedrive)

    outlook: Optional[OutlookClient] = None
    _outlook_rt = (
        tasks.get_setting("outlook_refresh_token")
        or os.environ.get("OUTLOOK_REFRESH_TOKEN", "")
    )
    if _od_client_id and _outlook_rt:
        def _on_outlook_token_rotated(new_token: str) -> None:
            tasks.set_setting("outlook_refresh_token", new_token)

        outlook = OutlookClient(
            client_id=_od_client_id,
            client_secret=os.environ.get("ONEDRIVE_CLIENT_SECRET", ""),
            refresh_token=_outlook_rt,
            on_token_rotated=_on_outlook_token_rotated,
        )

    telegram: Optional[TelegramClient] = None
    _tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    if _tg_token:
        telegram = TelegramClient(token=_tg_token)

    agent = HermesAgent(
        tasks=tasks,
        anthropic_api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
        onedrive=onedrive,
    )
    # Interactive vault-note failures alert the owner (once per OneDrive auth outage)
    agent.vault_alert = _vault_alert_sender(feishu, os.environ.get("FEISHU_OWNER_OPEN_ID", ""))
    thinking_agent = ThinkingAgent(
        anthropic_api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
        pg_url=os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", ""),
        feishu=feishu,
        feishu_owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        onedrive=agent.onedrive,
    )
    return tasks, wecom, feishu, telegram, agent, outlook, thinking_agent


def create_app() -> FastAPI:
    tasks, wecom, feishu, telegram, agent, outlook, thinking_agent = _make_clients()

    scheduler = BackgroundScheduler()
    # Due reminders: once daily at 8:05 AM Beijing (00:05 UTC) — not every 15 min
    scheduler.add_job(
        send_due_reminders,
        "cron",
        hour=0,
        minute=5,
        kwargs={
            "tasks": tasks,
            "wecom": wecom,
            "wecom_user_id": os.environ.get("WECOM_USER_ID", "@all"),
            "feishu": feishu,
            "feishu_owner_open_id": os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        },
    )
    # Morning briefing: 8:03 AM Beijing time (UTC+8 = 00:03 UTC)
    # Offset by 3 minutes to avoid exact-midnight ECS container startup race.
    scheduler.add_job(
        send_morning_briefing,
        "cron",
        hour=0,
        minute=3,
        kwargs={
            "tasks": tasks,
            "feishu": feishu,
            "feishu_owner_open_id": os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        },
    )
    # Thinking: health check daily 00:10 UTC (08:10 Beijing) — after morning briefing
    scheduler.add_job(
        thinking_agent.run,
        "cron",
        hour=0, minute=10,
        kwargs={"mode": "health"},
    )

    # Thinking: design review every Monday 00:30 UTC (08:30 Beijing)
    scheduler.add_job(
        thinking_agent.run,
        "cron",
        day_of_week="mon", hour=0, minute=30,
        kwargs={"mode": "design"},
    )
    # Mengxi BESS ranking report: 7:00 AM Beijing (23:00 UTC previous day)
    _mengxi_pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
    if _mengxi_pg_url:
        scheduler.add_job(
            _send_mengxi_ranking,
            "cron",
            hour=23, minute=0,
            kwargs={
                "feishu":              feishu,
                "owner_open_id":       os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
                "pg_url":              _mengxi_pg_url,
                "onedrive_client":     agent.onedrive,
                "wecom_webhook_url":   os.environ.get("WECOM_RANKING_WEBHOOK_URL") or None,
            },
        )
        # Nodal PF monthly ranking: 5th of each month at 01:00 UTC (09:00 Beijing)
        scheduler.add_job(
            _compute_nodal_pf_monthly,
            "cron",
            day=5, hour=1, minute=0,
            kwargs={"pg_url": _mengxi_pg_url},
        )
        # Nodal PF annual ranking: 1 Jan at 02:00 UTC — computes prior year for all
        # plants currently in station_master (internal-only ranking, 4h only).
        # Can also be triggered via POST /hermes/ranking/backfill-annual
        scheduler.add_job(
            lambda: _compute_nodal_pf_annual_with_plants(_mengxi_pg_url),
            "cron",
            month=1, day=1, hour=2, minute=0,
        )
        # Nodal PF daily pre-compute: 22:30 UTC (06:30 Beijing) — 30 min before the
        # ranking report.  Stores per-plant 2h/4h scores in reports.nodal_pf_daily so
        # the report reads pre-computed values instead of running slow live MILP.
        scheduler.add_job(
            lambda: _compute_nodal_pf_daily_with_plants(_mengxi_pg_url),
            "cron",
            hour=22, minute=30,
        )
        # Provincial nodal price scraper: 23:30 UTC (07:30 Beijing next day)
        # Fetches yesterday's data for all FENGXING_PROVINCES, saves to OneDrive CSVs.
        _fx_api_key = os.environ.get("FENGXING_API_KEY", "")
        if _fx_api_key and agent.onedrive:
            scheduler.add_job(
                _scrape_nodal_daily,
                "cron",
                hour=23, minute=30,
                kwargs={
                    "onedrive": agent.onedrive,
                    "api_key":  _fx_api_key,
                    "pg_url":   _mengxi_pg_url or None,
                },
            )
            logger.info("Nodal scraper scheduled: 23:30 UTC daily")
        else:
            logger.warning("Nodal scraper NOT scheduled: missing FENGXING_API_KEY or OneDrive")

        # New-BESS screener: 06:30 UTC (14:30 Beijing) — after market data typically arrives
        scheduler.add_job(
            _screen_new_bess,
            "cron",
            hour=6, minute=30,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "onedrive_client": agent.onedrive,
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # News screener: 06:00 UTC (14:00 Beijing) — scrape + score + ingest + send digest
        scheduler.add_job(
            _screen_news_sources,
            "cron",
            hour=6, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # Monthly 代购价格 scrape: days 29→month-end at 09:00 UTC (17:00 Beijing).
        # Next month's price articles publish on the 29th; retries daily until
        # province_sysopfee_monthly carries the next month (early-exit check).
        from services.hermes.news_screener import screen_price_sources_monthly
        scheduler.add_job(
            screen_price_sources_monthly,
            "cron",
            day="29-31", hour=9, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # Exchange monthly report watcher: 06:20 UTC (14:20 Beijing) — scan the
        # OneDrive exchange-monthly-reports folder and ingest any new reports.
        if agent.onedrive:
            from shared.usage_meter import usage_tag as _usage_tag

            def _exchange_watch_job() -> None:
                with _usage_tag("exchange_watch"):
                    from services.exchange_reports.watcher import scan_exchange_reports_onedrive
                    summary = scan_exchange_reports_onedrive(
                        onedrive=agent.onedrive,
                        pg_url=_mengxi_pg_url,
                        api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                        feishu=feishu,
                        owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
                    )
                    logger.info("exchange watch: %s", {
                        k: v for k, v in summary.items() if k != "results"
                    })

            scheduler.add_job(_exchange_watch_job, "cron", hour=6, minute=20)
            logger.info("Exchange report watcher scheduled: 06:20 UTC daily")
        else:
            logger.warning("Exchange report watcher NOT scheduled: OneDrive not configured")

        # KB digest: 18:07 UTC (02:07 Beijing next day) — synthesize + digest all new docs
        # Runs after news screener (06:00 UTC) and well before morning briefing (00:03 UTC)
        scheduler.add_job(
            lambda: _run_kb_digest(os.environ.get("ANTHROPIC_API_KEY", "")),
            "cron",
            hour=18, minute=7,
            id="kb_digest_nightly",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # Librarian: 18:40 UTC (02:40 Beijing) — after kb_digest; vault source notes
        # + daily 入库 digest; alerts the owner once on a OneDrive auth failure.
        scheduler.add_job(
            _run_librarian_job,
            "cron",
            hour=18, minute=40,
            kwargs={
                "pg_url":        _mengxi_pg_url,
                "api_key":       os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":        feishu,
                "owner_open_id": os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
            id="librarian_nightly",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # Investment assumptions note → hermes_settings mirror: 18:50 UTC, after the librarian.
        scheduler.add_job(
            _with_usage_tag("investment_assumptions")(_mirror_investment_assumptions),
            "cron",
            hour=18, minute=50,
            kwargs={"pg_url": _mengxi_pg_url},
            id="investment_assumptions_mirror",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # Node zone thresholds + province override notes → hermes_settings: 18:55 UTC.
        scheduler.add_job(
            _with_usage_tag("zone_rules")(mirror_zone_notes),
            "cron",
            hour=18, minute=55,
            kwargs={"pg_url": _mengxi_pg_url},
            id="zone_rules_mirror",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # 蒙西储能 P&L notes (看板 + 日报) → vault trading/蒙西储能: 01:00 UTC (09:00 Beijing).
        scheduler.add_job(
            _with_usage_tag("mengxi_pnl")(write_mengxi_pnl_notes),
            "cron",
            hour=1, minute=0,
            kwargs={"pg_url": _mengxi_pg_url},
            id="mengxi_pnl_notes",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # 机制竞价 scan: 10:07 UTC (18:07 Beijing) — search for new provincial notices
        scheduler.add_job(
            lambda: _run_jizhi_scan(
                os.environ.get("ANTHROPIC_API_KEY", ""),
                feishu=feishu,
            ),
            "cron",
            hour=10, minute=7,
            id="jizhi_scan_nightly",
            max_instances=1,
            misfire_grace_time=3600,
        )

        # Daily market PDF report: 07:00 UTC (15:00 Beijing) — 60 min after screener
        scheduler.add_job(
            _send_daily_report,
            "cron",
            hour=7, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # Monthly market PDF report: 1st of each month, 09:00 UTC (17:00 Beijing)
        scheduler.add_job(
            _send_monthly_report,
            "cron",
            day=1, hour=9, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # Installed capacity screener: 1st of each month, 10:00 UTC (18:00 Beijing)
        scheduler.add_job(
            _screen_capacity,
            "cron",
            day=1, hour=10, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # System operation fee screener: 1st of each month, 11:00 UTC (19:00 Beijing)
        scheduler.add_job(
            _screen_sysopfee,
            "cron",
            day=1, hour=11, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # 代理购电 screener: 5th of each month, 10:00 UTC (18:00 Beijing)
        scheduler.add_job(
            _screen_daili,
            "cron",
            day=5, hour=10, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # 容量补偿+调频 screener: 5th of each month, 11:30 UTC (19:30 Beijing) — after daili
        scheduler.add_job(
            _screen_capcomp,
            "cron",
            day=5, hour=11, minute=30,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # 燃料+装机 screener: 5th of each month, 12:30 UTC (20:30 Beijing) — after capcomp
        scheduler.add_job(
            _screen_fuel_fleet,
            "cron",
            day=5, hour=12, minute=30,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # 调频收入 screener: 5th of each month, 13:00 UTC (21:00 Beijing) — after fuel fleet
        from services.hermes.ancillary_screener import screen_ancillary_revenue as _screen_ancillary
        scheduler.add_job(
            _screen_ancillary,
            "cron",
            day=5, hour=13, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # CITIC weekly digest: daily 02:00 UTC (10:00 Beijing) — after the
        # local 09:05 Mac ingest (Anthropic calls are geo-blocked from the Mac)
        from services.citic_futures.digest_job import run_citic_digest as _run_citic_digest
        scheduler.add_job(
            _run_citic_digest,
            "cron",
            hour=2, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
            },
        )

        # CEC coal index scrape: daily 01:00 UTC (09:00 Beijing)
        from services.coal_index.cec_scraper import run_daily as _run_coal_daily
        scheduler.add_job(
            _run_coal_daily,
            "cron",
            hour=1, minute=0,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )

        # Data patrol: daily 00:35 UTC (08:35 Beijing) — after health check
        scheduler.add_job(
            _run_patrol,
            "cron",
            hour=0, minute=35,
            kwargs={
                "pg_url":          _mengxi_pg_url,
                "feishu":          feishu,
                "owner_open_id":   os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
                "api_key":         os.environ.get("ANTHROPIC_API_KEY", ""),
            },
        )

    # Financial Advisor attachment ingest: 10:15 Beijing (02:15 UTC). Saves
    # property/tax/bank mail attachments to OneDrive Home/Financial Advisor/
    # per OneDrive-hosted _ingest_rules.json. Never modifies mail.
    _fa_pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
    if outlook and _fa_pg:
        from services.hermes.fa_ingest import scheduled_job as _fa_ingest_job
        from services.hermes.onedrive_client import get_shared_onedrive_client as _fa_od
        _fa_onedrive = _fa_od(_fa_pg)
        if _fa_onedrive:
            scheduler.add_job(
                _fa_ingest_job, "cron", hour=2, minute=15,
                kwargs={"outlook": outlook, "onedrive": _fa_onedrive, "pg_url": _fa_pg,
                        "feishu": feishu,
                        "open_id": os.environ.get("FEISHU_OWNER_OPEN_ID", "")},
            )

    # Nightly auto-stop of on-demand web apps: 02:00 Beijing (18:00 UTC). Phase 1
    # cost plan (2026-11-25): these stay at zero and are started via SERVICE_CONTROL
    # or scripts/svc.sh; this switches off whatever was left running.
    def _auto_stop_on_demand_job():
        try:
            import boto3
            from shared.service_control import auto_stop_on_demand
            stopped = auto_stop_on_demand(
                boto3.client("ecs", region_name="ap-southeast-1"),
                os.environ.get("ECS_CLUSTER", "bess-platform-cluster"))
            logger.info("auto-stop on-demand: %s", stopped or "nothing running")
            _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            if stopped and feishu and _oid:
                feishu.send_text(_oid, "🌙 已自动关闭按需应用：" + "、".join(stopped)
                                 + "\n需要时对我说“启动 <应用名>”即可。")
        except Exception as exc:
            logger.error("auto-stop on-demand failed: %s", exc)

    scheduler.add_job(_auto_stop_on_demand_job, "cron", hour=18, minute=0)

    # Weekly "what I learned" digest: Sunday 20:00 Beijing (12:00 UTC). Owner replies
    # 「记住 …」/「忘记 …」 (handled in agent.process) to curate long-term memory.
    def _weekly_learning_digest_job():
        try:
            from services.hermes.learning_digest import weekly_digest_text
            _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            text = weekly_digest_text(os.environ.get("PGURL", ""))
            if feishu and _oid:
                feishu.send_text(_oid, text)
            logger.info("weekly learning digest sent (%d chars)", len(text))
        except Exception as exc:
            logger.error("weekly learning digest failed: %s", exc)

    scheduler.add_job(_weekly_learning_digest_job, "cron", day_of_week="sun", hour=12, minute=0)

    # Weekly province dossier drafts (all spot markets, only where the KB has new docs): Sunday 19:00 Beijing (11:00 UTC).
    # Drafts are accepted by default after 3 days (daily job below); key changes per province go to the weekly
    # memo provinces/_采纳备忘/ when the draft is written.
    def _weekly_dossier_job():
        try:
            from services.hermes.province_dossier import DOSSIER_PROVINCES, MEMO_AREA, memo_path, refresh
            lines = []
            for prov in DOSSIER_PROVINCES:
                try:
                    lines.append(refresh(prov, os.environ.get("PGURL", ""), os.environ.get("ANTHROPIC_API_KEY", ""),
                                         only_if_new=True))
                except Exception as exc:
                    lines.append(f"{prov}：⚠️ 生成失败 {exc}")
            _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            skipped = [l.split("：", 1)[0] for l in lines if l.endswith("跳过")]
            shown = [l for l in lines if not l.endswith("跳过")]
            if skipped:
                shown.append(f"无新资料、未重建（{len(skipped)}）：" + "、".join(skipped))
            if any("：草稿 " in l and "自动采纳" in l for l in lines):
                shown.append(f"各省关键变化：knowledge/{memo_path()}（同目录 {MEMO_AREA}/ 含此前周次）"
                             "；拦截：草稿属性写 review_status: hold，或修改/删除草稿；提前生效：回复「采纳 <省>」")
            if feishu and _oid:
                feishu.send_text(_oid, "📁 省份市场档案周更（草稿满 3 天自动采纳）\n" + "\n".join(shown))
            logger.info("weekly dossier drafts: %s", lines)
        except Exception as exc:
            logger.error("weekly dossier job failed: %s", exc)

    scheduler.add_job(_weekly_dossier_job, "cron", day_of_week="sun", hour=11, minute=0)

    # Province dossier drafts are accepted by default 3 days after their first pending change: daily 20:00 Beijing.
    def _dossier_auto_adopt_job():
        try:
            from services.hermes.province_dossier import adopt_due_drafts
            lines = adopt_due_drafts()
            _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            if lines and feishu and _oid:
                feishu.send_text(_oid, "📁 省份档案草稿到期（满 3 天默认采纳）\n" + "\n".join(lines))
            logger.info("dossier auto-adopt: %s", lines)
        except Exception as exc:
            logger.error("dossier auto-adopt job failed: %s", exc)

    scheduler.add_job(_dossier_auto_adopt_job, "cron", hour=12, minute=0)

    # Weekly 认知 draft: Sunday 20:30 Beijing (12:30 UTC), after the learning digest.
    @_with_usage_tag("beliefs")
    def _weekly_beliefs_job():
        try:
            from datetime import timezone
            from services.knowledge_pool import beliefs
            res = beliefs.build_weekly_draft(os.environ.get("PGURL", ""),
                                             os.environ.get("ANTHROPIC_API_KEY", ""))
            week = beliefs.iso_week(datetime.now(timezone.utc))
            if res.get("error"):
                msg = f"🧠 本周认知草稿失败：{res['error']}"
            elif res.get("skipped"):
                msg = f"🧠 本周认知草稿：{res['skipped']}"
            else:
                work = f"（含工作笔记「给 agent」{res['work_items']} 条）" if res.get("work_items") else ""
                msg = (f"🧠 本周认知草稿：{res['items']} 条{work} → knowledge/认知/_drafts/{week}.md"
                       "（在 Obsidian 勾选并把 review_status 改为 reviewed，次日凌晨合并）")
            _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            if feishu and _oid:
                feishu.send_text(_oid, msg)
            logger.info("weekly beliefs draft: %s", res)
        except Exception as exc:
            logger.error("weekly beliefs job failed: %s", exc)

    scheduler.add_job(_weekly_beliefs_job, "cron", day_of_week="sun", hour=12, minute=30,
                      id="beliefs_weekly", max_instances=1, misfire_grace_time=3600)

    # Weekly market & opportunity brief: Monday 08:20 Beijing (00:20 UTC).
    @_with_usage_tag("weekly_brief")
    def _weekly_brief_job():
        try:
            from services.hermes import weekly_brief
            res = weekly_brief.send_weekly_brief(
                os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", ""),
                feishu, os.environ.get("FEISHU_OWNER_OPEN_ID", ""))
            logger.info("weekly brief: %s", res)
        except Exception as exc:
            logger.error("weekly brief job failed: %s", exc)

    scheduler.add_job(_weekly_brief_job, "cron", day_of_week="mon", hour=0, minute=20,
                      id="weekly_brief", max_instances=1, misfire_grace_time=3600)

    # Email digest: 9:00 AM Beijing (01:00 UTC) — only if Outlook is configured
    if outlook:
        scheduler.add_job(
            send_email_digest,
            "cron",
            hour=1,
            minute=3,
            kwargs={
                "outlook": outlook,
                "api_key": os.environ.get("ANTHROPIC_API_KEY", ""),
                "feishu": feishu,
                "feishu_owner_open_id": os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            },
        )
    scheduler.start()

    app = FastAPI()

    @app.get("/hermes/health")
    def health():
        return {"status": "ok"}

    @app.post("/hermes/admin/trigger-report")
    async def trigger_report(request: Request, background: BackgroundTasks):
        """Manually trigger a scheduled report. Requires X-Admin-Token header."""
        admin_token = os.environ.get("HERMES_ADMIN_TOKEN", "")
        if not admin_token or request.headers.get("X-Admin-Token") != admin_token:
            return Response(content="Unauthorized", status_code=401)
        body = {}
        try:
            body = await request.json()
        except Exception:
            pass
        report = body.get("report", "mengxi_ranking")
        if report == "mengxi_ranking":
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            owner_open_id = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
            background.add_task(_send_mengxi_ranking, feishu=feishu,
                                 owner_open_id=owner_open_id, pg_url=pg_url,
                                 onedrive_client=agent.onedrive,
                                 wecom_webhook_url=os.environ.get("WECOM_RANKING_WEBHOOK_URL") or None)
            return {"status": "triggered", "report": report}
        return {"status": "unknown_report", "report": report}

    def _compute_nodal_pf_annual_with_plants(pg_url: str, year: int = None) -> None:
        """Load plant list from station_master and run annual nodal PF compute."""
        import datetime as _dt
        from services.hermes.mengxi_ranking_report import _read_station_master
        if year is None:
            year = _dt.date.today().year - 1
        try:
            plants = _read_station_master(pg_url)
            plant_names = [p["plant_name"] for p in plants]
            _compute_nodal_pf_annual(pg_url, year, plant_names)
        except Exception as exc:
            logger.error("Annual nodal PF compute failed for %d: %s", year, exc)

    def _compute_nodal_pf_daily_with_plants(pg_url: str) -> None:
        """Load plant list from station_master and pre-compute yesterday's daily PF scores."""
        import datetime as _dt
        from services.hermes.mengxi_ranking_report import _read_station_master
        yesterday = _dt.date.today() - _dt.timedelta(days=1)
        try:
            plants = _read_station_master(pg_url)
            plant_names = [p["plant_name"] for p in plants]
            n = _compute_nodal_pf_daily(pg_url, yesterday, plant_names)
            logger.info("Daily nodal PF pre-compute: %d plants stored for %s", n, yesterday)
        except Exception as exc:
            logger.error("Daily nodal PF pre-compute failed for %s: %s", yesterday, exc)

    def _upsert_gap_fill(body: dict, pg_url: str) -> None:
        """Upsert one manually-entered gap fill row into the appropriate table."""
        import psycopg2
        fill_table = body.get("fill_table", "")
        province   = body.get("fill_province", "")
        fill_month = body.get("fill_month", "")      # YYYY-MM
        if not fill_table or not fill_month:
            raise ValueError("fill_table and fill_month are required")

        year, month = map(int, fill_month.split("-"))

        conn = psycopg2.connect(pg_url)
        with conn:
            with conn.cursor() as cur:
                if fill_table == "province_cap_comp":
                    from services.hermes.capcomp_etl import upsert_cap_rows
                    upsert_cap_rows([{
                        "province": province,
                        "cap_comp_yuan_kw": float(body.get("cap_comp_yuan_kw", 0)),
                        "peak_duration_hours": float(body["peak_duration_hours"]) if body.get("peak_duration_hours") else None,
                        "effective_year": year,
                        "source": "manual_patrol_fill",
                    }], pg_url=pg_url, source="manual_patrol_fill")
                elif fill_table == "province_fr_market":
                    from services.hermes.capcomp_etl import upsert_fr_rows
                    upsert_fr_rows([{
                        "province": province,
                        "fr_price_yuan_kw_h": float(body.get("fr_price_yuan_kw_h", 0)),
                        "fr_pool_yi_yuan": float(body["fr_pool_yi_yuan"]) if body.get("fr_pool_yi_yuan") else None,
                        "effective_year": year,
                        "source": "manual_patrol_fill",
                    }], pg_url=pg_url, source="manual_patrol_fill")
                elif fill_table == "province_installed_monthly":
                    cur.execute("""
                        INSERT INTO province_installed_monthly (province, year_month, installed_mw, source_file)
                        VALUES (%s, %s, %s, 'manual_patrol_fill')
                        ON CONFLICT (province, year_month) DO UPDATE
                          SET installed_mw = EXCLUDED.installed_mw,
                              source_file  = EXCLUDED.source_file
                    """, (province, year * 100 + month, float(body.get("installed_mw", 0))))
                elif fill_table == "province_sysopfee_monthly":
                    cur.execute("""
                        INSERT INTO province_sysopfee_monthly (province, year_month, fee_yuan_kwh, source_file)
                        VALUES (%s, %s, %s, 'manual_patrol_fill')
                        ON CONFLICT (province, year_month) DO UPDATE
                          SET fee_yuan_kwh = EXCLUDED.fee_yuan_kwh,
                              source_file  = EXCLUDED.source_file
                    """, (province, year * 100 + month, float(body.get("fee_yuan_kwh", 0))))
                else:
                    raise ValueError(f"Unsupported fill_table: {fill_table}")
        conn.close()

    @app.post("/hermes/ranking/backfill-annual")
    async def backfill_annual_nodal(request: Request, background: BackgroundTasks):
        """Pre-compute annual 4h nodal PF ranks for a given year.
        Body: {"year": 2025}  (defaults to last year if omitted).
        """
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        body = {}
        try:
            body = await request.json()
        except Exception:
            pass
        import datetime as _dt
        year = int(body.get("year", _dt.date.today().year - 1))
        background.add_task(_compute_nodal_pf_annual_with_plants, _pg, year)
        return {"status": "started", "year": year}

    @app.post("/hermes/news-screener/run")
    async def run_news_screener(background: BackgroundTasks):
        """Trigger a manual news-screener run. Returns immediately; runs in background."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        background.add_task(
            _screen_news_sources,
            pg_url=_pg,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started"}

    @app.post("/hermes/capacity/scan")
    async def run_capacity_scan(background: BackgroundTasks):
        """Trigger a manual installed-capacity scan. Returns immediately; runs in background."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        background.add_task(
            _screen_capacity,
            pg_url=_pg,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started"}

    @app.post("/hermes/sysopfee/scan")
    async def run_sysopfee_scan(background: BackgroundTasks):
        """Trigger a manual system operation fee scan. Returns immediately; runs in background."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        background.add_task(
            _screen_sysopfee,
            pg_url=_pg,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started"}

    @app.post("/hermes/daili/scan")
    async def run_daili_scan(background: BackgroundTasks):
        """Trigger a manual 代理购电 scan. Returns immediately; runs in background."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        background.add_task(
            _screen_daili,
            pg_url=_pg,
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started"}

    @app.post("/hermes/capcomp/scan")
    async def run_capcomp_scan(background: BackgroundTasks):
        """Trigger a manual 容量补偿+调频 internet search. Returns immediately; runs in background."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _is_llm_available(_api_key):
            return Response(content="No LLM configured (set ANTHROPIC_API_KEY or BEDROCK_REGION)", status_code=503)
        background.add_task(
            _screen_capcomp,
            pg_url=_pg,
            api_key=_api_key,
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started"}

    @app.get("/hermes/capcomp/status")
    async def capcomp_scan_status():
        """Return current capcomp scan progress."""
        return _get_capcomp_status()

    @app.post("/hermes/capcomp/resolve")
    async def resolve_capcomp_conflict(request: Request):
        """
        Resolve a data conflict in province_cap_comp or province_fr_market.
        Body (JSON): {"table": "province_cap_comp", "row_id_keep": 1, "row_id_drop": 2}
        """
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        try:
            body = await request.json()
            table = body.get("table", "")
            row_id_keep = int(body.get("row_id_keep", 0))
            row_id_drop = int(body.get("row_id_drop", 0))
        except Exception as _e:
            return Response(content=f"Invalid request body: {_e}", status_code=400)
        result = _resolve_conflict(table, row_id_keep, row_id_drop, _pg)
        if result["ok"]:
            return {"status": "resolved", "table": table,
                    "kept": row_id_keep, "dropped": row_id_drop}
        return Response(content=result.get("error", "unknown error"), status_code=500)

    @app.post("/hermes/jizhi/scan")
    async def run_jizhi_scan_endpoint(background: BackgroundTasks):
        """Trigger 机制竞价 internet scan on demand.

        Returns immediately with {"status": "started"}.
        """
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _is_llm_available(_api_key):
            return Response(content="No LLM configured (set ANTHROPIC_API_KEY or BEDROCK_REGION)", status_code=503)
        background.add_task(_run_jizhi_scan, _api_key)
        return {"status": "started"}

    @app.post("/hermes/knowledge/digest")
    async def run_knowledge_digest(background: BackgroundTasks):
        """Trigger synthesis + expert-insight digest on unprocessed KB docs.

        Returns immediately with {"status": "started"}.
        The job runs in the background and logs results to CloudWatch.
        """
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _is_llm_available(_api_key):
            return Response(content="No LLM configured (set ANTHROPIC_API_KEY or BEDROCK_REGION)", status_code=503)
        background.add_task(_run_kb_digest, _api_key)
        return {"status": "started"}

    @app.post("/hermes/news-screener/backfill")
    async def backfill_news_screener(request: Request, background: BackgroundTasks):
        """
        Backfill news articles from start_date to now.
        Body (JSON): {"start_date": "2025-01-01", "source_id": 5}  # source_id optional
        If source_id omitted, backfills all active sources.
        """
        from datetime import datetime as _dt
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        try:
            body = await request.json()
        except Exception:
            body = {}
        start_date_str = body.get("start_date", "2025-01-01")
        source_id = body.get("source_id")
        try:
            start_date = _dt.fromisoformat(start_date_str).replace(tzinfo=__import__("datetime").timezone.utc)
        except Exception:
            return Response(content=f"Invalid start_date: {start_date_str}", status_code=400)

        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        owner_open_id = os.environ.get("FEISHU_OWNER_OPEN_ID", "")

        def _run_backfill():
            sources = _ns_get_sources(_pg, active_only=False)
            if source_id:
                sources = [s for s in sources if s["id"] == source_id]
            if not sources:
                logger.warning("Backfill: no sources found (source_id=%s)", source_id)
                return
            logger.info("Backfill starting: %d sources from %s", len(sources), start_date_str)
            for src in sources:
                try:
                    _backfill_source(src, start_date, _pg, api_key, feishu, owner_open_id)
                except Exception as exc:
                    logger.error("Backfill failed for source %s: %s", src.get("name"), exc)
            if feishu and owner_open_id:
                try:
                    feishu.send_text(owner_open_id, f"✅ 全部来源回填完成（共 {len(sources)} 个来源，起始日期 {start_date_str}）。")
                except Exception:
                    pass

        background.add_task(_run_backfill)
        n_sources = len([s for s in _ns_get_sources(_pg, active_only=False) if not source_id or s["id"] == source_id])
        return {"status": "started", "sources": n_sources, "start_date": start_date_str}

    @app.post("/hermes/patrol")
    async def _patrol_trigger(background_tasks: BackgroundTasks):
        """Trigger a patrol run immediately."""
        pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        owner_open_id = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
        background_tasks.add_task(_run_patrol, pg_url, feishu, owner_open_id, api_key)
        return {"status": "started"}

    @app.post("/hermes/citic-digest")
    async def _citic_digest_trigger(background_tasks: BackgroundTasks):
        """Trigger the CITIC weekly digest immediately."""
        from services.citic_futures.digest_job import run_citic_digest as _rcd
        pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        owner_open_id = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
        background_tasks.add_task(_rcd, pg_url, feishu, owner_open_id, api_key)
        return {"status": "started"}

    @app.get("/hermes/patrol/status")
    async def _patrol_status():
        report = _patrol_last_report()
        if report is None:
            return {"status": "no_report"}
        return {
            "status": "ok",
            "generated_at": report.generated_at.isoformat(),
            "has_alerts": report.has_alerts,
            "fresh": report.count_by_status("fresh"),
            "stale": report.count_by_status("stale"),
            "missing": report.count_by_status("missing"),
        }

    @app.post("/hermes/patrol/fill")
    async def _patrol_fill(request: Request):
        """Upsert a manually entered gap fill row."""
        body = await request.json()
        pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        try:
            _upsert_gap_fill(body, pg_url)
            return {"status": "ok"}
        except Exception as exc:
            logger.error("patrol/fill failed: %s", exc)
            return {"status": "error", "detail": str(exc)}

    @app.post("/hermes/reports/daily")
    async def trigger_daily_report(background: BackgroundTasks):
        """Manually trigger daily market PDF report generation and Feishu delivery."""
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        background.add_task(
            _send_daily_report,
            pg_url=_pg,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
        )
        return {"status": "started", "report": "daily"}

    @app.post("/hermes/reports/monthly")
    async def trigger_monthly_report(request: Request, background: BackgroundTasks):
        """
        Manually trigger monthly market PDF report.
        Optional body: {"year": 2026, "month": 5}  — defaults to previous month.
        """
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            return Response(content="DB not configured", status_code=503)
        try:
            body = await request.json()
        except Exception:
            body = {}
        background.add_task(
            _send_monthly_report,
            pg_url=_pg,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
            feishu=feishu,
            owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", ""),
            year=body.get("year"),
            month=body.get("month"),
        )
        return {"status": "started", "report": "monthly", "year": body.get("year"), "month": body.get("month")}

    @app.get("/hermes/inbound/wecom")
    def wecom_verify(echostr: Optional[str] = Query(default=None)):
        return Response(content=echostr or "", media_type="text/plain")

    @app.post("/hermes/inbound/wecom")
    async def wecom_inbound(msg: InboundMessage, background: BackgroundTasks):
        background.add_task(_handle_message, msg, agent, wecom, feishu, outlook, telegram)
        return {"status": "accepted"}

    @app.post("/hermes/inbound/feishu")
    async def feishu_inbound(request: Request, background: BackgroundTasks):
        body = await request.body()

        # Timing-safe signature verification when FEISHU_ENCRYPT_KEY is configured.
        # Algorithm: SHA256(timestamp + nonce + encrypt_key + body_utf8)
        encrypt_key = os.environ.get("FEISHU_ENCRYPT_KEY", "")
        if encrypt_key:
            ts = request.headers.get("x-lark-request-timestamp", "")
            nonce = request.headers.get("x-lark-request-nonce", "")
            sig = request.headers.get("x-lark-signature", "")
            if ts and nonce and sig:
                content = f"{ts}{nonce}{encrypt_key}{body.decode('utf-8', errors='replace')}"
                computed = hashlib.sha256(content.encode()).hexdigest()
                if not _hmac.compare_digest(computed, sig):
                    logger.warning("Feishu webhook: invalid signature from %s", request.client)
                    return Response(status_code=401, content="Invalid signature")

        try:
            payload = _json.loads(body)
        except Exception:
            return {"status": "parse_error"}

        # Decrypt if Feishu sent an AES-encrypted payload (FEISHU_ENCRYPT_KEY is set)
        if "encrypt" in payload and encrypt_key:
            try:
                import base64
                key = hashlib.sha256(encrypt_key.encode()).digest()
                raw = base64.b64decode(payload["encrypt"])
                iv, content = raw[:16], raw[16:]
                try:
                    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
                    from cryptography.hazmat.backends import default_backend
                    cipher = Cipher(algorithms.AES(key), modes.CBC(iv), backend=default_backend())
                    dec = cipher.decryptor()
                    plain = dec.update(content) + dec.finalize()
                except ImportError:
                    from Crypto.Cipher import AES as _AES
                    plain = _AES.new(key, _AES.MODE_CBC, iv).decrypt(content)
                pad = plain[-1]
                payload = _json.loads(plain[:-pad].decode("utf-8"))
            except Exception as exc:
                logger.warning("feishu webhook decrypt failed: %s", exc)
                return {"status": "decrypt_error"}

        if payload.get("type") == "url_verification":
            return {"challenge": payload.get("challenge", "")}

        event = payload.get("event", {})
        sender = event.get("sender", {}).get("sender_id", {})
        open_id = sender.get("open_id", "")
        message = event.get("message", {})
        msg_type = message.get("message_type", "")

        if msg_type != "text" or not open_id:
            logger.debug("Feishu webhook ignored: msg_type=%s open_id=%s", msg_type, open_id)
            return {"status": "ignored"}

        try:
            text = _json.loads(message.get("content", "{}")).get("text", "").strip()
        except Exception:
            return {"status": "parse_error"}

        if not text:
            return {"status": "empty"}

        # Menu command — serve directly
        if text.lower().lstrip("/") in _MENU_TRIGGER_WORDS or text.lower() in _MENU_TRIGGER_WORDS:
            if feishu:
                try:
                    feishu.send_card(open_id=open_id, card=_FEISHU_MENU_CARD)
                except Exception:
                    feishu.send_text(open_id=open_id, text=_MENU_TEXT_PLAIN)
            return {"status": "accepted"}

        logger.info("Feishu HTTP webhook text from open_id=%s: %s", open_id, text)
        msg = InboundMessage(
            source="feishu",
            sender_id=open_id,
            sender_name=sender.get("user_id", open_id),
            text=text,
            timestamp=message.get("create_time", ""),
        )
        background.add_task(_handle_message, msg, agent, wecom, feishu, outlook)
        return {"status": "accepted"}

    # ── Telegram webhook ──────────────────────────────────────────────────────
    _tg_secret = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")

    @app.post("/hermes/inbound/telegram")
    async def telegram_inbound(request: Request, background: BackgroundTasks):
        # Optional secret-token verification
        if _tg_secret:
            incoming = request.headers.get("x-telegram-bot-api-secret-token", "")
            if not _hmac.compare_digest(incoming, _tg_secret):
                return Response(status_code=401, content="Invalid secret")

        try:
            payload = _json.loads(await request.body())
        except Exception:
            return {"status": "parse_error"}

        update_id = str(payload.get("update_id", ""))

        # ── Inline keyboard callback query ────────────────────────────────────
        cq = payload.get("callback_query")
        if cq:
            cq_id = cq.get("id", "")
            from_user = cq.get("from", {})
            cq_chat_id = str(
                cq.get("message", {}).get("chat", {}).get("id", "")
                or from_user.get("id", "")
            )
            cq_text = _CALLBACK_MAP.get((cq.get("data") or "").strip(),
                                       (cq.get("data") or "").strip())
            cq_sender = from_user.get("username") or from_user.get("first_name", cq_chat_id)
            if telegram:
                telegram.answer_callback_query(cq_id)
            if cq_text and cq_chat_id:
                if not tasks.claim_message(f"tg_cq_{cq_id}"):
                    return {"status": "duplicate"}
                inbound = InboundMessage(
                    source="telegram",
                    sender_id=cq_chat_id,
                    sender_name=cq_sender,
                    text=cq_text,
                    timestamp=update_id,
                )
                background.add_task(_handle_message, inbound, agent, wecom, feishu, outlook, telegram)
            return {"status": "accepted"}

        message = payload.get("message") or payload.get("edited_message")
        if not message:
            return {"status": "no_message"}

        chat_id = str(message.get("chat", {}).get("id", ""))
        from_user = message.get("from", {})
        sender_name = from_user.get("username") or from_user.get("first_name", chat_id)

        # Deduplication via update_id
        if update_id and not tasks.claim_message(f"tg_{update_id}"):
            return {"status": "duplicate"}

        # Text message
        text = (message.get("text") or message.get("caption") or "").strip()
        if text:
            # ── Menu command — serve directly, no agent call ───────────────
            if text.lower().lstrip("/") in _MENU_TRIGGER_WORDS or text.lower() in _MENU_TRIGGER_WORDS:
                if telegram:
                    telegram.send_menu(chat_id, _MENU_TEXT_HTML, _MENU_BUTTONS)
                return {"status": "accepted"}

            inbound = InboundMessage(
                source="telegram",
                sender_id=chat_id,
                sender_name=sender_name,
                text=text,
                timestamp=str(message.get("date", "")),
            )
            background.add_task(_handle_message, inbound, agent, wecom, feishu, outlook, telegram)
            return {"status": "accepted"}

        # Photo
        photos = message.get("photo")
        if photos and telegram and agent.onedrive:
            file_id = photos[-1]["file_id"]  # largest resolution
            filename = f"photo_{message.get('message_id', update_id)}.jpg"
            background.add_task(
                _handle_telegram_file, chat_id, file_id, filename, agent, telegram
            )
            return {"status": "accepted"}

        # Document
        doc = message.get("document")
        if doc and telegram and agent.onedrive:
            file_id = doc["file_id"]
            filename = doc.get("file_name", f"doc_{update_id}")
            background.add_task(
                _handle_telegram_file, chat_id, file_id, filename, agent, telegram
            )
            return {"status": "accepted"}

        return {"status": "ignored"}

    # ── Feishu card action callback (HTTP) ───────────────────────────────────
    @app.post("/hermes/inbound/feishu-card")
    async def feishu_card_inbound(request: Request, background: BackgroundTasks):
        """Receives card button tap callbacks from Feishu.
        Configure this URL in the Feishu developer console:
        Developer Console → App → Features → Bot → Card Action Request URL
        """
        try:
            body = await request.body()
            payload = _json.loads(body)
        except Exception:
            return {"status": "parse_error"}

        # Decrypt if Feishu sent an AES-encrypted payload
        _enc_key = os.environ.get("FEISHU_ENCRYPT_KEY", "")
        if "encrypt" in payload and _enc_key:
            try:
                import base64
                key = hashlib.sha256(_enc_key.encode()).digest()
                raw = base64.b64decode(payload["encrypt"])
                iv, content = raw[:16], raw[16:]
                try:
                    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
                    from cryptography.hazmat.backends import default_backend
                    cipher = Cipher(algorithms.AES(key), modes.CBC(iv), backend=default_backend())
                    dec = cipher.decryptor()
                    plain = dec.update(content) + dec.finalize()
                except ImportError:
                    from Crypto.Cipher import AES as _AES
                    plain = _AES.new(key, _AES.MODE_CBC, iv).decrypt(content)
                pad = plain[-1]
                payload = _json.loads(plain[:-pad].decode("utf-8"))
            except Exception as exc:
                logger.warning("feishu-card decrypt failed: %s", exc)
                return {"status": "decrypt_error"}

        # URL verification handshake
        if "challenge" in payload:
            return {"challenge": payload["challenge"]}

        # Support both old format (top-level fields) and new 事件与回调 format
        # (nested under payload["event"]).
        _event     = payload.get("event") or payload
        open_id    = (_event.get("operator") or {}).get("open_id", "") or payload.get("open_id", "")
        action     = _event.get("action") or payload.get("action", {})
        value      = action.get("value") or {}
        act        = value.get("act", "")
        # message_id: top-level (old), or event.context (new)
        _ctx       = _event.get("context") or {}
        _open_msg_id = (
            _ctx.get("open_message_id", "")
            or payload.get("open_message_id", "")
        )
        logger.info("feishu-card act=%s open_id=%s mid=%s payload_keys=%s", act, open_id, _open_msg_id, list(payload.keys()))

        # ── Routing-card actions ──────────────────────────────────────────────
        if act == "done_task":
            task_id    = value.get("task_id", "")
            title      = value.get("title", "任务")
            message_id = _open_msg_id

            async def _bg_done_task(
                _task_id=task_id, _title=title, _message_id=message_id
            ):
                try:
                    if _task_id:
                        agent.tasks.complete_card(card_id=_task_id)
                    else:
                        agent.tasks.complete_card(title=_title)
                except Exception as exc:
                    logger.error("done_task bg: complete failed: %s", exc)
                    return
                if not _message_id:
                    return
                try:
                    from datetime import timezone as _tz, timedelta as _td
                    from services.hermes.scheduler import build_task_card
                    _now = datetime.now(tz=_tz(_td(hours=8)))
                    _fresh = agent.tasks.list_open_cards()
                    _new_card = build_task_card(_fresh, _now)
                    feishu.update_card(_message_id, _new_card)
                except Exception as exc:
                    logger.error("done_task bg: card update failed: %s", exc)

            background.add_task(_bg_done_task)
            return {"toast": {"type": "success", "content": f"✅ 已完成：{title}"}}

        if act == "confirm":
            # User confirmed the auto-detected folder — collapse card, remove buttons
            mid = value.get("mid", "")
            info = _pending_reroute.pop(mid, None)
            fname  = info["filename"]   if info else "file"
            folder = info["current_folder"] if info else ""
            return {"card": _build_route_confirmed_card(fname, folder, pending=False)}

        if act == "route":
            # User tapped a re-route button — collapse card immediately, then reroute in BG
            mid        = value.get("mid", "")
            new_folder = value.get("to", "")
            info = _pending_reroute.pop(mid, None)
            if not info or not new_folder:
                return {"toast": {"type": "fail", "content": "⚠️ 记录已过期，请重新发送文件"}}

            def _reroute():
                try:
                    fb = feishu.download_resource(
                        info["filename"],
                        info["file_key"],
                        info["resource_type"],
                    )
                    result = agent.onedrive.upload_file(
                        folder_path=new_folder,
                        filename=info["filename"],
                        content=fb,
                    )
                    local = "OneDrive\\" + new_folder.strip("/").replace("/", "\\")
                    msg = f"✅ 已重新归档《{result.get('name')}》\n📂 本地路径：`{local}`"
                    feishu.send_text(open_id=info["sender_id"], text=msg)
                except Exception as exc:
                    logger.error("Re-route failed: %s", exc)
                    if feishu:
                        feishu.send_text(open_id=info["sender_id"], text=f"重新归档失败：{exc}")

            background.add_task(_reroute)
            # Collapse card immediately so folder list disappears
            return {"card": _build_route_confirmed_card(info["filename"], new_folder, pending=True)}

        if act == "route_custom":
            # User typed a custom path in the input field
            mid         = value.get("mid", "")
            form_value  = action.get("form_value") or {}
            custom_path = (form_value.get("custom_path") or "").strip()
            # Normalise: strip leading "OneDrive/" or "OneDrive\"
            custom_path = custom_path.replace("\\", "/")
            for prefix in ("OneDrive/etrm/", "etrm/"):
                if custom_path.startswith(prefix):
                    custom_path = "etrm/" + custom_path[len(prefix):]
                    break
            if not custom_path:
                return {"toast": {"type": "fail", "content": "路径不能为空"}}
            info = _pending_reroute.pop(mid, None)
            if not info:
                return {"toast": {"type": "fail", "content": "⚠️ 记录已过期，请重新发送文件"}}

            def _reroute_custom():
                try:
                    fb = feishu.download_resource(info["filename"], info["file_key"], info["resource_type"])
                    result = agent.onedrive.upload_file(folder_path=custom_path, filename=info["filename"], content=fb)
                    local = "OneDrive\\" + custom_path.strip("/").replace("/", "\\")
                    feishu.send_text(open_id=info["sender_id"],
                                     text=f"✅ 已归档《{result.get('name')}》\n📂 本地路径：`{local}`")
                except Exception as exc:
                    logger.error("Route-custom failed: %s", exc)
                    feishu.send_text(open_id=info["sender_id"], text=f"归档失败：{exc}")

            background.add_task(_reroute_custom)
            return {"card": _build_route_confirmed_card(info["filename"], custom_path, pending=True)}

        if act == "send_wecom_monthly":
            yr  = value.get("year")
            mon = value.get("month")
            logger.info("send_wecom_monthly: yr=%r mon=%r open_id=%r", yr, mon, open_id)
            # Fallback: if year/month missing (old card with integer values), use most recent cache
            if not yr or not mon:
                from services.hermes.market_report import _monthly_pdf_cache
                if _monthly_pdf_cache:
                    yr, mon = max(_monthly_pdf_cache.keys())
                    logger.info("send_wecom_monthly: falling back to most recent cache (%s-%s)", yr, mon)
                else:
                    if open_id and feishu:
                        feishu.send_text(open_id=open_id, text="⚠️ 无缓存月报，请先生成月报再发送。")
                    return {}
            _wecom_urls = [
                w.strip()
                for w in os.environ.get("WECOM_MONTHLY_REPORT_WEBHOOKS", "").split(",")
                if w.strip()
            ]
            if not _wecom_urls:
                if open_id and feishu:
                    feishu.send_text(open_id=open_id, text="⚠️ 未配置企微Webhook，无法发送。")
                return {}
            if open_id and feishu:
                feishu.send_text(open_id=open_id, text=f"⏳ 正在发送{yr}年{mon}月月报到企微群…")
            def _do_wecom_send():
                try:
                    from services.hermes.market_report import send_monthly_report_to_wecom
                    send_monthly_report_to_wecom(int(yr), int(mon), _wecom_urls)
                    if open_id and feishu:
                        feishu.send_text(open_id=open_id,
                                         text=f"✅ {yr}年{mon}月月报已发送到 {len(_wecom_urls)} 个企微群。")
                except Exception as exc:
                    logger.error("WeCom monthly report send failed: %s", exc)
                    if open_id and feishu:
                        feishu.send_text(open_id=open_id, text=f"⚠️ 企微发送失败：{exc}")
            background.add_task(_do_wecom_send)
            return {}

        if act == "set_llm":
            provider = value.get("provider", "auto")
            _pg_sl = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            _labels = {"auto": "🔄 自动 (Auto)", "claude": "🤖 Claude", "azure": "☁️ Azure GPT-4o", "deepseek": "🐋 DeepSeek"}
            if _pg_sl and open_id and feishu:
                try:
                    import psycopg2 as _pg2_sl
                    _conn_sl = _pg2_sl.connect(_pg_sl, options="-c statement_timeout=3000")
                    with _conn_sl.cursor() as _cur_sl:
                        _cur_sl.execute(
                            "INSERT INTO hermes_settings (key, value, updated_at) VALUES (%s, %s, NOW()) "
                            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()",
                            ("report_llm", provider),
                        )
                    _conn_sl.commit()
                    _conn_sl.close()
                    feishu.send_text(open_id=open_id, text=f"✅ 报告模型已切换为：{_labels.get(provider, provider)}")
                except Exception as exc:
                    logger.error("set_llm DB write failed: %s", exc)
                    feishu.send_text(open_id=open_id, text=f"⚠️ 切换失败：{exc}")
            return {}

        if act == "set_folder":
            # /save picker — store as pending folder; -1 = unlimited until user sends text
            folder_choice = value.get("to", "")
            if open_id and folder_choice:
                _pending_folders[open_id] = (folder_choice, -1)
                short = folder_choice.replace("etrm/bess-platform/data/", "…/")
                if feishu:
                    feishu.send_text(open_id=open_id, text=f"📁 已设置存档位置：{short}\n请依次发送文件，发送文字消息可取消。")
            return {}

        if act == "set_llm":
            model_alias  = value.get("model", "auto")
            message_id   = _open_msg_id
            if open_id:
                # Resolve alias with dict lookup only — no I/O, safe within 3s window
                canon = agent._MODEL_ALIASES.get(model_alias.lower())
                if not canon:
                    return {"toast": {"type": "fail", "content": f"❌ 未知模型：{model_alias}"}}
                label = agent._MODEL_LABELS.get(canon, canon)

                async def _bg_set_llm(
                    _canon=canon, _open_id=open_id, _mid=message_id
                ):
                    try:
                        agent.tasks.set_setting(f"llm_pref:{_open_id}", _canon)
                    except Exception as exc:
                        logger.error("set_llm bg: DB write failed: %s", exc)
                    if _mid and feishu:
                        try:
                            _avail = agent.available_models() + ["auto"]
                            feishu.update_card(_mid, _build_llm_selector_card(_canon, _avail))
                        except Exception as exc:
                            logger.error("set_llm bg: card update failed: %s", exc)

                background.add_task(_bg_set_llm)
                return {"toast": {"type": "success", "content": f"✅ 模型已切换：{label}"}}
            return {}

        if act == "survey_region":
            survey_mode = value.get("mode", "report")
            region = value.get("region", "")
            if not open_id or not region:
                return {}
            if survey_mode == "report":
                folder = f"{_SURVEY_REPORT_BASE}/{region}"
                _pending_survey[open_id] = (folder, region, "report", True)
                if feishu:
                    feishu.send_text(open_id=open_id, text=(
                        f"📋 调研报告模式已开启 — {region}\n"
                        f"请发送文字或文件，内容将保存到「调研报告/{region}」并录入知识库。\n"
                        "发送「取消」退出。"
                    ))
            else:  # asset
                # Store region, wait for asset name as next text message
                _pending_survey[open_id] = ("", region, "asset_need_name", True)
                if feishu:
                    feishu.send_text(open_id=open_id, text=(
                        f"🔍 资产调研 — {region}\n"
                        "请输入资产名称（例如：宏海科技光储），我将创建对应目录。"
                    ))
            return {}

        # Patrol card interactions
        if act == "patrol_expand":
            report = _patrol_last_report()
            if report:
                new_card = _patrol_detail_card(report)
                try:
                    return {"card": new_card}
                except Exception as exc:
                    logger.warning("patrol expand card update failed: %s", exc)
            return Response(content="{}", media_type="application/json")

        if act == "patrol_collapse":
            report = _patrol_last_report()
            if report:
                from services.hermes.data_patrol import build_summary_card as _patrol_summary
                new_card = _patrol_summary(report)
                try:
                    return {"card": new_card}
                except Exception as exc:
                    logger.warning("patrol collapse card update failed: %s", exc)
            return Response(content="{}", media_type="application/json")

        if act == "patrol_remind":
            reminder = value.get("reminder", "")
            if reminder and feishu and open_id:
                feishu.send_text(open_id=open_id, text=f"📤 数据缺失提醒：\n{reminder}")
            return Response(content="{}", media_type="application/json")

        if act == "patrol_fill_open":
            fill_table    = value.get("fill_table", "")
            fill_province = value.get("fill_province", "")
            fill_month    = value.get("fill_month", "")
            fill_card = _patrol_fill_card(fill_table, fill_province, fill_month)
            if feishu and open_id:
                feishu.send_card(open_id=open_id, card=fill_card)
            return Response(content="{}", media_type="application/json")

        if act == "patrol_fill_submit":
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            try:
                _upsert_gap_fill(value, pg_url)
                if feishu and open_id:
                    feishu.send_text(open_id=open_id, text="✅ 数据已提交并写入数据库。")
            except Exception as exc:
                if feishu and open_id:
                    feishu.send_text(open_id=open_id, text=f"⚠️ 提交失败：{exc}")
            return Response(content="{}", media_type="application/json")

        if act == "patrol_fill_file":
            fill_table    = value.get("fill_table", "")
            fill_province = value.get("fill_province", "")
            fill_month    = value.get("fill_month", "")
            if open_id:
                _pending_gap_fill[open_id] = {
                    "fill_table": fill_table,
                    "fill_province": fill_province,
                    "fill_month": fill_month,
                }
                if feishu:
                    feishu.send_text(
                        open_id=open_id,
                        text=(
                            f"📎 好的，请发送文件（PDF、Excel、JPG、PNG、DOCX、PPT、TXT 均可）。\n"
                            f"AI将自动提取 **{fill_table}** / **{fill_province}** / **{fill_month}** 的数据，"
                            f"并显示供你确认。"
                        ),
                    )
            return Response(content="{}", media_type="application/json")

        if act == "internet_approve":
            import time as _time_mod
            entry = _pending_internet.pop(open_id, None)
            if entry is None:
                return {"toast": {"type": "fail", "content": "⏱ Approval expired — please ask again."}}
            if _time_mod.time() - entry.get("ts", 0) > 86400:
                return {"toast": {"type": "fail", "content": "⏱ Approval expired — please ask again."}}
            try:
                from services.knowledge_pool.expert_memory import extract_spot_insights
                extract_spot_insights(
                    user_msg=entry["question"],
                    agent_reply=entry["answer"],
                    api_key=entry["api_key"],
                )
                if feishu and open_id:
                    feishu.send_text(open_id=open_id, text=f"✓ Saved to knowledge base: {entry['question'][:100]}")
            except Exception as exc:
                logger.error("internet_approve: extract_spot_insights failed: %s", exc)
                if feishu and open_id:
                    feishu.send_text(open_id=open_id, text=f"⚠ Save failed: {exc}")
            return {}

        if act == "internet_reject":
            _pending_internet.pop(open_id, None)
            if feishu and open_id:
                feishu.send_text(open_id=open_id, text="✗ Discarded — answer not saved.")
            return {}

        # ── Legacy category menu buttons ─────────────────────────────────────
        cat      = value.get("cat", "")
        question = _CALLBACK_MAP.get(f"cat:{cat}", "")

        if question and open_id:
            inbound = InboundMessage(
                source="feishu",
                sender_id=open_id,
                sender_name=open_id,
                text=question,
                timestamp="",
            )
            background.add_task(_handle_message, inbound, agent, wecom, feishu, outlook)
        return {}

    # ── Feishu WebSocket startup ───────────────────────────────────────────────
    if feishu:
        app_id = os.environ.get("FEISHU_APP_ID", "")
        app_secret = os.environ.get("FEISHU_APP_SECRET", "")

        @app.on_event("startup")
        async def _feishu_ws_startup():
            # Run the blocking lark WS client in a daemon thread so it never
            # blocks the asyncio event loop (health checks / HTTP endpoints).
            t = threading.Thread(
                target=_feishu_ws_thread,
                args=(app_id, app_secret, agent, feishu, outlook),
                daemon=True,
            )
            t.start()
            logger.info("Feishu WebSocket thread started")

    # ── Telegram webhook registration on startup ──────────────────────────────
    if telegram:
        _tg_webhook_url = os.environ.get("TELEGRAM_WEBHOOK_URL", "")

        @app.on_event("startup")
        async def _telegram_webhook_startup():
            if _tg_webhook_url:
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(
                    None, telegram.set_webhook, _tg_webhook_url, _tg_secret
                )
            else:
                logger.warning("TELEGRAM_WEBHOOK_URL not set — webhook not registered")

    return app


_CHAT_LOCK_MAX = 256  # LRU cap for per-chat threading.Locks

_MERGE_FORWARD_REPLY = "合并转发的消息我暂时读不到，请把内容直接粘贴给我（可加「记一下」）。"


def _post_text(content_obj: dict) -> str:
    """Plain text of a Feishu `post` message: title first, then text/a/at element texts per line."""
    lines = []
    title = (content_obj.get("title") or "").strip()
    if title:
        lines.append(title)
    for para in content_obj.get("content") or []:
        parts = []
        for el in para or []:
            tag = el.get("tag")
            if tag in ("text", "a"):
                parts.append(el.get("text", ""))
            elif tag == "at":
                parts.append(el.get("user_name") or el.get("name") or "")
        lines.append("".join(parts))
    return "\n".join(lines)


def _feishu_ws_thread(
    app_id: str,
    app_secret: str,
    agent: HermesAgent,
    feishu: FeishuClient,
    outlook: Optional[OutlookClient] = None,
) -> None:
    """Blocking lark WS loop, runs in a daemon thread.

    Running in a thread (not as an asyncio task) is critical: the lark WS SDK
    uses synchronous I/O internally and would block the uvicorn event loop if
    awaited, causing HTTP health-checks and all inbound endpoints to time out.

    Per-chat serial queue: each chat_id gets a threading.Lock (LRU-bounded at
    _CHAT_LOCK_MAX). Messages in the same chat are processed one at a time.
    Reactions: Typing while processing → removed on success, CrossMark on fail.
    """
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

    # ── Per-chat LRU lock table (threading.Lock, not asyncio.Lock) ───────────
    _chat_locks: collections.OrderedDict[str, threading.Lock] = collections.OrderedDict()
    _registry_lock = threading.Lock()

    def _get_chat_lock(chat_id: str) -> threading.Lock:
        with _registry_lock:
            lock = _chat_locks.get(chat_id)
            if lock is not None:
                _chat_locks.move_to_end(chat_id)
                return lock
            if len(_chat_locks) >= _CHAT_LOCK_MAX:
                for key in list(_chat_locks):
                    if not _chat_locks[key].locked():
                        _chat_locks.pop(key)
                        break
                else:
                    _chat_locks.pop(next(iter(_chat_locks)))
            lock = threading.Lock()
            _chat_locks[chat_id] = lock
            return lock

    # ── Serialised + reaction-wrapped message dispatch ────────────────────────
    def _enqueue(chat_id: str, message_id: str, fn, *args) -> None:
        """Acquire per-chat lock, add Typing reaction, run fn, clean up."""
        with _get_chat_lock(chat_id):
            reaction_id: Optional[str] = None
            if message_id:
                try:
                    reaction_id = feishu.add_reaction(message_id, "Typing")
                except Exception:
                    pass
            try:
                ok = fn(*args)
            except Exception as exc:
                logger.error("Feishu WS handler error: %s", exc, exc_info=True)
                ok = False
            if message_id:
                if reaction_id:
                    try:
                        feishu.delete_reaction(message_id, reaction_id)
                    except Exception:
                        pass
                if not ok:
                    try:
                        feishu.add_reaction(message_id, "CrossMark")
                    except Exception:
                        pass

    # ── Lark SDK callback (called from lark's internal thread) ───────────────
    def handle(data: P2ImMessageReceiveV1) -> None:
        try:
            event = data.event
            message = event.message
            sender = event.sender.sender_id
            mid = message.message_id or ""
            chat_id = message.chat_id or sender.open_id or ""

            if mid and not agent.tasks.claim_message(mid):
                logger.info("Feishu WS duplicate message_id=%s, skipping", mid)
                return

            content_obj = _json.loads(message.content or "{}")

            if message.message_type == "text":
                text = content_obj.get("text", "").strip()
                if not text:
                    return
                if text.lower().lstrip("/") in _MENU_TRIGGER_WORDS or text.lower() in _MENU_TRIGGER_WORDS:
                    try:
                        feishu.send_card(open_id=sender.open_id or "", card=_FEISHU_MENU_CARD)
                    except Exception:
                        try:
                            feishu.send_text(open_id=sender.open_id or "", text=_MENU_TEXT_PLAIN)
                        except Exception as _me:
                            logger.error("Menu send failed: %s", _me)
                    return
                logger.info("Feishu WS text from %s: %s", sender.open_id, text)
                inbound = InboundMessage(
                    source="feishu",
                    sender_id=sender.open_id or "",
                    sender_name=sender.user_id or sender.open_id or "",
                    text=text,
                    timestamp=message.create_time or "",
                )
                threading.Thread(
                    target=_enqueue,
                    args=(chat_id, mid, _handle_message, inbound, agent, None, feishu, outlook, None),
                    daemon=True,
                ).start()

            elif message.message_type == "post":
                text = _post_text(content_obj).strip()
                if not text:
                    return
                logger.info("Feishu WS post from %s: %s", sender.open_id, text[:80])
                inbound = InboundMessage(
                    source="feishu",
                    sender_id=sender.open_id or "",
                    sender_name=sender.user_id or sender.open_id or "",
                    text=text,
                    timestamp=message.create_time or "",
                )
                threading.Thread(
                    target=_enqueue,
                    args=(chat_id, mid, _handle_message, inbound, agent, None, feishu, outlook, None),
                    daemon=True,
                ).start()

            elif message.message_type == "merge_forward":
                feishu.send_text(open_id=sender.open_id or "", text=_MERGE_FORWARD_REPLY)

            elif message.message_type == "file":
                file_key = content_obj.get("file_key", "")
                filename = content_obj.get("file_name", file_key)
                logger.info("Feishu WS file from %s: %s", sender.open_id, filename)
                threading.Thread(
                    target=_enqueue,
                    args=(chat_id, mid, _handle_file_message,
                          sender.open_id or "", mid, file_key, filename, "file", agent, feishu),
                    daemon=True,
                ).start()

            elif message.message_type == "image":
                file_key = content_obj.get("image_key", "")
                ext = content_obj.get("image_type", "jpg")
                filename = f"{file_key}.{ext}"
                logger.info("Feishu WS image from %s: %s", sender.open_id, filename)
                threading.Thread(
                    target=_enqueue,
                    args=(chat_id, mid, _handle_file_message,
                          sender.open_id or "", mid, file_key, filename, "image", agent, feishu),
                    daemon=True,
                ).start()
        except Exception as exc:
            logger.error("Feishu WS handle error: %s", exc, exc_info=True)

    dispatcher = (
        lark.EventDispatcherHandler.builder("", "")
        .register_p2_im_message_receive_v1(handle)
        .build()
    )
    cli = lark.ws.Client(
        app_id,
        app_secret,
        event_handler=dispatcher,
        log_level=lark.LogLevel.INFO,
    )

    while True:
        try:
            logger.info("Feishu WS connecting...")
            cli.start()  # blocking — safe to call from a thread
        except Exception as exc:
            logger.error("Feishu WS connection lost: %s", exc)
            time.sleep(15)


def _handle_jizhi_file(
    file_bytes: bytes,
    filename: str,
    sender_id: str,
    feishu,
    api_key: str,
) -> None:
    """Ingest a 机制竞价 file to KB + extract structured bid data."""
    _log = logging.getLogger(__name__)
    pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")

    # Stage 1: store in knowledge base
    doc_id = None
    try:
        from services.knowledge_pool.knowledge_docs import register_and_ingest
        doc_id, _, _ = register_and_ingest(
            file_bytes=file_bytes,
            filename=filename,
            category_override="policy_doc",
            app="shared",
            api_key=api_key,
        )
    except Exception as exc:
        _log.error("[jizhi_file] kb ingest failed: %s", exc)

    # Stage 2: extract + save structured bids
    bids: list[dict] = []
    saved = 0
    try:
        from services.knowledge_pool.knowledge_docs import _extract_pages
        from services.knowledge_pool.jizhi_extractor import (
            extract_bids, save_bids, ensure_tables, _extract_pptx_text,
        )
        ensure_tables(pg_url)
        # For PPTX use the dedicated extractor that preserves chart category
        # labels (province→price mapping). Other formats use _extract_pages.
        if filename.lower().endswith((".pptx", ".ppt")):
            full_text = _extract_pptx_text(file_bytes)
        else:
            pages = _extract_pages(file_bytes, filename, api_key)
            full_text = "\n\n".join(text for _, text in pages)
        bids = extract_bids(full_text, api_key)
        saved = save_bids(bids, source_doc_id=doc_id, pg_url=pg_url)
    except Exception as exc:
        _log.error("[jizhi_file] extraction failed: %s", exc)

    # Reply with summary card
    if not feishu or not sender_id:
        return
    if bids:
        provinces = list({b.get("province", "") for b in bids if b.get("province")})
        feishu.send_card(open_id=sender_id, card={
            "header": {
                "title": {"tag": "plain_text", "content": "✅ 机制竞价提取完成"},
                "template": "green",
            },
            "elements": [{
                "tag": "markdown",
                "content": (
                    f"**文件：** {filename}\n"
                    f"**提取记录：** {len(bids)} 条\n"
                    f"**已保存：** {saved} 条\n"
                    f"**涉及省份：** {'、'.join(provinces)}\n\n"
                    "_数据未标记为已验证，请在 Spot Markets → 机制竞价 中核实_"
                ),
            }],
        })
    else:
        feishu.send_text(
            open_id=sender_id,
            text=f"📄 {filename} 已存入知识库，未能提取机制竞价结构化数据。",
        )


def _handle_file_message(
    sender_id: str,
    message_id: str,
    file_key: str,
    filename: str,
    resource_type: str,
    agent: HermesAgent,
    feishu: Optional[FeishuClient],
) -> bool:
    if not feishu or not agent.onedrive:
        if feishu:
            feishu.send_text(open_id=sender_id, text="OneDrive 未配置，无法保存文件。")
        return False
    # Priority: 0) survey mode, 1) explicit pending folder, 2) explicit AI classify request,
    #           3) DB auto-route rule, 4) auto-classify all documents, 5) Hermes Uploads
    _survey_file_mode = None
    if sender_id in _pending_survey:
        _sv_f, _sv_l, _sv_m, _sv_kb = _pending_survey[sender_id]
        if _sv_m in ("report", "asset_ready"):
            _survey_file_mode = (_sv_f, _sv_l, _sv_kb)

    folder = None
    if _survey_file_mode:
        folder = _survey_file_mode[0]

    _folder_entry = _pending_folders.get(sender_id)
    if _folder_entry:
        folder, _remaining = _folder_entry
        if _remaining == 1:
            _pending_folders.pop(sender_id)       # last file in the batch
        elif _remaining > 1:
            _pending_folders[sender_id] = (folder, _remaining - 1)
        # _remaining == -1 → unlimited, keep as-is
    if folder is None and sender_id in _pending_classify:
        hint = _pending_classify.pop(sender_id)
        try:
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            folder = classify_to_market_fundamentals(filename, hint, api_key)
            logger.info("AI-classified (explicit) '%s' to '%s'", filename, folder)
        except Exception as exc:
            logger.error("AI classification failed: %s", exc)
    matched_rule = None
    if folder is None:
        rules = agent.tasks.get_file_rules()
        for rule in rules:
            if rule["pattern"].lower() in filename.lower():
                year = datetime.now().year
                folder = rule["folder_template"].replace("{year}", str(year))
                matched_rule = rule
                logger.info("Auto-routing '%s' to '%s' via rule %s", filename, folder, rule["id"])
                break
    # Auto-classify all document files (xlsx, pdf, docx, etc.) if no folder yet
    if folder is None and is_document_file(filename):
        try:
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            classified = classify_to_market_fundamentals(filename, "", api_key)
            if classified:  # None means NOT_MARKET
                folder = classified
                logger.info("Auto-classified '%s' → '%s'", filename, folder)
        except Exception as exc:
            logger.error("Auto-classify failed: %s", exc)
    if folder is None:
        folder = _BASE_CN_CARD  # default: etrm/bess-platform/data/market-fundamentals
    try:
        file_bytes = feishu.download_resource(message_id, file_key, resource_type)
        result = agent.onedrive.upload_file(folder_path=folder, filename=filename, content=file_bytes)
        reply = f"✅ 已保存《{result.get('name')}》到 OneDrive/{folder.strip('/')}"
    except Exception as exc:
        logger.error("File upload failed: %s", exc)
        reply = f"上传失败：{exc}"
        feishu.send_text(open_id=sender_id, text=reply)
        return False

    # Route 机制竞价 files to dedicated handler
    _filename_lower = filename.lower()
    if any(_kw in _filename_lower for _kw in ("机制竞价", "136", "jizhi")):
        _handle_jizhi_file(
            file_bytes=file_bytes,
            filename=filename,
            sender_id=sender_id,
            feishu=feishu,
            api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
        )
        return True

    # Cache file text for potential DRAFT_REPORT use (TTL 2h, keep last 5 per user)
    try:
        from services.hermes.report_drafter import _extract_file_text
        _txt = _extract_file_text(filename, file_bytes)
        if _txt:
            _now = _time.time()
            # If an explicit report session is active, append to it
            if sender_id in _report_sessions:
                _sess = _report_sessions[sender_id]
                _sess["files"] = (_sess["files"] + [{"filename": filename, "text": _txt}])[-5:]
                n_files = len(_sess["files"])
                logger.info("Report session file added: %s (%d total)", filename, n_files)
                feishu.send_text(
                    open_id=sender_id,
                    text=f"📎 已加入报告参考文件（第{n_files}个）：{filename}\n发完文件后，告诉我报告主题即可。",
                )
            else:
                # General cache fallback
                _cache = [e for e in _report_file_cache.get(sender_id, []) if _now - e["ts"] < 7200]
                _report_file_cache[sender_id] = (_cache + [{"filename": filename, "text": _txt, "ts": _now}])[-5:]
                logger.debug("Cached file text for report: %s (%d chars)", filename, len(_txt))
    except Exception as _ce:
        logger.debug("Report file cache failed for %s: %s", filename, _ce)

    # Show remaining count hint if a multi-file batch is active
    _remaining_hint = ""
    _cur_entry = _pending_folders.get(sender_id)
    if _cur_entry:
        _, _rem = _cur_entry
        if _rem > 0:
            _remaining_hint = f"（还需发送 {_rem} 个文件）"
        elif _rem == -1:
            _remaining_hint = "（发送文字消息可取消批量存档）"

    # Send interactive routing card for all uploaded files so the user can re-route with one tap.
    # Fall back to plain text if card send fails.
    _sent_card = False
    if True:  # always show card for any uploaded file
        try:
            _pending_reroute[message_id] = {
                "sender_id": sender_id,
                "filename": filename,
                "file_key": file_key,
                "resource_type": resource_type,
                "current_folder": folder,
            }
            feishu.send_card(
                open_id=sender_id,
                card=_build_route_card(filename, folder, message_id,
                                       web_url=result.get("webUrl", "")),
            )
            _sent_card = True
        except Exception as _ce:
            logger.warning("Route card send failed, falling back to text: %s", _ce)
            _pending_reroute.pop(message_id, None)

    if not _sent_card:
        feishu.send_text(open_id=sender_id, text=reply)

    # Gap fill via file upload (patrol)
    if sender_id in _pending_gap_fill:
        ctx = _pending_gap_fill.pop(sender_id)
        pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        try:
            from services.hermes.capcomp_manual_etl import extract_from_file_for_gap
            result = extract_from_file_for_gap(
                file_bytes=file_bytes,
                filename=filename,
                fill_table=ctx["fill_table"],
                province=ctx["fill_province"],
                month=ctx["fill_month"],
                api_key=api_key,
            )
            if result.get("extracted"):
                confirm_card = {
                    "config": {"wide_screen_mode": True},
                    "header": {"template": "blue",
                               "title": {"content": "AI提取结果 — 请确认", "tag": "plain_text"}},
                    "elements": [
                        {"tag": "div", "text": {"tag": "lark_md",
                            "content": f"从文件 **{filename}** 提取到以下数据：\n\n```\n{result['summary']}\n```"}},
                        {"tag": "hr"},
                        {"tag": "action", "actions": [
                            {"tag": "button", "text": {"tag": "plain_text", "content": "✅ 确认提交"},
                             "type": "primary",
                             "value": {"act": "patrol_fill_submit", **ctx, **result["values"]}},
                            {"tag": "button", "text": {"tag": "plain_text", "content": "❌ 取消"},
                             "type": "default",
                             "value": {"act": "patrol_close"}},
                        ]},
                    ],
                }
                feishu.send_card(open_id=sender_id, card=confirm_card)
            else:
                feishu.send_text(open_id=sender_id,
                                 text=f"⚠️ AI未能从文件中提取到有效数据。请手动输入，或换一个文件。\n错误：{result.get('error','')}")
        except Exception as exc:
            logger.error("Gap fill file extraction failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 文件处理失败：{exc}")
        return  # do not fall through to other handlers

    _note_origin = f"OneDrive/{folder.strip('/')}"  # vault source-note origin

    # Capcomp image ingest: KB + province_cap_comp ETL
    if sender_id in _pending_capcomp_ingest:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="other",
                                               note_origin=_note_origin, sender=sender_id)
            capcomp_result = _capcomp_from_image(file_bytes, filename, api_key, pg_url)
            feishu.send_text(open_id=sender_id, text=kb_reply)
            feishu.send_text(open_id=sender_id, text=_capcomp_fmt(capcomp_result))
        except Exception as exc:
            logger.error("Capcomp image ingest (Feishu) failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"容量补偿数据提取失败：{exc}")
        finally:
            _pending_capcomp_ingest[sender_id] -= 1
            if _pending_capcomp_ingest.get(sender_id, 0) <= 0:
                _pending_capcomp_ingest.pop(sender_id, None)

    # Knowledge base ingestion (explicit user request)
    elif sender_id in _pending_kb_ingest:
        category, hint = _pending_kb_ingest.pop(sender_id)
        kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category=category,
                                           note_origin=_note_origin, sender=sender_id)
        feishu.send_text(open_id=sender_id, text=kb_reply)
    # Auto KB ingest via file rule
    elif matched_rule and matched_rule.get("auto_kb"):
        try:
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="research_report",
                                               note_origin=_note_origin, sender=sender_id)
            feishu.send_text(open_id=sender_id, text=kb_reply)
        except Exception as exc:
            logger.error("Auto KB ingest failed: %s", exc)

    # Survey mode KB ingest
    elif _survey_file_mode and _survey_file_mode[2]:  # kb_ingest flag
        try:
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="research_report",
                                               note_origin=_note_origin, sender=sender_id)
            feishu.send_text(open_id=sender_id, text=kb_reply)
        except Exception as exc:
            logger.error("Survey KB ingest failed: %s", exc)

    # Default: documents/images go to the KB (spreadsheets keep rule-based routing).
    # Daily/monthly spot PDFs + exchange reports are skipped — their own handlers route them.
    elif _default_kb_ingest(filename, resource_type):
        try:
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes,
                                               note_origin=_note_origin, sender=sender_id)
            feishu.send_text(open_id=sender_id, text=kb_reply)
        except Exception as exc:
            logger.error("Default KB ingest failed: %s", exc)

    # Auto digest via file rule
    if matched_rule and matched_rule.get("auto_digest"):
        try:
            digest = agent.generate_file_digest(filename, file_bytes)
            feishu.send_text(open_id=sender_id, text=digest)
        except Exception as exc:
            logger.error("Auto digest failed: %s", exc)

    # Auto ETL: upsert capacity data into province_installed_monthly
    _should_etl = (matched_rule and matched_rule.get("auto_etl")) or is_capacity_file(filename)
    _should_etl_ext = (not _should_etl) and is_capacity_file_extended(filename)
    if _should_etl:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = upsert_capacity(file_bytes, filename, pg_url, api_key)
            if result["upserted"] > 0:
                prov_list = "、".join(result["provinces"][:8])
                if len(result["provinces"]) > 8:
                    prov_list += f"等{len(result['provinces'])}省"
                etl_msg = (
                    f"📊 装机数据已入库（{result['year_month']}）\n"
                    f"更新 {result['upserted']} 个省份：{prov_list}\n"
                    f"bess-map 储能需求Tab已自动更新。"
                )
            else:
                errs = "; ".join(result["errors"][:2])
                etl_msg = f"⚠️ 装机数据入库失败：{errs}"
            feishu.send_text(open_id=sender_id, text=etl_msg)
        except Exception as exc:
            logger.error("Capacity ETL failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 装机数据入库失败：{exc}")
    elif _should_etl_ext:
        # PDF/TXT capacity files — use manual ETL path
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = _capacity_from_file(filename, file_bytes, api_key, pg_url)
            feishu.send_text(open_id=sender_id, text=_capacity_fmt(result))
        except Exception as exc:
            logger.error("Capacity manual ETL failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 装机数据入库失败：{exc}")

    # Auto ETL: upsert system operation fee data into province_sysopfee_monthly
    if is_sysopfee_file(filename):
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = upsert_sysopfee(file_bytes, filename, pg_url, api_key)
            if result["upserted"] > 0:
                etl_msg = (
                    f"📊 系统运行费数据已入库\n"
                    f"更新 {result['upserted']} 条省月数据\n"
                    f"bess-map 系统运行费Tab已自动更新。"
                )
            else:
                errs = "; ".join(result["errors"][:2])
                etl_msg = f"⚠️ 系统运行费入库失败：{errs or '无数据提取'}"
            feishu.send_text(open_id=sender_id, text=etl_msg)
        except Exception as exc:
            logger.error("SysOpFee ETL failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 系统运行费入库失败：{exc}")

    # Auto ETL: upsert 代理购电 system op fee into province_sysopfee_monthly
    if is_daili_file(filename):
        try:
            _saved_path = _pending_folders.get(sender_id, (None, None))[0]
            if _saved_path:
                _daili_fp = os.path.join(_saved_path, filename)
            else:
                import tempfile as _tmp
                _tf = _tmp.NamedTemporaryFile(delete=False, suffix=".xlsx")
                _tf.write(file_bytes); _tf.close()
                _daili_fp = _tf.name
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            result = _upsert_daili_file(_daili_fp, pg_url)
            if result["upserted"] > 0:
                feishu.send_text(open_id=sender_id, text=(
                    f"📋 代理购电数据已入库\n"
                    f"更新 {result['upserted']} 条省月数据\n"
                    f"bess-map 系统运行费Tab已自动更新。"
                ))
            else:
                feishu.send_text(open_id=sender_id, text="⚠️ 代理购电入库：未提取到有效数据（可能已是最新或格式不符）")
        except Exception as exc:
            logger.error("Daili ETL failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 代理购电入库失败：{exc}")

    # Spot monthly report (电力现货市场价格与运行月报): KB ingest + DB parse.
    # Must run BEFORE the exchange-report check below — these filenames also
    # match the exchange 月报 keyword regex and were previously misrouted.
    _is_spot_monthly = is_spot_monthly_pdf(filename) and resource_type == "file"
    if _is_spot_monthly:
        try:
            if infer_report_month(filename) is None:
                feishu.send_text(open_id=sender_id, text=(
                    "⚠️ 现货月报文件名需包含年份和月份（如「（2026年6月）」），请重命名后重发。"
                ))
            else:
                api_key = os.environ.get("ANTHROPIC_API_KEY", "")
                # DB parse BEFORE KB ingest: KB synthesis (embeddings) runs heavy in
                # background — if the task OOMs there, the DB write has already landed.
                _sm = ingest_monthly_report(filename, file_bytes, api_key)
                _sm_msg = (
                    f"📊 现货月报已入库（{_sm['month']}）\n"
                    f"{_sm['n_provinces']} 省 + 全国汇总"
                )
                if _sm.get("national_rt_avg") is not None:
                    _sm_msg += f"，全国实时均价 {_sm['national_rt_avg']:.3f} 元/kWh"
                if _sm["warnings"]:
                    _sm_msg += f"\n⚠️ 校验提示：{'；'.join(_sm['warnings'][:3])}"
                feishu.send_text(open_id=sender_id, text=_sm_msg)
                kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="research_report",
                                                   note_origin=_note_origin, sender=sender_id)
                feishu.send_text(open_id=sender_id, text=kb_reply)
        except Exception as exc:
            logger.error("Spot monthly ingest failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 现货月报入库失败：{exc}")

    # Auto ETL: exchange monthly report → shared KB
    _exchange_province = is_exchange_report(filename)
    if _exchange_province and not _is_spot_monthly:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            _emr_province_arg = None if _exchange_province == "__unknown__" else _exchange_province
            _emr = _ingest_exchange_report(
                file_bytes=file_bytes, filename=filename,
                province=_emr_province_arg,
                pg_url=pg_url, anthropic_api_key=api_key,
            )
            if _emr["status"] == "ingested":
                feishu.send_text(open_id=sender_id, text=(
                    f"📋 交易所月报已入库\n"
                    f"省份：{_emr['province']}  期次：{_emr['report_month']}\n"
                    f"已添加到共享知识库，Strategist可检索。"
                ))
            elif _emr["status"] == "duplicate":
                feishu.send_text(open_id=sender_id, text=f"ℹ️ 该月报已在知识库中（{_emr['province']} {_emr['report_month']}）。")
        except Exception as exc:
            logger.error("Exchange report ingest failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 交易所月报入库失败：{exc}")

    # Auto ETL: upsert cap comp / FR market data from cap-comp-related files
    if is_capcomp_file(filename):
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = _capcomp_from_file(filename, file_bytes, api_key, pg_url)
            feishu.send_text(open_id=sender_id, text=_capcomp_fmt(result))
        except Exception as exc:
            logger.error("CapComp file ETL failed: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 容量补偿/调频数据入库失败：{exc}")

    # Spot market PDF: trigger ingestion pipeline
    if is_spot_pdf(filename) and resource_type == "file":
        try:
            logger.info("spot_ingest: triggering pipeline for %s", filename)
            summary = ingest_pdf_bytes(filename, file_bytes)
            if summary["errors"]:
                feishu.send_text(open_id=sender_id, text=f"⚠️ 数据入库部分失败：{summary['errors'][0]}")
            elif summary["dates"]:
                date_str = ", ".join(summary["dates"])
                feishu.send_text(
                    open_id=sender_id,
                    text=f"📊 现货数据已入库：{date_str}，{summary['provinces']} 省，共 {summary['upserted']} 行",
                )
        except Exception as exc:
            logger.error("spot_ingest: pipeline error: %s", exc, exc_info=True)
            feishu.send_text(open_id=sender_id, text=f"⚠️ 现货数据入库失败：{exc}")

    return True


def _handle_telegram_file(
    chat_id: str,
    file_id: str,
    filename: str,
    agent: HermesAgent,
    telegram: TelegramClient,
) -> bool:
    """Download a Telegram file and upload to OneDrive, with spot ingest if applicable."""
    if not agent.onedrive:
        telegram.send_text(chat_id, "OneDrive 未配置，无法保存文件。")
        return False
    telegram.send_typing(chat_id)
    folder = _pending_folders.pop(chat_id, None)
    matched_rule = None
    if folder is None:
        rules = agent.tasks.get_file_rules()
        for rule in rules:
            if rule["pattern"].lower() in filename.lower():
                year = datetime.now().year
                folder = rule["folder_template"].replace("{year}", str(year))
                matched_rule = rule
                break
    if folder is None and is_document_file(filename):
        try:
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            classified = classify_to_market_fundamentals(filename, "", api_key)
            if classified:
                folder = classified
                logger.info("Auto-classified (Telegram) '%s' → '%s'", filename, folder)
        except Exception as exc:
            logger.error("Auto-classify (Telegram) failed: %s", exc)
    if folder is None:
        folder = _BASE_CN_CARD  # default: etrm/bess-platform/data/market-fundamentals
    try:
        file_bytes = telegram.get_file_bytes(file_id)
        if not file_bytes:
            telegram.send_text(chat_id, "文件下载失败。")
            return False
        result = agent.onedrive.upload_file(folder_path=folder, filename=filename, content=file_bytes)
        reply = f"✅ 已保存《{result.get('name')}》到 OneDrive/{folder.strip('/')}"
    except Exception as exc:
        logger.error("Telegram file upload failed: %s", exc)
        telegram.send_text(chat_id, f"上传失败：{exc}")
        return False

    telegram.send_text(chat_id, reply)

    # Capcomp image ingest: KB + province_cap_comp ETL
    if chat_id in _pending_capcomp_ingest:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="other")
            capcomp_result = _capcomp_from_image(file_bytes, filename, api_key, pg_url)
            telegram.send_text(chat_id, kb_reply)
            telegram.send_text(chat_id, _capcomp_fmt(capcomp_result))
        except Exception as exc:
            logger.error("Capcomp image ingest (Telegram) failed: %s", exc, exc_info=True)
            telegram.send_text(chat_id, f"容量补偿数据提取失败：{exc}")
        finally:
            _pending_capcomp_ingest[chat_id] -= 1
            if _pending_capcomp_ingest.get(chat_id, 0) <= 0:
                _pending_capcomp_ingest.pop(chat_id, None)

    # Knowledge base ingestion
    elif chat_id in _pending_kb_ingest:
        category, hint = _pending_kb_ingest.pop(chat_id)
        kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category=category)
        telegram.send_text(chat_id, kb_reply)
    elif matched_rule and matched_rule.get("auto_kb"):
        try:
            kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="research_report")
            telegram.send_text(chat_id, kb_reply)
        except Exception as exc:
            logger.error("Auto KB ingest (Telegram) failed: %s", exc)

    if matched_rule and matched_rule.get("auto_digest"):
        try:
            digest = agent.generate_file_digest(filename, file_bytes)
            telegram.send_text(chat_id, digest)
        except Exception as exc:
            logger.error("Auto digest (Telegram) failed: %s", exc)

    # Auto ETL: upsert capacity data
    _should_etl_tg = (matched_rule and matched_rule.get("auto_etl")) or is_capacity_file(filename)
    _should_etl_tg_ext = (not _should_etl_tg) and is_capacity_file_extended(filename)
    if _should_etl_tg:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = upsert_capacity(file_bytes, filename, pg_url, api_key)
            if result["upserted"] > 0:
                prov_list = "、".join(result["provinces"][:8])
                etl_msg = (
                    f"📊 装机数据已入库（{result['year_month']}）\n"
                    f"更新 {result['upserted']} 个省份：{prov_list}\n"
                    f"bess-map 储能需求Tab已自动更新。"
                )
            else:
                errs = "; ".join(result["errors"][:2])
                etl_msg = f"⚠️ 装机数据入库失败：{errs}"
            telegram.send_text(chat_id, etl_msg)
        except Exception as exc:
            logger.error("Capacity ETL (Telegram) failed: %s", exc, exc_info=True)
    elif _should_etl_tg_ext:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = _capacity_from_file(filename, file_bytes, api_key, pg_url)
            telegram.send_text(chat_id, _capacity_fmt(result))
        except Exception as exc:
            logger.error("Capacity manual ETL (Telegram) failed: %s", exc, exc_info=True)

    # Auto ETL: upsert system operation fee data (Telegram)
    if is_sysopfee_file(filename):
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = upsert_sysopfee(file_bytes, filename, pg_url, api_key)
            if result["upserted"] > 0:
                etl_msg = (
                    f"📊 系统运行费数据已入库\n"
                    f"更新 {result['upserted']} 条省月数据\n"
                    f"bess-map 系统运行费Tab已自动更新。"
                )
            else:
                errs = "; ".join(result["errors"][:2])
                etl_msg = f"⚠️ 系统运行费入库失败：{errs or '无数据提取'}"
            telegram.send_text(chat_id, etl_msg)
        except Exception as exc:
            logger.error("SysOpFee ETL (Telegram) failed: %s", exc, exc_info=True)

    # Auto ETL: upsert 代理购电 system op fee (Telegram)
    if is_daili_file(filename):
        try:
            import tempfile as _tmp
            _tf = _tmp.NamedTemporaryFile(delete=False, suffix=".xlsx")
            _tf.write(file_bytes); _tf.close()
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            result = _upsert_daili_file(_tf.name, pg_url)
            if result["upserted"] > 0:
                telegram.send_text(chat_id, (
                    f"📋 代理购电数据已入库\n"
                    f"更新 {result['upserted']} 条省月数据"
                ))
            else:
                telegram.send_text(chat_id, "⚠️ 代理购电入库：未提取到有效数据")
        except Exception as exc:
            logger.error("Daili ETL (Telegram) failed: %s", exc, exc_info=True)

    # Spot monthly report (电力现货市场价格与运行月报): KB ingest + DB parse (Telegram)
    _is_spot_monthly_tg = is_spot_monthly_pdf(filename)
    if _is_spot_monthly_tg:
        try:
            if infer_report_month(filename) is None:
                telegram.send_text(chat_id,
                    "⚠️ 现货月报文件名需包含年份和月份（如「（2026年6月）」），请重命名后重发。")
            else:
                api_key = os.environ.get("ANTHROPIC_API_KEY", "")
                # DB parse BEFORE KB ingest — same OOM-ordering rationale as Feishu branch.
                _sm_tg = ingest_monthly_report(filename, file_bytes, api_key)
                _sm_tg_msg = (
                    f"📊 现货月报已入库（{_sm_tg['month']}）\n"
                    f"{_sm_tg['n_provinces']} 省 + 全国汇总"
                )
                if _sm_tg.get("national_rt_avg") is not None:
                    _sm_tg_msg += f"，全国实时均价 {_sm_tg['national_rt_avg']:.3f} 元/kWh"
                if _sm_tg["warnings"]:
                    _sm_tg_msg += f"\n⚠️ 校验提示：{'；'.join(_sm_tg['warnings'][:3])}"
                telegram.send_text(chat_id, _sm_tg_msg)
                kb_reply = agent.ingest_file_to_kb(filename, file_bytes, category="research_report")
                telegram.send_text(chat_id, kb_reply)
        except Exception as exc:
            logger.error("Spot monthly ingest (Telegram) failed: %s", exc, exc_info=True)
            telegram.send_text(chat_id, f"⚠️ 现货月报入库失败：{exc}")

    # Auto ETL: exchange monthly report → shared KB (Telegram)
    _exchange_province_tg = is_exchange_report(filename)
    if _exchange_province_tg and not _is_spot_monthly_tg:
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            _emr_tg_prov = None if _exchange_province_tg == "__unknown__" else _exchange_province_tg
            _emr_tg = _ingest_exchange_report(
                file_bytes=file_bytes, filename=filename,
                province=_emr_tg_prov,
                pg_url=pg_url, anthropic_api_key=api_key,
            )
            if _emr_tg["status"] == "ingested":
                telegram.send_text(chat_id, (
                    f"📋 交易所月报已入库\n"
                    f"省份：{_emr_tg['province']}  期次：{_emr_tg['report_month']}\n"
                    f"已添加到共享知识库。"
                ))
            elif _emr_tg["status"] == "duplicate":
                telegram.send_text(chat_id, f"ℹ️ 该月报已在知识库中（{_emr_tg['province']} {_emr_tg['report_month']}）。")
        except Exception as exc:
            logger.error("Exchange report ingest (Telegram) failed: %s", exc, exc_info=True)

    # Auto ETL: upsert cap comp / FR market data (Telegram)
    if is_capcomp_file(filename):
        try:
            pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            api_key = os.environ.get("ANTHROPIC_API_KEY", "")
            result = _capcomp_from_file(filename, file_bytes, api_key, pg_url)
            telegram.send_text(chat_id, _capcomp_fmt(result))
        except Exception as exc:
            logger.error("CapComp file ETL (Telegram) failed: %s", exc, exc_info=True)
            telegram.send_text(chat_id, f"⚠️ 容量补偿/调频数据入库失败：{exc}")

    # Spot market PDF ingest
    if is_spot_pdf(filename):
        try:
            summary = ingest_pdf_bytes(filename, file_bytes)
            if summary["errors"]:
                telegram.send_text(chat_id, f"⚠️ 数据入库部分失败：{summary['errors'][0]}")
            elif summary["dates"]:
                date_str = ", ".join(summary["dates"])
                telegram.send_text(
                    chat_id,
                    f"📊 现货数据已入库：{date_str}，{summary['provinces']} 省，共 {summary['upserted']} 行",
                )
        except Exception as exc:
            logger.error("Telegram spot_ingest error: %s", exc)
            telegram.send_text(chat_id, f"⚠️ 现货数据入库失败：{exc}")

    return True


def _handle_message(
    msg: InboundMessage,
    agent: HermesAgent,
    wecom: Optional[WeComClient],
    feishu: Optional[FeishuClient] = None,
    outlook: Optional[OutlookClient] = None,
    telegram: Optional[TelegramClient] = None,
) -> bool:
    import re as _re
    chat_id = msg.sender_id or ""

    # ── /daf committee command (owner-only; before any agent routing) ─────────
    try:
        from services.hermes.daf_command import try_handle as _daf_try_handle
        if _daf_try_handle(msg, feishu, telegram,
                           os.environ.get("ANTHROPIC_API_KEY", "")):
            return True
    except Exception as _daf_e:
        logger.error("daf command error: %s", _daf_e)

    # ── Clear unlimited pending folder on any text message ───────────────────
    # (unlimited batches set via /save card use count=-1; a new text message ends the batch)
    _fe = _pending_folders.get(chat_id)
    if _fe and _fe[1] == -1:
        _pending_folders.pop(chat_id, None)

    # ── LingFeng password update (intercept before agent routing) ────────────
    # Accepts: "lingfeng password: NEW_PW"  /  "/lingfeng_password NEW_PW"
    #          "lingfeng密码: NEW_PW"        /  "lingfeng pw NEW_PW"
    _lf_pw: str | None = None
    _lf_m = _re.search(
        r'(?:lingfeng|灵峰|凌峰)[\s\S]{0,20}?(?:password|密码|pw)\s*[:\s：]+\s*(\S+)',
        msg.text, _re.I,
    )
    if not _lf_m:
        _lf_m = _re.match(r'/?(?:lingfeng_password|lf_pw)\s+(\S+)', msg.text.strip(), _re.I)
    if _lf_m:
        _lf_pw = _lf_m.group(1).strip()

    if _lf_pw:
        try:
            agent.tasks.set_setting("lingfeng_new_password", _lf_pw)
            logger.info("LingFeng new password stored via Hermes from sender=%s", chat_id)
        except Exception as _e:
            logger.error("Failed to store lingfeng_new_password: %s", _e)
        _lf_reply = (
            "✅ LingFeng新密码已保存。\n"
            "下次定时运行（凌晨4点）将自动恢复采集并补填缺失数据，完成后通知您。\n\n"
            "✅ LingFeng new password saved.\n"
            "Scraping resumes at the next scheduled run (04:00) and will backfill missing data automatically."
        )
        try:
            if msg.source == "feishu" and feishu:
                feishu.send_text(open_id=msg.sender_id, text=_lf_reply)
            elif msg.source == "telegram" and telegram:
                telegram.send_text(chat_id=msg.sender_id, text=_lf_reply)
            elif msg.source == "wecom" and wecom:
                wecom.send_text(user_id=msg.sender_id, text=_lf_reply)
        except Exception as _e:
            logger.error("Failed to reply lingfeng password ack: %s", _e)
        return True

    # ── /backfill-daily — pre-LLM intercept (must be early or MARKET_AGENT catches it) ──
    _bfd_early = _re.match(
        r'^/?backfill[-_]daily(?:\s+(\d{4}-\d{2}-\d{2})(?:\s+(\d{4}-\d{2}-\d{2}))?)?',
        msg.text.strip(), _re.I,
    )
    if _bfd_early:
        import datetime as _dt_early
        _bfd_e_start = _dt_early.date.fromisoformat(_bfd_early.group(1)) if _bfd_early.group(1) else _dt_early.date(2025, 1, 1)
        _bfd_e_end   = _dt_early.date.fromisoformat(_bfd_early.group(2)) if _bfd_early.group(2) else _dt_early.date.today() - _dt_early.timedelta(days=1)

        def _bfd_e_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("backfill-daily reply failed: %s", _e)

        _pg_bfd = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg_bfd:
            _bfd_e_reply("⚠️ 数据库未配置。")
            return True

        _bfd_e_days = (_bfd_e_end - _bfd_e_start).days + 1
        _bfd_e_reply(
            f"⏳ 开始预计算节点PF日度数据 {_bfd_e_start} → {_bfd_e_end}（{_bfd_e_days} 天），稍候…\n"
            f"每天约1秒，共约 {_bfd_e_days} 秒。完成后会通知。"
        )

        def _run_bfd_early():
            import psycopg2 as _pg2_e
            from services.hermes.mengxi_ranking_report import (
                _read_station_master as _rsm_e,
                compute_and_store_nodal_pf_daily as _do_daily_e,
            )
            try:
                plants = _rsm_e(_pg_bfd)
                plant_names = [p["plant_name"] for p in plants]
            except Exception as _e:
                _bfd_e_reply(f"⚠️ 读取电站列表失败：{_e}")
                return

            conn = _pg2_e.connect(_pg_bfd)
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS reports.nodal_pf_daily (
                            data_date   DATE        NOT NULL,
                            plant_name  TEXT        NOT NULL,
                            score_2h    FLOAT,
                            score_4h    FLOAT,
                            computed_at TIMESTAMPTZ DEFAULT NOW(),
                            PRIMARY KEY (data_date, plant_name)
                        )
                    """)
                    cur.execute(
                        "SELECT data_date, COUNT(*) FROM reports.nodal_pf_daily "
                        "WHERE data_date >= %s AND data_date <= %s "
                        "GROUP BY data_date",
                        (_bfd_e_start, _bfd_e_end),
                    )
                    done_counts = {r[0]: r[1] for r in cur.fetchall()}
                conn.commit()
            finally:
                conn.close()

            d = _bfd_e_start
            ok = skipped = errors = 0
            while d <= _bfd_e_end:
                if done_counts.get(d, 0) >= 20:
                    skipped += 1
                    d += _dt_early.timedelta(days=1)
                    continue
                try:
                    n = _do_daily_e(_pg_bfd, d, plant_names, milp_timeout_s=120.0)
                    ok += 1 if n > 0 else 0
                    skipped += 1 if n == 0 else 0
                except Exception as _e:
                    logger.warning("backfill-daily: %s failed: %s", d, _e)
                    errors += 1
                d += _dt_early.timedelta(days=1)

            _bfd_e_reply(
                f"✅ 节点PF日度预计算完成：{ok} 天已写入 / {skipped} 天无数据或已存在 / {errors} 天失败\n"
                f"数据范围：{_bfd_e_start} → {_bfd_e_end}"
            )

        import threading as _threading_bfd
        _threading_bfd.Thread(target=_run_bfd_early, daemon=True).start()
        return True

    # ── "提供源文件 / 原文 / source file" — KB doc lookup by title ───────────────
    # Intercept before LLM so the agent can't fall back to ONEDRIVE_SEARCH.
    # Pattern: "提供源文件：XXX" / "给我看原文：XXX" / "找一下原文 XXX" / "source file: XXX"
    _src_m = _re.search(
        r'(?:提供源文件|给我看原文|新闻源文件|找一下原文|发给我原文|source\s*file)\s*[：:﹕]?\s*(.+)',
        msg.text.strip(), _re.I,
    )
    if _src_m:
        _src_title = _src_m.group(1).strip().rstrip(".pdfPDF").strip()
        _pg_src = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")

        def _src_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("source-file reply failed: %s", _e)

        _pg_src = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _kb_doc = None

        # Step 1: exact / fuzzy title match in spot_knowledge_docs
        if _pg_src:
            try:
                import psycopg2 as _psyco
                # Try progressively shorter keyword windows for a match
                for _kw_len in (40, 20, 10):
                    _kw = "%" + _src_title[:_kw_len] + "%"
                    with _psyco.connect(_pg_src, options="-c statement_timeout=8000") as _kc:
                        with _kc.cursor() as _kcur:
                            _kcur.execute(
                                "SELECT doc_id, title, url, source_name, category "
                                "FROM staging.spot_knowledge_docs "
                                "WHERE title ILIKE %s ORDER BY ingested_at DESC LIMIT 3",
                                (_kw,)
                            )
                            _kb_doc = _kcur.fetchall()
                    if _kb_doc:
                        break
            except Exception as _ke:
                logger.warning("source-file KB title lookup failed: %s", _ke)

        # Step 2: if title lookup missed, search chunk text using keywords from title
        if not _kb_doc and _pg_src:
            try:
                import psycopg2 as _psyco2
                # Extract 2–3 meaningful keywords (≥3 chars, skip stopwords)
                _stopwords = {"的", "了", "和", "与", "及", "对", "在", "从", "到", "中",
                              "年", "月", "日", "版", "pdf", "v1", "v2"}
                _kws = [w for w in _re.findall(r'[\w\u4e00-\u9fff]{2,}', _src_title)
                        if w.lower() not in _stopwords][:3]
                if _kws:
                    with _psyco2.connect(_pg_src, options="-c statement_timeout=10000") as _kc2:
                        with _kc2.cursor() as _kcur2:
                            # Use AND across all keywords for precision
                            _where = " AND ".join(
                                f"c.chunk_text ILIKE %s" for _ in _kws
                            )
                            _params = tuple(f"%{kw}%" for kw in _kws)
                            _kcur2.execute(
                                f"SELECT DISTINCT d.doc_id, d.title, d.url, d.source_name, d.category "
                                f"FROM staging.spot_knowledge_docs d "
                                f"JOIN staging.spot_knowledge_chunks c ON c.doc_id = d.doc_id "
                                f"WHERE {_where} "
                                f"ORDER BY d.doc_id DESC LIMIT 3",
                                _params,
                            )
                            _kb_doc = _kcur2.fetchall()
            except Exception as _ve:
                logger.warning("source-file chunk lookup failed: %s", _ve)

        if _kb_doc:
            _lines = ["📄 知识库中找到以下匹配文档：\n"]
            for _did, _dtitle, _durl, _dsrc, _dcat in _kb_doc:
                _link = f"[{_dtitle}]({_durl})" if _durl else _dtitle
                _lines.append(f"• {_link}\n  来源: {_dsrc or '—'}  分类: {_dcat or '—'}")
            _src_reply("\n".join(_lines))
            return True

        # Nothing in KB — tell the user and stop (don't fall through to OneDrive)
        _src_reply(
            f"⚠️ 知识库中未找到「{_src_title[:50]}」。\n"
            f"该文章可能是微信公众号文章，链接在发布后数小时内失效。\n"
            f"如需保存，请直接发送文章链接，我会将其添加到知识库。"
        )
        return True

    # ── /guide — send full command reference ─────────────────────────────────
    if _re.match(r'^/?(?:guide|命令|指南|commands?|command.list|帮助)$', msg.text.strip(), _re.I):
        _GUIDE = """📖 Hermes Command Reference

━━━━━━━━━━━━━━━━━━━━
🔧 SETTINGS
━━━━━━━━━━━━━━━━━━━━
/menu — show interactive menu (also 菜单)
/model — show / switch chat LLM
  /model claude | gpt | deepseek | auto
/setllm — set LLM for market reports (Feishu card)
/progress — check background job status

━━━━━━━━━━━━━━━━━━━━
💬 NATURAL LANGUAGE (no slash needed)
━━━━━━━━━━━━━━━━━━━━
Ask anything directly:
  江苏有多大储能装机？
  山东昨天现货价格？
  蒙西最新套利空间？
  搜索 储能政策最新动态   ← internet search
  你认为 [question]       ← Bayesian reasoning

━━━━━━━━━━━━━━━━━━━━
📊 REPORTS
━━━━━━━━━━━━━━━━━━━━
/report mengxi — re-send Mengxi BESS daily
/report ranking — re-send province ranking report
/dailyreport (电力日报) — generate market daily
/monthlyreport (电力月报) — generate market monthly
/sendwecom — push last monthly report to WeCom groups
调研报告 — market survey (pick region, Feishu)
资产调研 — asset research (pick region, Feishu)
帮我起草深度报告 — start deep-report drafting mode
取消报告模式 — exit report drafting mode

━━━━━━━━━━━━━━━━━━━━
📁 FILE MANAGEMENT
━━━━━━━━━━━━━━━━━━━━
/save — folder picker for next upload
/save -1 — unlimited mode (all uploads → same folder until next text msg)
/save kb — ingest next uploaded file into KB
Upload any file — auto-routed to KB / capcomp / capacity
提供源文件：[title] — retrieve KB doc by title

━━━━━━━━━━━━━━━━━━━━
🔍 DATA SCREENERS
━━━━━━━━━━━━━━━━━━━━
/capacity — scan KB for 装机容量 files, upsert to DB
/capacity-add 广东 2026-05 储能2000MW 风电5000MW 光伏8000MW
/capacity-add https://example.gov.cn/cap202605.pdf

/capcomp — scan KB for 容量补偿+调频 (~10-15 min)
/capcomp-add 广东 容量补偿 165元/kW 净负荷峰值6小时
/capcomp-add 山东165元/kW 山西160元/kW 甘肃165元/kW  ← multi-province text
/capcomp-add https://example.gov.cn/policy.pdf
帮我存这几张容量补偿截图 — batch OCR mode for screenshots

/sysopfee — scan for 系统运行费 (also 系统运行费)
/daili — scan for 代理购电价格
/news — run news screener (also 新闻)
机制竞价 — upcoming auctions + recent results

/exchange-report — list ingested exchange monthly reports
/exchange-summary — PDF summary of latest exchange metrics
/exchange-summary 2026-05 — specific month

━━━━━━━━━━━━━━━━━━━━
📈 NODAL PRICE BACKFILL
━━━━━━━━━━━━━━━━━━━━
/backfill-annual 2025 — compute annual nodal PF rankings
/backfill-daily — recompute 2025-01-01 → yesterday
/backfill-daily 2026-01-01 — from date → yesterday
/backfill-daily 2026-06-01 2026-07-08 — explicit range
/scrape-nodal — scrape yesterday's nodal prices
/scrape-nodal 2026-07-04 — specific date
/scrape-nodal 2026-07-01 2026-07-04 — date range

━━━━━━━━━━━━━━━━━━━━
🌐 LINGFENG (29-province prices)
━━━━━━━━━━━━━━━━━━━━
lingfeng run — collect today's data (/lf_run)
/lf_run 2026-05-01 — backfill from date
/lf_run 2026-05-01:2026-07-09 — explicit range
lingfeng password: NEW_PW — update login password

━━━━━━━━━━━━━━━━━━━━
⏰ AUTO SCHEDULE (Beijing time)
━━━━━━━━━━━━━━━━━━━━
08:35 — morning briefing (weather + news + market)
14:00 — news screener
Daily — Mengxi BESS daily report
Daily — Province BESS ranking report"""

        def _guide_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _ge:
                logger.error("/guide reply failed: %s", _ge)

        _guide_reply(_GUIDE)
        return True

    # ── /progress — show status of long-running background jobs ─────────────────
    if _re.match(r'^/?progress$', msg.text.strip(), _re.I):
        import datetime as _pdt

        def _fmt_job(name: str, j: dict) -> str:
            icon = "🔄" if j["status"] == "running" else ("✅" if j["status"] == "done" else "❌")
            line = f"{icon} {j['label']}"
            if j["total"]:
                pct = int(100 * j["done"] / j["total"]) if j["total"] else 0
                line += f"\n   进度: {j['done']}/{j['total']} ({pct}%)"
            if j["current"]:
                line += f"  当前: {j['current']}"
            if j["started_at"]:
                line += f"\n   开始: {j['started_at']}"
            if j["finished_at"]:
                line += f"  完成: {j['finished_at']}"
            if j["note"]:
                line += f"\n   {j['note']}"
            return line

        _pg_p = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _lines: list[str] = [f"📊 Job Progress  [{_pdt.datetime.now().strftime('%H:%M')}]", ""]

        # In-process jobs
        with _JOB_LOCK:
            _snapshot = dict(_JOB_REGISTRY)
        if _snapshot:
            for _jname, _jstate in _snapshot.items():
                _lines.append(_fmt_job(_jname, _jstate))
        else:
            _lines.append("（没有已知的进行中或最近完成的任务）")

        # capcomp screener (has its own module-level status)
        try:
            _cs = _get_capcomp_status()
            if _cs.get("running") or _cs.get("finished_at"):
                _cs_icon = "🔄" if _cs["running"] else "✅"
                _cs_total = _cs.get("provinces_total", 32)
                _cs_done = _cs.get("provinces_done", 0)
                _cs_pct = int(100 * _cs_done / _cs_total) if _cs_total else 0
                _cs_line = f"{_cs_icon} capcomp 容量补偿扫描\n   {_cs_done}/{_cs_total} 省 ({_cs_pct}%)  ·  cap_comp: {_cs.get('cap_comp_found', 0)}条  FR: {_cs.get('fr_found', 0)}条"
                if _cs.get("current_province"):
                    _cs_line += f"  当前: {_cs['current_province']}"
                if _cs.get("finished_at"):
                    _cs_line += f"\n   完成: {_cs['finished_at'][:16]}"
                _lines.append(_cs_line)
        except Exception:
            pass

        # LingFeng (external process — status via DB)
        if _pg_p:
            try:
                _lf_trigger  = agent.tasks.get_setting("lingfeng_trigger_run") or ""
                _lf_started  = agent.tasks.get_setting("lingfeng_last_started") or ""
                _lf_done     = agent.tasks.get_setting("lingfeng_last_completed") or ""
                _lf_halt     = agent.tasks.get_setting("lingfeng_halt_date") or ""
                if _lf_halt:
                    _lines.append(f"🔴 LingFeng\n   账号锁定自 {_lf_halt}  发送新密码恢复")
                elif _lf_trigger:
                    _lines.append(f"⏳ LingFeng\n   已触发，等待调度器执行（≤15分钟）: {_lf_trigger}")
                    if _lf_started:
                        _lines.append(f"   上次开始: {_lf_started[:40]}")
                elif _lf_started:
                    _lf_icon = "✅" if _lf_done else "🔄"
                    _lines.append(f"{_lf_icon} LingFeng\n   上次开始: {_lf_started[:40]}")
                    if _lf_done:
                        _lines.append(f"   上次完成: {_lf_done[:40]}")
            except Exception:
                pass

        _progress_text = "\n".join(_lines)
        def _prog_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _pe:
                logger.error("progress reply failed: %s", _pe)
        _prog_reply(_progress_text)
        return True

    # ── LingFeng manual backfill trigger ──────────────────────────────────────
    # Accepts: "lingfeng run"  /  "lingfeng backfill"  /  "lingfeng补填"
    #          "lingfeng backfill 2026-01-01"  /  "lingfeng backfill 2026-01-01 to 2026-01-31"
    #          "/lf_run"  /  "/lf_run 2026-01-01"  /  "/lf_run 2026-01-01:2026-01-31"
    _lf_run_m = _re.search(
        r'(?:lingfeng|灵峰|凌峰)[\s\S]{0,10}?(?:run|backfill|补填|补数|跑一下|执行)',
        msg.text, _re.I,
    )
    if not _lf_run_m:
        _lf_run_m = _re.match(r'/?lf_run\b', msg.text.strip(), _re.I)
    if _lf_run_m:
        # Extract optional date range from anywhere in the message
        _dates = _re.findall(r'\d{4}-\d{2}-\d{2}', msg.text)
        if len(_dates) >= 2:
            _trigger_val = f"{_dates[0]}:{_dates[1]}"
            _date_desc = f"{_dates[0]} → {_dates[1]}"
        elif len(_dates) == 1:
            _trigger_val = _dates[0]
            _date_desc = f"{_dates[0]} → yesterday"
        else:
            _trigger_val = "auto"
            _date_desc = "last 7 days"
        try:
            agent.tasks.set_setting("lingfeng_trigger_run", _trigger_val)
            logger.info("LingFeng run triggered via Hermes: %s from sender=%s", _trigger_val, chat_id)
        except Exception as _e:
            logger.error("Failed to store lingfeng_trigger_run: %s", _e)
        _run_reply = (
            f"⏳ LingFeng补填已触发（{_date_desc}）。\n"
            f"将在15分钟内开始运行，完成后通知您。\n\n"
            f"⏳ LingFeng backfill triggered ({_date_desc}).\n"
            f"Will start within 15 minutes. You'll be notified on completion."
        )
        try:
            if msg.source == "feishu" and feishu:
                feishu.send_text(open_id=msg.sender_id, text=_run_reply)
            elif msg.source == "telegram" and telegram:
                telegram.send_text(chat_id=msg.sender_id, text=_run_reply)
            elif msg.source == "wecom" and wecom:
                wecom.send_text(user_id=msg.sender_id, text=_run_reply)
        except Exception as _e:
            logger.error("Failed to reply lingfeng run ack: %s", _e)
        return True
    # ── /news command — manually trigger news screener ───────────────────────
    if _re.match(r'^/?(?:news|新闻|资讯|news.screener)$', msg.text.strip(), _re.I):
        def _news_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("news reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _news_reply("⚠️ 数据库未配置，无法运行新闻筛查。")
            return True
        _news_reply("⏳ 正在运行新闻筛查，稍候…")

        def _run_news():
            try:
                _screen_news_sources(
                    pg_url=_pg,
                    api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual news screener failed: %s", _e)
                _news_reply(f"⚠️ 新闻筛查失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_news, daemon=True).start()
        return True

    # ── /capacity command — manually trigger installed capacity screener ────
    if _re.match(r'^/?(?:capacity|装机|装机容量|capacity.scan)$', msg.text.strip(), _re.I):
        def _cap_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("capacity reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _cap_reply("⚠️ 数据库未配置，无法运行装机容量扫描。")
            return True
        _cap_reply("⏳ 正在扫描各省储能装机容量，稍候…")

        def _run_capacity():
            try:
                _screen_capacity(
                    pg_url=_pg,
                    api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual capacity screener failed: %s", _e)
                _cap_reply(f"⚠️ 装机容量扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_capacity, daemon=True).start()
        return True

    # ── /sysopfee command — manually trigger system operation fee screener ──
    if _re.match(r'^/?(?:sysopfee|系统运行费|运行费|sysopfee.scan)$', msg.text.strip(), _re.I):
        def _sof_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("sysopfee reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _sof_reply("⚠️ 数据库未配置，无法运行系统运行费扫描。")
            return True
        _sof_reply("⏳ 正在扫描各省系统运行费数据，稍候…")

        def _run_sysopfee():
            try:
                _screen_sysopfee(
                    pg_url=_pg,
                    api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual sysopfee screener failed: %s", _e)
                _sof_reply(f"⚠️ 系统运行费扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_sysopfee, daemon=True).start()
        return True

    # ── /exchange-report command — list ingested exchange monthly reports ────
    if _re.match(r'^/?(?:exchange[-_]?report|交易所月报|月报列表|exchange\.report)$', msg.text.strip(), _re.I):
        def _emr_cmd_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("exchange-report reply failed: %s", _e)

        try:
            from services.exchange_reports.ingestor import list_reports as _list_emr
            _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
            _emr_list = _list_emr(pg_url=_pg)
            if not _emr_list:
                _emr_cmd_reply("📋 知识库中暂无交易所月报。\n\n通过Feishu/Telegram发送月报PDF/DOCX文件即可自动入库。")
            else:
                # Group by province
                from collections import defaultdict as _dd
                _by_prov: dict = _dd(list)
                for _r in _emr_list:
                    _by_prov[_r["province"]].append(_r["report_month"])
                lines = ["📋 已入库交易所月报：\n"]
                for _prov, _months in sorted(_by_prov.items()):
                    _month_strs = sorted([str(m)[:7] for m in _months], reverse=True)
                    lines.append(f"• {_prov}：{', '.join(_month_strs[:6])}")
                lines.append(f"\n共 {len(_emr_list)} 份报告，可通过Strategist或MARKET_AGENT(spot)检索。")
                _emr_cmd_reply("\n".join(lines))
        except Exception as _e:
            logger.error("/exchange-report command failed: %s", _e)
            _emr_cmd_reply(f"⚠️ 获取月报列表失败：{_e}")
        return True

    # ── /exchange-summary — send PDF summary of exchange monthly metrics ─────
    _emr_summary_match = _re.match(
        r'^/?(?:exchange[-_]?summary|月报汇总|月报数据|交易所汇总|交易月报汇总)(?:\s+(\d{4})[年-](\d{1,2})月?)?$',
        msg.text.strip(), _re.I,
    )
    if _emr_summary_match:
        def _ems_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("exchange-summary reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _ems_reply("⚠️ 数据库未配置。")
            return True

        try:
            from services.exchange_reports.metrics_extractor import get_metrics_table, get_available_months
            from services.exchange_reports.summary_pdf import build_summary_pdf

            # Parse optional year/month from command
            _ems_year = int(_emr_summary_match.group(1)) if _emr_summary_match.group(1) else None
            _ems_month = int(_emr_summary_match.group(2)) if _emr_summary_match.group(2) else None

            _ems_rows = get_metrics_table(year=_ems_year, month=_ems_month, pg_url=_pg)
            if not _ems_rows:
                _avail = get_available_months(pg_url=_pg)
                if _avail:
                    _ems_reply(f"⚠️ 未找到月报数据。\n可用月份：{', '.join(_avail[:6])}")
                else:
                    _ems_reply("⚠️ 知识库暂无交易所月报数据，请先上传月报文件。")
                return True

            # Determine month label
            _ems_months_in_data = sorted({str(r["report_month"])[:7] for r in _ems_rows}, reverse=True)
            _ems_label = (
                f"{_ems_year}年{_ems_month}月" if _ems_month
                else f"{_ems_months_in_data[0]}（最新）"
            )
            _ems_reply(f"⏳ 正在生成 {_ems_label} 各省月报汇总PDF，稍候…")

            _ems_pdf = build_summary_pdf(_ems_rows, month_label=_ems_label)

            _ems_fname = f"交易所月报汇总_{_ems_label.replace('年', '-').replace('月', '')}.pdf"
            if msg.source == "feishu" and feishu:
                _ems_fkey = feishu.upload_file(_ems_pdf, _ems_fname, "stream")
                feishu.send_file(open_id=msg.sender_id, file_key=_ems_fkey, file_type="pdf")
            elif msg.source == "telegram" and telegram:
                telegram.send_document(chat_id=msg.sender_id, document=_ems_pdf, filename=_ems_fname)
        except Exception as _e:
            logger.error("/exchange-summary failed: %s", _e, exc_info=True)
            _ems_reply(f"⚠️ 月报汇总PDF生成失败：{_e}")
        return True

    # ── /daili command — manually trigger 代理购电 screener ─────────────────
    if _re.match(r'^/?(?:daili|代理购电|购电信息|daili.scan)$', msg.text.strip(), _re.I):
        def _dai_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("daili reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _dai_reply("⚠️ 数据库未配置，无法运行代理购电扫描。")
            return True
        _dai_reply("⏳ 正在扫描各省代理购电价格信息，稍候…")

        def _run_daili():
            try:
                _screen_daili(
                    pg_url=_pg,
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual daili screener failed: %s", _e)
                _dai_reply(f"⚠️ 代理购电扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_daili, daemon=True).start()
        return True

    # ── /backfill-annual — pre-compute annual nodal PF ranks ─────────────────
    # Usage: /backfill-annual 2025
    _bfa_m = _re.match(r'^/?backfill[-_]annual(?:\s+(\d{4}))?$', msg.text.strip(), _re.I)
    if _bfa_m:
        import datetime as _dt
        _year = int(_bfa_m.group(1)) if _bfa_m.group(1) else _dt.date.today().year - 1

        def _bfa_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("backfill-annual reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _bfa_reply("⚠️ 数据库未配置。")
            return True
        _bfa_reply(f"⏳ 开始计算 {_year} 年节点PF排名（约30分钟），稍候…\n发送 /progress 查看进度。")

        def _run_bfa():
            _job_start("backfill-annual", f"{_year} 年节点PF排名")
            try:
                from services.hermes.mengxi_ranking_report import (
                    _read_station_master,
                    compute_and_store_nodal_pf_annual as _do_annual,
                )
                plants = _read_station_master(_pg)
                plant_names = [p["plant_name"] for p in plants]
                _job_update("backfill-annual", 0, len(plant_names))

                def _cb(done: int, total: int, plant_name: str) -> None:
                    _job_update("backfill-annual", done, total, plant_name)

                _do_annual(_pg, _year, plant_names, progress_cb=_cb)
                _job_finish("backfill-annual", success=True,
                            note=f"{len(plant_names)} plants → reports.nodal_pf_annual")
                _bfa_reply(f"✅ {_year} 年节点PF排名已计算完成，存入 reports.nodal_pf_annual。")
            except Exception as _e:
                logger.error("backfill-annual failed: %s", _e)
                _job_finish("backfill-annual", success=False, note=str(_e))
                _bfa_reply(f"⚠️ 计算失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_bfa, daemon=True).start()
        return True

    # ── /backfill-daily — pre-compute nodal PF scores for a date range ───────
    # Usage: /backfill-daily                          → 2025-01-01 to yesterday
    #        /backfill-daily 2026-01-01               → given start to yesterday
    #        /backfill-daily 2025-06-01 2026-07-08    → explicit range
    _bfd_m = _re.match(
        r'^/?backfill[-_]daily(?:\s+(\d{4}-\d{2}-\d{2})(?:\s+(\d{4}-\d{2}-\d{2}))?)?$',
        msg.text.strip(), _re.I,
    )
    if _bfd_m:
        import datetime as _dt

        _bfd_start = _dt.date.fromisoformat(_bfd_m.group(1)) if _bfd_m.group(1) else _dt.date(2025, 1, 1)
        _bfd_end   = _dt.date.fromisoformat(_bfd_m.group(2)) if _bfd_m.group(2) else _dt.date.today() - _dt.timedelta(days=1)

        def _bfd_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("backfill-daily reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        if not _pg:
            _bfd_reply("⚠️ 数据库未配置。")
            return True

        _bfd_days = (_bfd_end - _bfd_start).days + 1
        _bfd_reply(
            f"⏳ 开始预计算节点PF日度数据 {_bfd_start} → {_bfd_end}（{_bfd_days} 天），稍候…\n"
            f"每天约1秒，共约 {_bfd_days} 秒。完成后会通知。"
        )

        def _run_bfd():
            import psycopg2 as _pg2
            from services.hermes.mengxi_ranking_report import (
                _read_station_master,
                compute_and_store_nodal_pf_daily as _do_daily,
            )
            try:
                plants = _read_station_master(_pg)
                plant_names = [p["plant_name"] for p in plants]
            except Exception as _e:
                _bfd_reply(f"⚠️ 读取电站列表失败：{_e}")
                return

            # Ensure table exists and load already-done dates
            conn = _pg2.connect(_pg)
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS reports.nodal_pf_daily (
                            data_date   DATE        NOT NULL,
                            plant_name  TEXT        NOT NULL,
                            score_2h    FLOAT,
                            score_4h    FLOAT,
                            computed_at TIMESTAMPTZ DEFAULT NOW(),
                            PRIMARY KEY (data_date, plant_name)
                        )
                    """)
                    cur.execute(
                        "SELECT data_date, COUNT(*) FROM reports.nodal_pf_daily "
                        "WHERE data_date >= %s AND data_date <= %s "
                        "GROUP BY data_date",
                        (_bfd_start, _bfd_end),
                    )
                    done_counts = {r[0]: r[1] for r in cur.fetchall()}
                conn.commit()
            finally:
                conn.close()

            d = _bfd_start
            ok = skipped = errors = 0
            while d <= _bfd_end:
                if done_counts.get(d, 0) >= 20:
                    skipped += 1
                    d += _dt.timedelta(days=1)
                    continue
                try:
                    n = _do_daily(_pg, d, plant_names, milp_timeout_s=120.0)
                    if n > 0:
                        ok += 1
                    else:
                        skipped += 1
                except Exception as _e:
                    logger.warning("backfill-daily: %s failed: %s", d, _e)
                    errors += 1
                d += _dt.timedelta(days=1)

            _bfd_reply(
                f"✅ 节点PF日度预计算完成：{ok} 天已写入 / {skipped} 天无数据或已存在 / {errors} 天失败\n"
                f"数据范围：{_bfd_start} → {_bfd_end}"
            )

        import threading as _threading
        _threading.Thread(target=_run_bfd, daemon=True).start()
        return True

    # ── /scrape-nodal — manually trigger provincial nodal price scrape ────────
    # Usage:  /scrape-nodal               → yesterday
    #         /scrape-nodal 2026-07-04    → specific date
    #         /scrape-nodal 2026-07-01 2026-07-04  → date range
    _sn_m = _re.match(
        r'^/?scrape[-_]nodal(?:\s+(\d{4}-\d{2}-\d{2})(?:\s+(\d{4}-\d{2}-\d{2}))?)?$',
        msg.text.strip(), _re.I,
    )
    if _sn_m:
        def _sn_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _sn_e:
                logger.error("scrape-nodal reply failed: %s", _sn_e)

        _sn_api_key = os.environ.get("FENGXING_API_KEY", "")
        if not _sn_api_key:
            _sn_reply("⚠️ FENGXING_API_KEY 未配置，无法抓取节点电价。")
            return True
        if not agent.onedrive:
            _sn_reply("⚠️ OneDrive 未连接，无法保存文件。")
            return True

        import datetime as _sn_dt
        _sn_pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")

        if _sn_m.group(1):
            _sn_start = _sn_dt.date.fromisoformat(_sn_m.group(1))
            _sn_end   = _sn_dt.date.fromisoformat(_sn_m.group(2)) if _sn_m.group(2) else _sn_start
        else:
            _sn_start = _sn_end = _sn_dt.date.today() - _sn_dt.timedelta(days=1)

        _sn_days = (_sn_end - _sn_start).days + 1
        _sn_reply(f"⏳ 开始抓取 {_sn_start} → {_sn_end}（{_sn_days} 天）各省节点电价…")

        def _run_sn():
            try:
                all_results = []
                _d = _sn_start
                while _d <= _sn_end:
                    day_results = _scrape_nodal_date(
                        _d, agent.onedrive, _sn_api_key, pg_url=_sn_pg or None
                    )
                    all_results.extend(day_results)
                    _d += _sn_dt.timedelta(days=1)
                _sn_reply(_nodal_summary(all_results))
            except Exception as _sn_exc:
                logger.error("scrape-nodal failed: %s", _sn_exc)
                _sn_reply(f"⚠️ 抓取失败：{_sn_exc}")

        import threading as _sn_threading
        _sn_threading.Thread(target=_run_sn, daemon=True).start()
        return True

    # ── /capcomp command — manually trigger 容量补偿+调频 screener ──────────
    if _re.match(r'^/?(?:capcomp|容量补偿|调频市场|cap.comp)$', msg.text.strip(), _re.I):
        def _cap_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("capcomp reply send failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _pg:
            _cap_reply("⚠️ 数据库未配置，无法运行容量补偿扫描。")
            return True
        if not _api_key:
            _cap_reply("⚠️ API密钥未配置，无法运行容量补偿扫描。")
            return True
        _cap_reply("⏳ 正在搜索各省容量补偿和调频市场数据（约10-15分钟），稍候…")

        def _run_capcomp():
            try:
                _screen_capcomp(
                    pg_url=_pg,
                    api_key=_api_key,
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual capcomp screener failed: %s", _e)
                _cap_reply(f"⚠️ 容量补偿扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_capcomp, daemon=True).start()
        return True

    # ── /fuelfleet command — manually trigger 燃料+装机 screener ─────────────
    if _re.match(r'^/?(?:fuelfleet|燃料扫描)$', msg.text.strip(), _re.I):
        def _ff_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("fuelfleet reply send failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _pg:
            _ff_reply("⚠️ 数据库未配置，无法运行燃料装机扫描。")
            return True
        if not _api_key:
            _ff_reply("⚠️ API密钥未配置，无法运行燃料装机扫描。")
            return True
        _ff_reply("⛽ 正在扫描燃料与装机数据…")

        def _run_fuelfleet():
            try:
                _screen_fuel_fleet(
                    pg_url=_pg,
                    api_key=_api_key,
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual fuel/fleet screener failed: %s", _e)
                _ff_reply(f"⚠️ 燃料装机扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_fuelfleet, daemon=True).start()
        return True

    # ── /frrev command — manually trigger 调频收入 screener ───────────────────
    if _re.match(r'^/?(?:frrev|调频扫描)$', msg.text.strip(), _re.I):
        def _fr_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("frrev reply send failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _pg or not _api_key:
            _fr_reply("⚠️ 数据库或API密钥未配置，无法运行调频收入扫描。")
            return True
        _fr_reply("🔋 正在扫描储能调频收入…")

        def _run_frrev():
            try:
                from services.hermes.ancillary_screener import screen_ancillary_revenue
                screen_ancillary_revenue(
                    pg_url=_pg,
                    api_key=_api_key,
                    feishu=feishu,
                    owner_open_id=os.environ.get("FEISHU_OWNER_OPEN_ID", msg.sender_id),
                )
            except Exception as _e:
                logger.error("Manual ancillary screener failed: %s", _e)
                _fr_reply(f"⚠️ 调频收入扫描失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_frrev, daemon=True).start()
        return True

    # ── /datacheck / /巡视 command — trigger data patrol ─────────────────────
    if _re.match(r'^/?(?:datacheck|巡视)$', msg.text.strip(), _re.I):
        pg_url = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if msg.source == "feishu" and feishu:
            feishu.send_text(open_id=msg.sender_id, text="📡 正在巡视数据源，约15秒…")
        def _run():
            _run_patrol(
                pg_url=pg_url,
                feishu=feishu,
                owner_open_id=msg.sender_id,
                api_key=api_key,
            )
        import threading as _t
        _t.Thread(target=_run, daemon=True).start()
        return True

    # ── /capcomp-add — manual cap comp / FR data entry (text or URL) ────────
    # Usage: /capcomp-add 广东 容量补偿 165元/kW 净负荷6小时
    #        /capcomp-add https://example.com/policy.pdf
    _cadd_m = _re.match(r'^/?capcomp[-_](?:add|update|手动|更新|录入)\s+(.*)', msg.text.strip(), _re.I | _re.DOTALL)
    if _cadd_m:
        _payload = _cadd_m.group(1).strip()

        def _cadd_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("capcomp-add reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _pg or not _api_key:
            _cadd_reply("⚠️ 数据库或API密钥未配置。")
            return True

        _cadd_reply("⏳ 正在提取容量补偿/调频数据，请稍候…")

        def _run_cadd():
            try:
                # Detect if payload is a URL
                if _re.match(r'https?://', _payload):
                    res = _capcomp_from_url(_payload, _api_key, _pg)
                else:
                    res = _capcomp_from_text(_payload, _api_key, _pg)
                _cadd_reply(_capcomp_fmt(res))
            except Exception as _e:
                logger.error("capcomp-add failed: %s", _e)
                _cadd_reply(f"⚠️ 入库失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_cadd, daemon=True).start()
        return True

    # ── /capacity-add — manual province capacity data entry (text or URL) ───
    # Usage: /capacity-add 广东 2026-05 储能2000MW 风电5000MW 光伏8000MW
    #        /capacity-add https://example.com/installed_capacity_202605.pdf
    _capadd_m = _re.match(
        r'^/?(?:capacity[-_](?:add|update|手动|更新|录入)|装机[-_]?(?:录入|手动|更新)|capacity(?=\s+\S))\s+(.*)',
        msg.text.strip(), _re.I | _re.DOTALL,
    )
    if _capadd_m:
        _payload = _capadd_m.group(1).strip()

        def _capadd_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("capacity-add reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _api_key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not _pg or not _api_key:
            _capadd_reply("⚠️ 数据库或API密钥未配置。")
            return True

        _capadd_reply("⏳ 正在提取装机容量数据，请稍候…")

        def _run_capadd():
            try:
                if _re.match(r'https?://', _payload):
                    res = _capacity_from_url(_payload, _api_key, _pg)
                else:
                    res = _capacity_from_text(_payload, _api_key, _pg)
                _capadd_reply(_capacity_fmt(res))
            except Exception as _e:
                logger.error("capacity-add failed: %s", _e)
                _capadd_reply(f"⚠️ 入库失败：{_e}")

        import threading as _threading
        _threading.Thread(target=_run_capadd, daemon=True).start()
        return True

    # ── /report command — manually trigger a scheduled report ───────────────
    # Accepts: "/report mengxi"  /  "/报告 蒙西"  /  "resend mengxi report"  /  "蒙西储能日报"
    _report_m = _re.match(r'^/?report(?:\s+(mengxi|蒙西|ranking))?$', msg.text.strip(), _re.I)
    if not _report_m:
        _report_m = _re.search(r'resend.{0,10}(mengxi|蒙西|ranking).{0,10}report', msg.text.strip(), _re.I)
    if not _report_m:
        _report_m = _re.match(r'^蒙西储能日报$', msg.text.strip()) or (msg.text.strip() == "蒙西储能日报")
    if _report_m:
        def _send_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("report reply send failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
        if not _pg:
            _send_reply("⚠️ 数据库未配置，无法生成报告。")
            return True
        _send_reply("⏳ 正在生成蒙西BESS排名日报，稍候…")

        _wecom_uid = msg.sender_id if msg.source == "wecom" else None
        def _run_mengxi_report():
            try:
                _send_mengxi_ranking(feishu=feishu, owner_open_id=_oid, pg_url=_pg,
                                     onedrive_client=agent.onedrive,
                                     wecom_webhook_url=os.environ.get("WECOM_RANKING_WEBHOOK_URL") or None,
                                     wecom_client=wecom if _wecom_uid else None,
                                     wecom_direct_uid=_wecom_uid)
                _send_reply("✅ 蒙西BESS排名日报已生成并发送")
            except Exception as _e:
                logger.error("Manual mengxi report failed: %s", _e)
                _send_reply(f"⚠️ 报告生成失败：{_e}")

        import threading
        threading.Thread(target=_run_mengxi_report, daemon=True).start()
        return True

    # ── LLM provider selection ─────────────────────────────────────────────────
    # /setllm  → shows a card with provider choices
    if _re.match(r'^/?setllm$', msg.text.strip(), _re.I) and msg.source == "feishu" and feishu:
        def _btn_llm(label: str, provider: str) -> dict:
            return {"tag": "button", "text": {"tag": "plain_text", "content": label},
                    "type": "default",
                    "value": {"act": "set_llm", "provider": provider}}
        _pg_llm = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _cur_provider = "auto"
        if _pg_llm:
            try:
                import psycopg2 as _pg2_llm
                _conn_llm = _pg2_llm.connect(_pg_llm, options="-c statement_timeout=3000")
                with _conn_llm.cursor() as _cur_llm:
                    _cur_llm.execute("SELECT value FROM hermes_settings WHERE key = 'report_llm'")
                    _row_llm = _cur_llm.fetchone()
                    _cur_provider = (_row_llm[0] or "auto") if _row_llm else "auto"
                _conn_llm.close()
            except Exception:
                pass
        _provider_labels = {"auto": "🔄 自动 (Auto)", "claude": "🤖 Claude", "azure": "☁️ Azure GPT-4o", "deepseek": "🐋 DeepSeek"}
        _cur_label = _provider_labels.get(_cur_provider, _cur_provider)
        feishu.send_card(open_id=msg.sender_id, card={
            "config": {"wide_screen_mode": True},
            "header": {"title": {"tag": "plain_text", "content": "🧠 选择报告生成模型"}, "template": "blue"},
            "elements": [
                {"tag": "markdown", "content": f"当前设置：**{_cur_label}**\n\n自动模式依次尝试：Claude → Azure GPT-4o → DeepSeek"},
                {"tag": "hr"},
                {"tag": "action", "actions": [
                    _btn_llm("🔄 自动 (Auto)", "auto"),
                    _btn_llm("🤖 Claude", "claude"),
                    _btn_llm("☁️ Azure GPT-4o", "azure"),
                    _btn_llm("🐋 DeepSeek", "deepseek"),
                ]},
            ],
        })
        return True

    # ── Market report commands ─────────────────────────────────────────────────
    # Accepts: "/dailyreport"  "/日报"  "电力日报"  "market daily report"
    #          "/monthlyreport"  "/月报"  "电力月报"  "market monthly report"
    _txt_s = msg.text.strip()
    _is_daily_report = bool(
        _re.match(r'^/?(?:daily[-_]?report|电力日报|市场日报|power\s*daily)$', _txt_s, _re.I)
    )
    _is_monthly_report = bool(
        _re.match(r'^/?(?:monthly[-_]?report|电力月报|市场月报|power\s*monthly)$', _txt_s, _re.I)
    )
    if _is_daily_report or _is_monthly_report:
        def _mr_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("market report reply failed: %s", _e)

        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")
        _oid = os.environ.get("FEISHU_OWNER_OPEN_ID", "")
        if not _pg:
            _mr_reply("⚠️ 数据库未配置，无法生成报告。")
            return True

        if _is_daily_report:
            _mr_reply("⏳ 正在生成电力市场日报 PDF，稍候约1-2分钟…")
            def _run_daily():
                try:
                    _send_daily_report(pg_url=_pg, api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                                       feishu=feishu, owner_open_id=_oid)
                except Exception as _e:
                    logger.error("Manual daily report failed: %s", _e)
                    _mr_reply(f"⚠️ 日报生成失败：{_e}")
            import threading
            threading.Thread(target=_run_daily, daemon=True).start()
        else:
            _mr_reply("⏳ 正在生成电力市场月报 PDF，稍候约2-3分钟…")
            def _run_monthly():
                try:
                    _send_monthly_report(pg_url=_pg, api_key=os.environ.get("ANTHROPIC_API_KEY", ""),
                                         feishu=feishu, owner_open_id=_oid)
                except Exception as _e:
                    logger.error("Manual monthly report failed: %s", _e)
                    _mr_reply(f"⚠️ 月报生成失败：{_e}")
            import threading
            threading.Thread(target=_run_monthly, daemon=True).start()
        return True

    # ── /sendwecom — send cached monthly report to WeCom webhooks ─────────────
    if _re.match(r'^/?sendwecom$', msg.text.strip(), _re.I) and msg.source == "feishu" and feishu:
        def _do_sendwecom():
            from services.hermes.market_report import _monthly_pdf_cache, send_monthly_report_to_wecom
            if not _monthly_pdf_cache:
                feishu.send_text(open_id=msg.sender_id, text="⚠️ 无缓存月报，请先生成月报（发送「电力月报」）。")
                return
            yr, mon = max(_monthly_pdf_cache.keys())
            _wecom_urls_sw = [
                w.strip()
                for w in os.environ.get("WECOM_MONTHLY_REPORT_WEBHOOKS", "").split(",")
                if w.strip()
            ]
            if not _wecom_urls_sw:
                feishu.send_text(open_id=msg.sender_id, text="⚠️ 未配置企微Webhook。")
                return
            feishu.send_text(open_id=msg.sender_id, text=f"⏳ 正在发送{yr}年{mon}月月报到企微群…")
            try:
                send_monthly_report_to_wecom(yr, mon, _wecom_urls_sw)
                feishu.send_text(open_id=msg.sender_id, text=f"✅ {yr}年{mon}月月报已发送到 {len(_wecom_urls_sw)} 个企微群。")
            except Exception as _e:
                logger.error("sendwecom failed: %s", _e)
                feishu.send_text(open_id=msg.sender_id, text=f"⚠️ 企微发送失败：{_e}")
        import threading
        threading.Thread(target=_do_sendwecom, daemon=True).start()
        return True

    # ── Survey mode — 调研报告 / 资产调研 ────────────────────────────────────
    _txt = msg.text.strip()

    # LLM selector card (formerly "市场调研" shortcut button)
    if _txt in ("LLM选择", "llm选择", "模型选择", "市场调研") and msg.source == "feishu" and feishu:
        try:
            _cur = agent.get_model_pref(msg.sender_id)
            _avail = agent.available_models() + ["auto"]
            feishu.send_card(open_id=msg.sender_id, card=_build_llm_selector_card(_cur, _avail))
        except Exception as _se:
            logger.error("llm selector card failed: %s", _se)
        return True

    # Show region picker card for 调研报告
    if _txt in ("调研报告",) and msg.source == "feishu" and feishu:
        try:
            feishu.send_card(open_id=msg.sender_id, card=_build_survey_card("report"))
        except Exception as _se:
            logger.error("survey report card failed: %s", _se)
        return True

    if _txt in ("资产调研",) and msg.source == "feishu" and feishu:
        try:
            feishu.send_card(open_id=msg.sender_id, card=_build_survey_card("asset"))
        except Exception as _se:
            logger.error("survey asset card failed: %s", _se)
        return True

    # Cancel report session mode
    if _re.match(r'^取消报告模式$|^cancel report$|^退出报告模式$', _txt, _re.I) and msg.sender_id in _report_sessions:
        _report_sessions.pop(msg.sender_id, None)
        if msg.source == "feishu" and feishu:
            feishu.send_text(open_id=msg.sender_id, text="✅ 已退出报告文件收集模式。")
        return True

    # Cancel survey mode
    if _re.match(r'^/?取消$|^/?cancel$', _txt, _re.I) and chat_id in _pending_survey:
        _pending_survey.pop(chat_id, None)
        if msg.source == "feishu" and feishu:
            feishu.send_text(open_id=msg.sender_id, text="✅ 已退出调研记录模式。")
        return True

    # Handle text when survey mode is active
    if chat_id in _pending_survey:
        _sv_folder, _sv_label, _sv_mode, _sv_kb = _pending_survey[chat_id]

        def _survey_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("survey reply failed: %s", _e)

        if _sv_mode == "asset_need_name":
            # Text is the asset name — set up the folder and advance state
            asset_name = _txt[:60]  # cap length for folder name safety
            folder = f"{_SURVEY_ASSET_BASE}/{_sv_label}/{asset_name}"
            _pending_survey[chat_id] = (folder, f"{_sv_label}/{asset_name}", "asset_ready", True)
            _survey_reply(
                f"🔍 资产调研模式已开启 — {_sv_label} / {asset_name}\n"
                f"请发送文字调研笔记或相关文件，内容将保存到「assets/调研/{_sv_label}/{asset_name}」并录入知识库。\n"
                "发送「取消」退出。"
            )
            return True

        if _sv_mode in ("report", "asset_ready"):
            # Save text as a markdown note file to OneDrive
            from datetime import datetime as _dt2, timezone as _tz2, timedelta as _td2
            _ts = _dt2.now(tz=_tz2(_td2(hours=8))).strftime("%Y%m%d_%H%M%S")
            _note_filename = f"{_ts}_调研笔记.md"
            _note_content = f"# 调研笔记 — {_sv_label}\n\n{_txt}\n".encode("utf-8")
            try:
                if not agent.onedrive:
                    raise RuntimeError("OneDrive 未配置")
                result = agent.onedrive.upload_file(
                    folder_path=_sv_folder,
                    filename=_note_filename,
                    content=_note_content,
                )
                _kb_hint = ""
                if _sv_kb:
                    try:
                        _kb_msg = agent.ingest_file_to_kb(_note_filename, _note_content, category="research_report")
                        _kb_hint = f"\n{_kb_msg}"
                    except Exception as _kbe:
                        logger.warning("Survey KB ingest failed: %s", _kbe)
                _survey_reply(
                    f"✅ 已保存笔记《{result.get('name')}》到 OneDrive/{_sv_folder.strip('/')}"
                    f"{_kb_hint}"
                )
            except Exception as exc:
                logger.error("Survey note upload failed: %s", exc)
                _survey_reply(f"⚠️ 保存失败：{exc}")
            return True

    # ── /save command — show folder picker card for next upload ─────────────
    if _re.match(r'^/?save$', msg.text.strip(), _re.I) and msg.source == "feishu" and feishu:
        try:
            feishu.send_card(open_id=msg.sender_id, card=_build_save_picker_card())
        except Exception as _se:
            logger.error("/save card failed: %s", _se)
            feishu.send_text(open_id=msg.sender_id, text="发送文件夹选择卡片失败，请使用文字指定路径（如：存到山东）。")
        return True

    # ── /model command — switch LLM without consuming agent tokens ───────────
    _model_m = _re.match(r'^/?model(?:\s+(\S+))?$', msg.text.strip(), _re.I)
    if _model_m:
        arg = (_model_m.group(1) or "").strip().lower()
        avail = agent.available_models()
        _model_icons = {"gpt": "🟦", "deepseek": "🟩", "claude": "🟧"}

        def _send_model_reply(text: str) -> None:
            try:
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=text)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=text)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=text)
            except Exception as _e:
                logger.error("model reply send failed: %s", _e)

        if not arg or arg == "status":
            # Show current model and available options
            current = agent.get_model_pref(chat_id)
            lines = [f"🤖 Current model: {agent._MODEL_LABELS.get(current, current)}", ""]
            lines.append("Available models:")
            for m in avail:
                icon = _model_icons.get(m, "⬜")
                lines.append(f"  {icon} /model {m}  —  {agent._MODEL_LABELS.get(m, m)}")
            lines.append("  🔄 /model auto  —  Auto (priority chain)")
            _send_model_reply("\n".join(lines))
        else:
            try:
                canon = agent.set_model_pref(chat_id, arg)
                if canon != "auto" and canon not in avail:
                    _send_model_reply(
                        f"⚠️ Model '{agent._MODEL_LABELS.get(canon, canon)}' is not configured "
                        f"(missing API key). Set as preference anyway — will fall back to next available."
                    )
                else:
                    label = agent._MODEL_LABELS.get(canon, canon)
                    _send_model_reply(f"✅ Model switched to: {label}")
            except ValueError as ve:
                avail_str = ", ".join(f"/model {m}" for m in [*avail, "auto"])
                _send_model_reply(f"❌ {ve}\nAvailable: {avail_str}")
        return True
    # ── /机制竞价 command — show upcoming auctions + recent results ──────────
    if _re.match(r'^/?机制竞价$', msg.text.strip()):
        _pg = os.environ.get("PGURL") or os.environ.get("HERMES_DB_URL", "")

        def _send_jizhi_card() -> None:
            try:
                import psycopg2 as _pg2
                conn = _pg2.connect(_pg)
                cur = conn.cursor()
                cur.execute("""
                    SELECT province, year, batch, tech_type,
                           price_floor, price_cap, bid_open_date, bid_close_date
                    FROM staging.jizhi_upcoming
                    WHERE bid_open_date >= CURRENT_DATE
                      AND bid_open_date <= CURRENT_DATE + INTERVAL '90 days'
                    ORDER BY bid_open_date ASC
                    LIMIT 8
                """)
                upcoming = cur.fetchall()
                cur.execute("""
                    SELECT province, year, batch, tech_type,
                           cleared_price, cleared_volume_gwh
                    FROM staging.jizhi_bids
                    ORDER BY bid_date DESC NULLS LAST, created_at DESC
                    LIMIT 5
                """)
                recent = cur.fetchall()
                conn.close()

                up_lines = "\n".join(
                    f"• {r[0]} {r[1]} {r[2]} {r[3]}: "
                    + (f"¥{r[4]}–{r[5]}/kWh " if r[4] else "价格待定 ")
                    + (str(r[6]) if r[6] else "日期待定")
                    for r in upcoming
                ) or "（暂无近期公告）"
                rec_lines = "\n".join(
                    f"• {r[0]} {r[1]} {r[2]} {r[3]}: "
                    + (f"¥{r[4]}/kWh" if r[4] else "价格未知")
                    + (f", {r[5]} GWh" if r[5] else "")
                    for r in recent
                ) or "（暂无历史记录）"

                card = {
                    "header": {
                        "title": {"tag": "plain_text", "content": "⚡ 机制竞价信息"},
                        "template": "blue",
                    },
                    "elements": [
                        {"tag": "markdown",
                         "content": f"**📅 即将竞价（90天内）**\n{up_lines}"},
                        {"tag": "hr"},
                        {"tag": "markdown",
                         "content": f"**📊 最近结果**\n{rec_lines}"},
                    ],
                }
                if msg.source == "feishu" and feishu:
                    feishu.send_card(open_id=msg.sender_id, card=card)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(
                        chat_id=msg.sender_id,
                        text=f"即将竞价：\n{up_lines}\n\n最近结果：\n{rec_lines}",
                    )
            except Exception as exc:
                logger.error("[jizhi_cmd] failed: %s", exc)

        import threading as _threading_jz
        _threading_jz.Thread(target=_send_jizhi_card, daemon=True).start()
        return True

    # ─────────────────────────────────────────────────────────────────────────

    try:
        action = agent.process(msg, chat_id=chat_id)
        if action.action == "SAVE_NEXT_FILE":
            folder = action.params.get("folder_path", "Hermes Uploads")
            count  = int(action.params.get("count", 1))
            _pending_folders[msg.sender_id] = (folder, count)
            reply = action.reply or f"好的，把文件发给我，我帮你存到 OneDrive/{folder.strip('/')}"
        elif action.action == "CLASSIFY_NEXT_FILE":
            hint = action.params.get("hint", "")
            _pending_classify[msg.sender_id] = hint
            reply = action.reply or "好的，把文件发给我，我会自动归类到市场基础信息的对应目录。"
        elif action.action == "INGEST_NEXT_FILE":
            category = action.params.get("category", "")
            hint = action.params.get("hint", "")
            _pending_kb_ingest[msg.sender_id] = (category, hint)
            reply = action.reply or "好的，把文件发给我，我帮你添加到知识库。"
        elif action.action == "CAPCOMP_INGEST_NEXT_FILE":
            count = int(action.params.get("count", 1))
            _pending_capcomp_ingest[msg.sender_id] = count
            reply = action.reply or (
                f"好的，请依次发送{count}张截图，我会提取容量补偿数据并更新知识库和 bess-map。"
                if count > 1 else
                "好的，把截图发给我，我会提取容量补偿数据并更新知识库和 bess-map。"
            )
        elif action.action == "EMAIL_SUMMARY":
            if not outlook:
                reply = "邮件未配置。请先运行 py scripts/auth_microsoft_mail.py 并设置 OUTLOOK_REFRESH_TOKEN。"
            else:
                try:
                    limit = int(action.params.get("limit", 20))
                    messages = outlook.list_messages(limit=limit, unread_only=True)
                    if not messages:
                        reply = "✅ 收件箱没有未读邮件。"
                    else:
                        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
                        summary = summarize_emails(messages, api_key)
                        reply = f"📧 邮件摘要（{len(messages)} 封未读）\n\n{summary}"
                except Exception as exc:
                    logger.error("EMAIL_SUMMARY failed: %s", exc)
                    reply = f"读取邮件失败：{exc}"
        elif action.action == "START_REPORT_SESSION":
            _report_sessions[msg.sender_id] = {"files": [], "ts": _time.time()}
            reply = action.reply or (
                "📋 报告文件收集模式已开启。\n"
                "请依次发送参考文件（PDF、PPT、Word、Excel、TXT 均可，最多5个）。\n"
                "发完后告诉我报告主题和你的想法，我会结合文件和市场数据为你起草报告。\n"
                "发送「取消报告模式」可随时退出。"
            )
        elif action.action == "BAYESIAN_ANALYSIS":
            from datetime import datetime as _dt, timezone as _tz, timedelta as _td
            _bj_now = _dt.now(tz=_tz(_td(hours=8)))
            _bj_str = _bj_now.strftime('%Y-%m-%d %H:%M')
            _bay_fmt = action.params.get("format", "text").lower()
            _bay_as_pdf = _bay_fmt == "pdf"
            ack = action.reply or (
                "🧠 正在进行贝叶斯推理分析（先验 → 证据 → 后验），约45秒…稍后发送PDF报告。"
                if _bay_as_pdf else
                "🧠 正在进行贝叶斯推理分析（先验 → 证据 → 后验），约30秒…"
            )
            _ack_full = f"{ack}\n─\n[{_bj_str} 北京时间]"
            if msg.source == "feishu" and feishu:
                feishu.send_text(open_id=msg.sender_id, text=_ack_full)
            elif msg.source == "wecom" and wecom:
                wecom.send_text(user_id=msg.sender_id, text=_ack_full)
            elif msg.source == "telegram" and telegram:
                telegram.send_text(chat_id=msg.sender_id, text=_ack_full)
            _bay_question = action.params.get("question", msg.text)
            # Inject sender_id so Bayesian agent can pick up model preference
            action.params["_chat_id"] = msg.sender_id
            try:
                _bay_result = agent.execute(action)
                _bj_now2 = _dt.now(tz=_tz(_td(hours=8)))
                _bj_str2 = _bj_now2.strftime('%Y-%m-%d %H:%M')
                if _bay_as_pdf and msg.source == "feishu" and feishu:
                    # Send text summary + PDF file
                    _bay_full = f"{_bay_result}\n─\n[{_bj_str2} 北京时间]"
                    feishu.send_text(open_id=msg.sender_id, text=_bay_full)
                    try:
                        from services.hermes.bayesian_agent import _render_pdf
                        _pdf_bytes = _render_pdf(_bay_question, _bay_result)
                        _pdf_filename = f"hermes_analysis_{_bj_now2.strftime('%Y%m%d_%H%M')}.pdf"
                        _file_key = feishu.upload_file(_pdf_bytes, _pdf_filename, file_type="pdf")
                        feishu.send_file(open_id=msg.sender_id, file_key=_file_key)
                    except Exception as _pdf_err:
                        logger.error("PDF generation/send failed: %s", _pdf_err, exc_info=True)
                        feishu.send_text(open_id=msg.sender_id, text=f"（PDF生成失败：{_pdf_err}）")
                else:
                    _bay_full = f"{_bay_result}\n─\n[{_bj_str2} 北京时间]"
                    if msg.source == "feishu" and feishu:
                        feishu.send_text(open_id=msg.sender_id, text=_bay_full)
                    elif msg.source == "wecom" and wecom:
                        wecom.send_text(user_id=msg.sender_id, text=_bay_full)
                    elif msg.source == "telegram" and telegram:
                        telegram.send_text(chat_id=msg.sender_id, text=_bay_full)
            except Exception as _bay_err:
                logger.error("BAYESIAN_ANALYSIS failed: %s", _bay_err, exc_info=True)
                _err = f"贝叶斯分析失败：{_bay_err}"
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=_err)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=_err)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=_err)
            reply = ""  # already sent above
        elif action.action == "DRAFT_REPORT":
            # Send ack immediately (report generation takes 1-2 min)
            from datetime import datetime as _dt, timezone as _tz, timedelta as _td
            _bj_now = _dt.now(tz=_tz(_td(hours=8)))
            _bj_str = _bj_now.strftime('%Y-%m-%d %H:%M')
            ack = action.reply or "📊 正在起草深度报告，正在查询市场数据库…（约1-2分钟）"
            _ack_full = f"{ack}\n─\n[{_bj_str} 北京时间]"
            if msg.source == "feishu" and feishu:
                feishu.send_text(open_id=msg.sender_id, text=_ack_full)
            elif msg.source == "wecom" and wecom:
                wecom.send_text(user_id=msg.sender_id, text=_ack_full)
            elif msg.source == "telegram" and telegram:
                telegram.send_text(chat_id=msg.sender_id, text=_ack_full)
            # Generate report synchronously in this thread
            _topic    = action.params.get("topic", msg.text)
            _markets  = action.params.get("markets", ["spot", "bess-map"])
            _outline  = action.params.get("outline", "")
            _api_key  = os.environ.get("ANTHROPIC_API_KEY", "")
            _pg_url   = os.environ.get("PGURL") or os.environ.get("DATABASE_URL", "")
            # Prefer explicit report session files; fall back to general timed cache
            _now_ts = _time.time()
            _session = _report_sessions.pop(msg.sender_id, None)
            if _session and _session.get("files"):
                _file_texts = _session["files"]
                logger.info("DRAFT_REPORT: using %d session files", len(_file_texts))
            else:
                _cached = [e for e in _report_file_cache.get(msg.sender_id, []) if _now_ts - e["ts"] < 7200]
                _file_texts = [{"filename": e["filename"], "text": e["text"]} for e in _cached]
            try:
                from services.hermes.report_drafter import draft_report as _draft
                _result = _draft(
                    topic=_topic, user_notes=_outline, markets=_markets,
                    file_texts=_file_texts, api_key=_api_key, pg_url=_pg_url,
                )
                agent._last_answer = _result
                _bj_now2 = _dt.now(tz=_tz(_td(hours=8)))
                _result_full = f"{_result}\n─\n[{_bj_now2.strftime('%Y-%m-%d %H:%M')} 北京时间]"
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=_result_full)
                    # Also send as PDF file attachment
                    try:
                        from services.hermes.export_utils import send_report_as_feishu_pdf
                        send_report_as_feishu_pdf(
                            title=_topic, text=_result,
                            open_id=msg.sender_id, feishu=feishu,
                        )
                    except Exception as _pdf_err:
                        logger.warning("PDF send failed: %s", _pdf_err)
                elif msg.source == "wecom" and wecom:
                    wecom.send_text(user_id=msg.sender_id, text=_result_full)
                elif msg.source == "telegram" and telegram:
                    telegram.send_text(chat_id=msg.sender_id, text=_result_full)
            except Exception as _re:
                logger.error("DRAFT_REPORT failed: %s", _re, exc_info=True)
                _err = f"报告生成失败：{_re}"
                if msg.source == "feishu" and feishu:
                    feishu.send_text(open_id=msg.sender_id, text=_err)
            reply = ""  # already sent above
        else:
            if action.action in ("INGEST_URL", "RECORD_FACT"):
                action.params["_sender"] = msg.sender_id  # vault note sender (open_id; no display name here)
            extra = agent.execute(action)
            reply = extra if extra else action.reply
        logger.info("Action=%s reply_len=%s", action.action, len(reply) if reply else 0)
        if not reply:
            logger.warning("Empty reply for action=%s params=%s", action.action, action.params)
        if reply:
            # Append Beijing time to every Hermes reply
            from datetime import datetime as _dt, timezone as _tz, timedelta as _td
            _bj_now = _dt.now(tz=_tz(_td(hours=8)))
            reply = f"{reply}\n─\n[{_bj_now.strftime('%Y-%m-%d %H:%M')} 北京时间]"
            if msg.source == "feishu" and feishu:
                feishu.send_text(open_id=msg.sender_id, text=reply)
                # Internet answer approval card
                if action.action == "MARKET_AGENT" and action.params.get("market") == "internet":
                    import time as _time_mod
                    _q = action.params.get("question", msg.text)
                    _pending_internet[msg.sender_id] = {
                        "question": _q,
                        "answer": reply,
                        "api_key": os.environ.get("ANTHROPIC_API_KEY", ""),
                        "ts": _time_mod.time(),
                    }
                    _preview = reply[:300] + "…" if len(reply) > 300 else reply
                    try:
                        feishu.send_card(
                            open_id=msg.sender_id,
                            card=_build_internet_approval_card(_q, _preview),
                        )
                    except Exception as _card_err:
                        logger.warning("internet approval card send failed: %s", _card_err)
            elif msg.source == "wecom" and wecom:
                wecom.send_text(user_id=msg.sender_id, text=reply)
            elif msg.source == "telegram" and telegram:
                telegram.send_text(chat_id=msg.sender_id, text=reply)
            # process() already saved raw JSON to assistant history.
            # Only run post-processing here: insight extraction after every substantive exchange
            # (was MARKET_AGENT only — 20 insights in Aug–Nov). Haiku returns [] when nothing is
            # worth keeping.
            try:
                mem = agent._get_memory()
                if mem and chat_id and len(msg.text.strip()) >= 8 and len(reply or "") >= 120:
                    mem.extract_and_save_insights(chat_id, msg.text, reply)
            except Exception as _mem_err:
                logger.warning("Memory insight extraction failed: %s", _mem_err)

        # Send chart image if GENERATE_CHART produced one
        _chart_bytes = getattr(agent, "_pending_chart_bytes", None)
        if _chart_bytes:
            agent._pending_chart_bytes = None
            try:
                if msg.source == "feishu" and feishu:
                    image_key = feishu.upload_image(_chart_bytes)
                    feishu.send_image(open_id=msg.sender_id, image_key=image_key)
                    logger.info("Chart sent to %s (%d KB)", msg.sender_id, len(_chart_bytes) // 1024)
                elif msg.source == "telegram" and telegram:
                    telegram.send_photo(chat_id=msg.sender_id, photo_bytes=_chart_bytes)
            except Exception as _ce:
                logger.error("Chart image send failed: %s", _ce)
                try:
                    _err_msg = f"⚠️ 图表已生成但发送失败：{_ce}"
                    if msg.source == "feishu" and feishu:
                        feishu.send_text(open_id=msg.sender_id, text=_err_msg)
                except Exception:
                    pass

        return True
    except Exception as e:
        logger.error("Error handling message: %s", e)
        return False


if os.environ.get("HERMES_DB_URL") or os.environ.get("PGURL"):
    app = create_app()
