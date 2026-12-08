"""Monday delivery of the weekly market & opportunity brief (Feishu card + vault note).

Reads the `reports.weekly_brief` row written by services/option_engine/run_weekly_brief.py
as plain JSON — no option-engine imports. Never raises.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

_CST = timezone(timedelta(hours=8))
_COLS = "iso_week, generated_at, week_start, week_end, stages, content, sent_at"
_KEYS = ("iso_week", "generated_at", "week_start", "week_end", "stages", "content", "sent_at")
_CAP = 8
_QUEUE_URL = "https://www.pjh-etrm.ai/deal-structurer/"
_START_CMD = "svc.sh start deal-structurer"
_NOTE_AREA = "briefs"
_THESIS_CARD_CHARS = 60
_DIRECTION = {"high": "偏高", "low": "偏低", "up": "上升", "down": "下降"}


def _connect(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                            connect_timeout=5)


def _as_json(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except Exception:
            return {}
    return v or {}


def _to_row(t) -> dict:
    row = dict(zip(_KEYS, t))
    row["stages"] = _as_json(row["stages"])
    row["content"] = _as_json(row["content"])
    return row


def latest_brief(conn) -> dict | None:
    """Newest row with week_end >= today_cst - 7 days, else None."""
    cutoff = (datetime.now(_CST) - timedelta(days=7)).date()
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_COLS} FROM reports.weekly_brief WHERE week_end >= %s "
                    "ORDER BY week_end DESC LIMIT 1", (cutoff,))
        t = cur.fetchone()
    return _to_row(t) if t else None


def _newest_brief(conn) -> dict | None:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_COLS} FROM reports.weekly_brief ORDER BY week_end DESC LIMIT 1")
        t = cur.fetchone()
    return _to_row(t) if t else None


# ── formatting ───────────────────────────────────────────────────────────────

def _num(v) -> str:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    return f"{f:.0f}" if abs(f) >= 100 else f"{f:.2f}".rstrip("0").rstrip(".")


def _ev(evidence: dict, n: int = 4) -> str:
    return " ".join(f"{k}={_num(v)}" for k, v in list((evidence or {}).items())[:n])


def _card_line(c: dict, link=lambda p: p, thesis_max: int | None = None) -> str:
    head = f"{link(c.get('province') or '—')} · {c.get('scan_key') or ''}"
    if c.get("direction"):
        head += f" {_DIRECTION.get(c['direction'], c['direction'])}"
    parts = [head]
    if c.get("advice"):
        parts.append(f"建议 {c['advice']}")
    ev = _ev(c.get("evidence"))
    if ev:
        parts.append(ev)
    if c.get("thesis"):
        t = str(c["thesis"])
        if thesis_max is not None and len(t) > thesis_max:
            t = t[:thesis_max] + "…"
        parts.append(t)
    line = " ｜ ".join(parts)
    if c.get("status") == "carried":
        line += f"（沿用 {c['scan_date']}）" if c.get("scan_date") else "（沿用）"
    return line


def _inv_line(e: dict, link=lambda p: p, with_prev: bool = True) -> str:
    irr = f"{float(e['irr']) * 100:.1f}%" if e.get("irr") is not None else "—"
    line = (f"{e.get('rank', '·')}. {link(e.get('province') or '—')} {e.get('asset_type')} "
            f"{_num(e.get('duration_h'))}h IRR {irr}")
    if e.get("hurdle") is not None:
        line += f"（门槛 {float(e['hurdle']) * 100:.1f}%）"
    if with_prev and e.get("irr_change_pp") is not None:
        line += f" 周环比 {float(e['irr_change_pp']):+.1f}pp"
    if e.get("asset_type") in _REN and e.get("full_load_hours") is not None:
        line += f" · {float(e['full_load_hours']):.0f} h"
    return line


_REN = {"wind": "风电", "solar": "光伏"}
_HOURS_CARD_N = 6


def _hours_entry(h: dict, link=lambda p: p) -> str:
    hrs = h.get("full_load_hours")
    hrs = f"{float(hrs):.0f}" if hrs is not None else "—"
    tag = "（通用曲线）" if h.get("reason") == "parametric" else ""
    return f"{link(h.get('province') or '—')} {_REN.get(h.get('asset_type'), h.get('asset_type'))} {hrs} h{tag}"


def _hours_entry_name(h: dict, link=lambda p: p) -> str:
    return f"{link(h.get('province') or '—')} {_REN.get(h.get('asset_type'), h.get('asset_type'))}"


def _dropped_line(e: dict, link=lambda p: p) -> str:
    prev = f"{float(e['irr_prev']) * 100:.1f}%" if e.get("irr_prev") is not None else "—"
    now = f"{float(e['irr']) * 100:.1f}%" if e.get("irr") is not None else "无回收"
    return f"{link(e.get('province') or '—')} {e.get('asset_type')} {_num(e.get('duration_h'))}h IRR {prev} → {now}"


def _failed(stages: dict, name: str) -> str | None:
    s = (stages or {}).get(name) or {}
    if s.get("status") == "failed":
        return f"⚠️ {name}：{s.get('reason') or '未知原因'}"
    return None


def _capped(lines: list[str], cap: int | None) -> list[str]:
    if cap is None or len(lines) <= cap:
        return lines
    return lines[:cap] + [f"另 {len(lines) - cap} 条见笔记"]


def _sections(row: dict, cap: int | None, link) -> list[tuple[str, list[str]]]:
    c, st = row.get("content") or {}, row.get("stages") or {}
    out: list[tuple[str, list[str]]] = []

    thesis_max = _THESIS_CARD_CHARS if cap is not None else None

    def title(base, stage):
        asof = (st.get(stage) or {}).get("asof")
        return f"{base}（数据截至 {asof}）" if asof else base

    def warned(stage) -> list[str]:
        s = st.get(stage) or {}
        return [f"⚠️ {s['reason']}"] if s.get("status") == "ok" and s.get("reason") else []

    def listed(stage, items, fmt, empty):
        f = _failed(st, stage)
        if f:
            return [f]
        if (st.get(stage) or {}).get("status") == "skipped":
            return [f"⏭ {stage}：{(st.get(stage) or {}).get('reason') or '已跳过'}"]
        return warned(stage) + (_capped([fmt(i) for i in items], cap) or [empty])

    def card_fmt(x):
        return _card_line(x, link, thesis_max)

    out.append((title("本周信号", "signals"),
                listed("signals", c.get("signals") or [], card_fmt, "本周无新信号")))
    out.append((title("交易机会", "trading"),
                listed("trading", c.get("trading") or [], card_fmt, "本周无交易机会")))

    inv = c.get("investment") or {}
    f = _failed(st, "investment")
    if f:
        lines = [f]
    else:
        # Movers first (spec), then the ranked top, then cells that dropped out.
        lines = warned("investment")
        movers = [_inv_line(e, link) for e in inv.get("movers") or []]
        if movers:
            lines += ["周环比变动："] + _capped(movers, cap)
        top = _capped([_inv_line(e, link) for e in inv.get("top") or []], cap)
        lines += (["达标排名："] + top) if top else ["本周无达标投资机会"]
        dropped = [_dropped_line(e, link) for e in inv.get("dropped") or []]
        if dropped:
            lines += ["本周跌出："] + _capped(dropped, cap)
        hu = inv.get("hours_unverified") or []
        if hu:
            if cap is None:  # note: every cell, with its band
                lines += ["发电小时数待校准："] + [
                    f"{_hours_entry(h, link)}（合理区间 {'–'.join(_num(b) for b in h.get('band') or [])} h）"
                    for h in hu]
            else:
                shown = "、".join(_hours_entry(h, link) for h in hu[:_HOURS_CARD_N])
                more = f" 等 {len(hu)} 个" if len(hu) > _HOURS_CARD_N else ""
                lines.append(f"发电小时数待校准：{shown}{more}")
        mc = inv.get("method_changed") or []
        if mc:
            lines.append(f"ℹ️ 风电/光伏发电量口径本周更新，周环比暂不比较（{len(mc)} 个）")
            if cap is None:
                lines.append("口径更新的格子：" + "、".join(_hours_entry_name(h, link) for h in mc))
    out.append((title("投资机会", "investment"), lines))

    nodes = c.get("nodes") or {}
    zs = st.get("zones") or {}
    if nodes or zs:
        zl = _failed(st, "zones")
        if zl:
            lines = [zl]
        elif zs.get("status") == "skipped":
            lines = [f"⏭ zones：{zs.get('reason') or '已跳过'}"]
        else:
            lines = warned("zones")
            ordered = sorted(nodes.items(), key=lambda kv: (
                -((kv[1].get("grades") or {}).get("A") or 0),
                -sum((kv[1].get("counts") or {}).values()), kv[0]))
            shown = ordered[:cap] if cap is not None else ordered
            for prov, d in shown:
                g, k = d.get("grades") or {}, d.get("counts") or {}
                lines.append(f"{link(prov)}：A {g.get('A', '—')} · B {g.get('B', '—')} · C {g.get('C', '—')}"
                             f" · 送出受限 {k.get('送出受限', 0)} · 光伏富集 {k.get('光伏富集', 0)}"
                             f" · 风电富集 {k.get('风电富集', 0)}")
            if len(nodes) > len(shown):
                lines.append(f"另 {len(nodes) - len(shown)} 省见笔记")
            if nodes:
                wds = [d.get("window_days") for d in nodes.values() if d.get("window_days") is not None]
                lines.append(f"依据：近{wds[0] if wds else '—'}天节点价格推断；owner_note 覆盖另注")
            chg = [f"变动：{prov} {e.get('node_name')} {e.get('prev_grade') or '—'}→{e.get('grade') or '—'}"
                   for prov, d in ordered for e in d.get("changed") or []]
            lines += chg[:5] if cap is not None else chg
            if not nodes:
                lines.append("本周无节点分区结果")
        out.append((f"节点（{len(nodes)} 省）", lines))

    a = c.get("assumptions") or {}
    if a.get("source") == "vault":
        src = f"假设来源：笔记（{a.get('note_asof') or '—'}）"
    else:
        src = "假设来源：默认值（未读取到笔记）"
    d = a.get("defaults") or {}
    lines = [src]
    if d:
        lines.append(" ".join(f"{k}={_num(v)}" for k, v in d.items()))
    if cap is None:  # assumption-validation notes: note only
        lines += [f"⚠️ {n}" for n in a.get("notes") or []]
    out.append(("投资假设", lines))

    asof = c.get("asof") or {}
    lines = [f"价格 {asof.get('prices') or '—'} ｜ 基本面 {asof.get('fundamentals') or '—'} "
             f"｜ 期权快照 {asof.get('snapshot') or '—'}"]
    lines += [f for f in (_failed(st, n) for n in st) if f]
    skips = c.get("skips") or []
    if skips:
        lines.append(f"跳过 {len(skips)} 个省份/指标")
        if cap is None:
            lines += [f"{link(k.get('province') or '—')} · {k.get('scan_key') or ''}：{k.get('reason') or ''}"
                      for k in skips]
    out.append(("数据截至 / 失败阶段", lines))
    return out


def _title(row: dict) -> str:
    c = row.get("content") or {}
    w = c.get("week") or {}
    return f"📊 市场与机会周报 {row['iso_week']}（{w.get('start') or row.get('week_start')}–{w.get('end') or row.get('week_end')}）"


def build_card(row: dict, note_error: str | None = None) -> dict:
    parts = []
    for title, lines in _sections(row, _CAP, lambda p: p):
        parts.append(f"**{title}**\n" + "\n".join(lines))
    if note_error:
        parts.append(f"⚠️ 笔记写入失败：{note_error}")
    failed = any(_failed(row.get("stages"), n) for n in (row.get("stages") or {}))
    return {
        "config": {"wide_screen_mode": True},
        "header": {"template": "orange" if failed else "blue",
                   "title": {"content": _title(row), "tag": "plain_text"}},
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": "\n\n".join(parts)}},
            {"tag": "hr"},
            {"tag": "div", "text": {"tag": "lark_md", "content":
                f"审查队列：[{_QUEUE_URL}]({_QUEUE_URL})\n服务未启动时：`{_START_CMD}`"}},
        ],
    }


def render_note(row: dict) -> str:
    from services.hermes.province_dossier import DOSSIER_PROVINCES

    def link(p):
        return f"[[provinces/{p}]]" if p in DOSSIER_PROVINCES else str(p)

    out = ["---", "note_type: weekly_brief", f"week: {row['iso_week']}",
           "review_status: draft", "---", "", f"# {_title(row)}", ""]
    for title, lines in _sections(row, None, link):
        out.append(f"## {title}")
        out += [(l if l.endswith("：") or l.startswith("⚠️") else f"- {l}") for l in lines]
        out.append("")
    return "\n".join(out).rstrip() + "\n"


# ── delivery ─────────────────────────────────────────────────────────────────

def _fmt_ts(v) -> str:
    if isinstance(v, datetime):
        if v.tzinfo is not None:
            v = v.astimezone(_CST)
        return v.strftime("%Y-%m-%d %H:%M")
    return str(v)


def _missing_reason(conn) -> str:
    try:
        newest = _newest_brief(conn)
    except Exception as exc:
        conn.rollback()
        logger.warning("[weekly_brief] newest-row read failed: %s", exc)
        return "无记录"
    if newest:
        fails = [f"{n}：{(s or {}).get('reason') or '未知原因'}"
                 for n, s in (newest.get("stages") or {}).items()
                 if (s or {}).get("status") == "failed"]
        if fails:
            return f"{newest['iso_week']} " + "；".join(fails)
    return "无记录"


def _post_card(feishu, oid: str, card: dict) -> None:
    """Send a card and raise on any HTTP or API-level rejection (FeishuClient.send_card
    swallows both). Falls back to send_card for clients without the request helper."""
    req = getattr(feishu, "_request_with_token_retry", None)
    if req is None:
        feishu.send_card(oid, card)
        return
    from services.hermes.feishu_client import _API
    resp = req("POST", f"{_API}/im/v1/messages",
               params={"receive_id_type": "open_id"},
               json={"receive_id": oid, "msg_type": "interactive", "content": json.dumps(card)},
               timeout=10)
    resp.raise_for_status()
    code = resp.json().get("code", 0)
    if code != 0:
        raise RuntimeError(f"Feishu card rejected: code {code}")


def _send(feishu, owner_open_id: str, card: dict, fallback_text: str) -> bool:
    """True when the card, or its text fallback, was sent without an exception."""
    try:
        _post_card(feishu, owner_open_id, card)
        return True
    except Exception as exc:
        logger.warning("[weekly_brief] card send failed, text fallback: %s", exc)
    try:
        feishu.send_text(owner_open_id, fallback_text)
        return True
    except Exception as exc:
        logger.error("[weekly_brief] text fallback failed: %s", exc)
        return False


def send_weekly_brief(pg_url: str, feishu, owner_open_id: str) -> str:
    """Write the vault note, send the card, set sent_at. Returns a status string."""
    conn = None
    try:
        conn = _connect(pg_url)
        row = latest_brief(conn)
        conn.rollback()  # no transaction left idle across the upload and the send
        if row is not None and row.get("sent_at"):
            # Already delivered: never re-send last week's card as this week's.
            text = (f"⚠️ 本周市场与机会周报未生成（最新为 {row['iso_week']}，"
                    f"已于 {_fmt_ts(row['sent_at'])} 发送）")
            ok = _send_text(feishu, owner_open_id, text)
            return text if ok else f"send failed: {text}"
        if row is None:
            text = f"⚠️ 本周市场与机会周报未生成（{_missing_reason(conn)}）"
            ok = _send_text(feishu, owner_open_id, text)
            return text if ok else f"send failed: {text}"

        from services.knowledge_pool import vault_writer as vw
        note_error = None
        try:
            item = vw._upload_item(_NOTE_AREA, f"{row['iso_week']}-市场与机会周报.md", render_note(row))
            if item is None:
                note_error = getattr(vw, "last_error", None) or "unknown"
        except Exception as exc:
            note_error = f"{type(exc).__name__}: {exc}"[:300]

        try:
            from services.hermes.node_zone_notes import write_province_notes
            nz_err = write_province_notes(row)
        except Exception as exc:
            nz_err = f"节点笔记写入失败：{type(exc).__name__}: {exc}"[:300]
        if nz_err:
            logger.warning("[weekly_brief] %s", nz_err)
            note_error = f"{note_error}；{nz_err}" if note_error else nz_err

        card = build_card(row, note_error)
        fallback = "\n\n".join([_title(row)] + [f"{t}\n" + "\n".join(l) for t, l in _sections(row, _CAP, lambda p: p)]
                               + ([f"⚠️ 笔记写入失败：{note_error}"] if note_error else []))
        if not _send(feishu, owner_open_id, card, fallback):
            return f"{row['iso_week']}: send failed"
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE reports.weekly_brief SET sent_at = NOW() WHERE iso_week = %s",
                            (row["iso_week"],))
            conn.commit()
        except Exception as exc:
            conn.rollback()
            logger.error("[weekly_brief] sent_at update failed: %s", exc)
        return f"{row['iso_week']}: sent" + (f" (note failed: {note_error})" if note_error else "")
    except Exception as exc:
        logger.error("[weekly_brief] failed: %s", exc)
        try:
            if conn:
                conn.rollback()
        except Exception:
            pass
        text = f"⚠️ 本周市场与机会周报未生成（{type(exc).__name__}: {exc}"[:200] + "）"
        _send_text(feishu, owner_open_id, text)
        return f"failed: {text}"[:300]
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _send_text(feishu, owner_open_id: str, text: str) -> bool:
    try:
        feishu.send_text(owner_open_id, text)
        return True
    except Exception as exc:
        logger.error("[weekly_brief] notice send failed: %s", exc)
        return False
