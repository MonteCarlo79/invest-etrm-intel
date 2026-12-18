"""Daily lane-01 note for 飞书「储能交易小组」: Problems, Highlights, Market intelligence, Open issues.

Codex's brief work/01_trading/任务_feishu_groups_储能交易小组每日汇总_20261218.md. Reads the day's messages from the
trading_scan store (edits, recalls and image OCR included), cross-checks the same day of 资管交易运维产品沟通群 so
one event is one item with both sources, carries open issues across days, and writes
work/01_trading/储能交易小组_feed/交易事项_YYYYMMDD.md (Claude Code writes it; no KB, no 05 summary, no drafts).
The summary comes from the Mac's Codex CLI (no Claude tokens). run.py calls daily_run() at 21:00 and at the
first morning run, which redoes yesterday when messages arrived after its 21:00 note.

  python -m services.feishu_groups.trading_group_feed [YYYY-MM-DD | --from YYYY-MM-DD --to YYYY-MM-DD]
"""
from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups import scan as sc  # noqa: E402
from services.feishu_groups import trading_scan as ts  # noqa: E402
from services.feishu_groups.codex_text import safe_text  # noqa: E402
from services.feishu_groups.drive_dash import LANE  # noqa: E402

GROUP = "储能交易小组"
CROSS = "资管交易运维产品沟通群"
OUT_DIR = LANE.parent / "01_trading" / "储能交易小组_feed"

_ITEM = {"type": "object", "additionalProperties": False,
         "required": ["title", "posted", "run_day", "scope", "stage", "evidence", "impact", "status", "next_step",
                      "certainty", "message_ids", "sources"],
         "properties": {**{k: {"type": "string"} for k in ("title", "posted", "run_day", "scope", "stage", "evidence",
                                                          "impact", "status", "next_step", "certainty")},
                        "message_ids": {"type": "array", "items": {"type": "string"}},
                        "sources": {"type": "array", "items": {"type": "string"}}}}
_ISSUE = {"type": "object", "additionalProperties": False,
          "required": ["key", "title", "opened", "status", "change_today", "next_step", "owner", "message_ids", "closed"],
          "properties": {**{k: {"type": "string"} for k in ("key", "title", "opened", "status", "change_today",
                                                           "next_step", "owner")},
                         "message_ids": {"type": "array", "items": {"type": "string"}},
                         "closed": {"type": "boolean"}}}
FIELDS = {"problems": {"type": "array", "items": _ITEM}, "highlights": {"type": "array", "items": _ITEM},
          "market_intel": {"type": "array", "items": _ITEM}, "open_issues": {"type": "array", "items": _ISSUE},
          "give_agent": {"type": "array", "items": {"type": "string"}}}

SYSTEM = """你在为陈帝澎（电力市场与资产管理总经理，兼电力交易部负责人）整理飞书「储能交易小组」当天的消息，写给交易线（lane 01）。
1. 只按原文陈述，不补充外部知识。指令不等于执行结果；时间差不能证明偏差或损失；估算不是实际损益。
2. problems：申报异常、调度干预、出清偏差、阻塞、限充限放、SOC、考核、结算、收益损失等问题。highlights：交易策略改善、收益提升、成功规避风险、异常处置和可复制经验。market_intel：市场规则、调度口径、容量电价、补贴机制、竞争格局变化。
3. 每项填写：title；posted（发帖时间 MM-DD HH:MM，同一事件多次发帖时列出全部时间点）；run_day（运行日 MM-DD，不明确留空）；scope（场站或 book，不明确留空）；stage（申报、出清、调用、结算、其他之一，不同环节分开成不同项）；evidence（原文要点，数字照抄并带单位）；impact（只写原文给出的影响，不明确留空）；status（当前状态，几种说法并存时全部保留）；next_step（不明确留空）；certainty（已确认、群内判断、市场传闻、待核 四选一）；message_ids（依据的消息 ID）；sources（"储能交易小组"；参考材料里资管交易运维产品沟通群有同一场站、同一运行日的同一事件时，合并成一项并加上该群名）。
4. 同一事件只写一项：多条消息（重报、补充、更正）合并，时间点去重后全部保留；既是问题又有处置亮点的，放在 problems，处置结果写进 status，highlights 只写与 problems 不重复的亮点。图片 OCR 内容未经文字确认的标待核；单个场站的图表不能推断全网或其他场站。原因、责任人、损益不明确的留空，不要推测。已撤回的消息不作为依据。
5. open_issues：在给出的未结事项上更新并全部返回（保留原 key）。今天有进展的写 change_today；已解决的 closed=true；今天新出现且未解决的问题加入，key 用简短英文或拼音，opened 写首次出现的日期。
6. give_agent：只写有长期价值的交易规则、纠偏、决定或复盘结论，格式「[correction|rule|decision|outcome|belief] trading <一行>」；某一天的具体数字不算；没有就返回空数组。
7. 「（机密内容，见原文）」不要还原或推测。陈帝澎本人只认「我」或「Dipeng (dipeng.chen)」，输出写"陈帝澎"；"Chen (chen.xiang1)" 是向琛。
没有相关内容的数组返回空数组。"""


def _hm(iso: str) -> str:
    return iso[11:16]


def message_lines(msgs: list[dict]) -> list[str]:
    out = []
    for m in msgs:
        marks = ("[已撤回] " if m.get("recalled") else "") + ("[已编辑] " if m.get("edits") else "")
        text = safe_text(m.get("text") or "")
        if m["kind"] == "image":
            body = (f"[图片 OCR] {safe_text(m['ocr_text'])}" if m.get("ocr_status") == "ok" and m.get("ocr_text")
                    else "[图片，未识别，待核]")
        elif m["kind"] == "post" and m.get("ocr_status") == "ok":
            body = f"{text} [图片 OCR] {safe_text(m['ocr_text'])}"
        elif m["kind"] == "file":
            body = f"[文件] {text}"
        else:
            body = text
        out.append(f"[{_hm(m['time'])} {m.get('sender') or '?'} #{m['id']}] {marks}{body}".rstrip())
    return out


def day_messages(day: str, group: str = GROUP) -> list[dict]:
    ms = [m for m in ts.load_store(group).values() if m["time"].startswith(day) and m["kind"] != "system"]
    return sorted(ms, key=lambda m: m["time"])  # stable: same-minute order stays as rendered


def cross_lines(day: str, cap: int = 200) -> list[str]:
    f = sc.STATE_DIR / "raw" / f"{CROSS}.jsonl"
    if not f.exists():
        return []
    seen, out = set(), []
    for line in f.read_text(encoding="utf-8").splitlines():
        m = json.loads(line)
        if m["time"].startswith(day) and m["id"] not in seen:
            seen.add(m["id"])
            out.append(f"[{m['time'][11:16]} {m['sender']} #{m['id']}] {safe_text(m['text'])}")
    return out[:cap]


def scan_ok(day: str, group: str = GROUP) -> bool:
    """A successful scan on or after that day covered it (each pass reads from the last stored message)."""
    f = ts.group_dir(group) / "runs.jsonl"
    if not f.exists():
        return False
    for line in f.read_text(encoding="utf-8").splitlines():
        r = json.loads(line)
        if r.get("ok") and r["time"][:10] >= day:
            return True
    return False


def carry_issues(prev: list[dict], today: list[dict]) -> tuple[list[dict], list[dict]]:
    """Today's list updates the open issues; closed ones leave it, and a previous issue the summary did not
    return is kept unchanged (never dropped silently)."""
    keys = {i["key"] for i in today}
    keep = [i for i in today if not i.get("closed")] + [i for i in prev if i["key"] not in keys]
    return keep, [i for i in today if i.get("closed")]


def _issues_file(day: str) -> Path:
    return ts.group_dir(GROUP) / "open_issues" / f"{day}.json"


def prev_issues(day: str) -> list[dict]:
    d = ts.group_dir(GROUP) / "open_issues"
    earlier = sorted(p for p in d.glob("*.json") if p.stem < day) if d.is_dir() else []
    return json.loads(earlier[-1].read_text(encoding="utf-8")) if earlier else []


def _item_md(i: dict) -> list[str]:
    dash = lambda v: v or "—"  # noqa: E731 - unknown stays visibly blank
    return [f"- **{i['title']}**（{dash(i['posted'])}；运行日 {dash(i['run_day'])}；{dash(i['stage'])}；{dash(i['certainty'])}）",
            f"  - 范围：{dash(i['scope'])}；证据：{dash(i['evidence'])}",
            f"  - 影响：{dash(i['impact'])}；状态：{dash(i['status'])}；下一步：{dash(i['next_step'])}",
            f"  - 来源：{'、'.join(i['sources']) or GROUP}；消息：{', '.join(i['message_ids']) or '—'}"]


def render_note(day: str, out: dict, n_msgs: int, scan_ok: bool, closed: list[dict]) -> str:
    lines = [f"# {GROUP} — 交易事项 {day}", "",
             f"Auto feed（services/feishu_groups/trading_group_feed.py，Claude Code 写）。当天 {n_msgs} 条消息；"
             f"扫描{'正常' if scan_ok else '失败'}。来源：飞书「{GROUP}」，与「{CROSS}」交叉核对。机密内容见原文。", ""]
    if not scan_ok:
        lines += ["> 扫描失败：当日及之后没有成功的扫描，内容可能不全。", ""]
    elif not any(out[k] for k in ("problems", "highlights", "market_intel")):
        lines += [f"当日无新事项（扫描正常，{n_msgs} 条消息）。", ""]
    for key, head in (("problems", "Problems"), ("highlights", "Highlights"), ("market_intel", "Market intelligence")):
        lines += [f"## {head}"] + ([ln for i in out[key] for ln in _item_md(i)] or ["- （无）"]) + [""]
    lines += ["## Open issues"]
    lines += [f"- **{i['title']}** [{i['key']}]（{i.get('opened') or '—'} 起）— 状态：{i.get('status') or '—'}；"
              f"今日变化：{i.get('change_today') or '—'}；下一步：{i.get('next_step') or '—'}；责任人：{i.get('owner') or '—'}"
              for i in out["open_issues"] if not i.get("closed")] or ["- （无）"]
    if closed:
        lines += ["", "### 今日关闭"] + [f"- **{i['title']}** [{i['key']}] — {i.get('status') or ''}" for i in closed]
    lines.append("")
    if out["give_agent"]:
        lines += ["## 给 agent"] + [f"- {g}" for g in out["give_agent"]] + [""]
    return "\n".join(lines)


def feed(day: str, generate=None) -> Path:
    msgs, ok, prev = day_messages(day), scan_ok(day), prev_issues(day)
    out = {"problems": [], "highlights": [], "market_intel": [], "open_issues": prev, "give_agent": []}
    if msgs:
        if generate is None:
            from services.feishu_groups.codex_text import generate
        data = (f"### {GROUP} {day}（{len(msgs)} 条）\n" + "\n".join(message_lines(msgs))
                + f"\n\n### 参考：{CROSS} {day}\n" + ("\n".join(cross_lines(day)) or "（无）")
                + "\n\n### 未结事项（截至前一日）\n" + json.dumps(prev, ensure_ascii=False))
        out = generate(SYSTEM, data, FIELDS)
    keep, closed = carry_issues(prev, out["open_issues"])
    note = render_note(day, {**out, "open_issues": keep}, len(msgs), ok, closed)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUT_DIR / f"交易事项_{day.replace('-', '')}.md"
    path.write_text(note, encoding="utf-8")
    _issues_file(day).parent.mkdir(parents=True, exist_ok=True)
    _issues_file(day).write_text(json.dumps(keep, ensure_ascii=False, indent=1), encoding="utf-8")
    state = _feed_state()
    state[day] = {"max_id": max((int(m["id"]) for m in msgs), default=0),
                  "generated_at": datetime.now().isoformat(timespec="minutes")}
    (ts.group_dir(GROUP) / "feed_state.json").write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    return path


def _feed_state() -> dict:
    f = ts.group_dir(GROUP) / "feed_state.json"
    return json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}


def daily_run(now: datetime, generate=None) -> str:
    """21:00 → today's note. First morning run (08:xx) → redo yesterday if messages arrived after its note."""
    today = now.strftime("%Y-%m-%d")
    if now.hour >= 21:
        return str(feed(today, generate))
    if now.hour == 8:
        y = (now - timedelta(days=1)).strftime("%Y-%m-%d")
        latest = max((int(m["id"]) for m in day_messages(y)), default=0)
        if latest > _feed_state().get(y, {}).get("max_id", 0):
            return str(feed(y, generate))
    return "no feed this run"


def main(argv: list[str] | None = None) -> int:
    a = argv if argv is not None else sys.argv[1:]
    if "--from" in a:
        d0, d1 = date.fromisoformat(a[a.index("--from") + 1]), date.fromisoformat(a[a.index("--to") + 1])
        days = [(d0 + timedelta(days=k)).isoformat() for k in range((d1 - d0).days + 1)]
    else:
        days = [a[0] if a else datetime.now().strftime("%Y-%m-%d")]
    for d in days:  # in order: open issues carry from one day to the next
        print(feed(d), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
