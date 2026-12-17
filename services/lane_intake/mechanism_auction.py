"""Daily 机制竞价 intake (owner, 2026-12-17): lane 11 → lane 04.

Codex captures the WeCom and Feishu 机制竞价 chats into work/11_mechanism_auction/inbox/<YYYYMMDD>_<source>/,
finishes each batch with an empty READY, and writes capture notes 机制竞价_<source>_<YYYYMMDD>.md at the lane
root. Every morning (launchd ai.pjh-etrm.jizhi-intake, 08:15) this job turns each finished batch not yet in
04_investment_policy/机制竞价/_intake_ledger.md into one intake note under 04_investment_policy/机制竞价/intake/
and a ledger row. The summary comes from the Mac's Codex CLI (services/feishu_groups/codex_text), so it spends
no Claude tokens. A batch whose summary fails stays out of the ledger and is retried the next day. The job only
reads lane 11; Claude Code sessions in 04 merge the intake notes into the trackers.

  python services/lane_intake/mechanism_auction.py [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

WORK_ROOT = Path(os.environ.get(
    "LANE_INTAKE_WORK_ROOT", Path.home() / "Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/work"))
STATE_DIR = Path.home() / "Library/Application Support/bess-platform/lane-intake"
LANE = "11_mechanism_auction"
OUT = Path("04_investment_policy") / "机制竞价"
MAX_CHARS = 60000  # keeps one Codex call inside its 360 s timeout
TEXT_SUFFIXES = {".md", ".txt", ".json", ".jsonl", ".csv"}

FIELDS = {
    "summary": {"type": "array", "items": {"type": "string"}},
    "facts": {"type": "array", "items": {
        "type": "object", "additionalProperties": False,
        "required": ["province", "round", "subject", "item", "value", "source"],
        "properties": {k: {"type": "string"} for k in ("province", "round", "subject", "item", "value", "source")}}},
    "our_projects": {"type": "array", "items": {"type": "string"}},
    "deadlines": {"type": "array", "items": {"type": "string"}},
    "unverified": {"type": "array", "items": {"type": "string"}},
}
INSTRUCTIONS = (
    "你在整理新能源机制电价竞价（机制竞价）群聊的采集材料，供投资与政策分析使用。只依据下文材料，不补充外部知识。"
    "summary：3–8 条要点（规则变化、各轮结果、重要通知）。facts：逐条列出数字和规则，字段为省份、轮次/批次、"
    "项目或主体、事项、数值（照抄原文数字和单位）、出处（材料中的文件名）。our_projects：涉及远景/本公司项目的结果、"
    "义务（投产时间、保函、违约金等）和风险。deadlines：截止日期和待办，写明日期。unverified：材料不清楚或互相矛盾的地方，"
    "每条以「待核」结尾。没有内容的字段返回空数组。不要编造数字。")


def ledger_batches(ledger: Path) -> set[str]:
    """Batch names in the ledger table's first column (header and separator rows skipped)."""
    names = set()
    for line in ledger.read_text(encoding="utf-8").splitlines() if ledger.exists() else []:
        if not line.startswith("|"):
            continue
        first = line.strip().strip("|").split("|")[0].strip().strip("`")
        if first and not first.startswith("Batch") and set(first) != {"-"}:
            names.add(first)
    return names


def pending_batches(work: Path) -> list[Path]:
    inbox = work / LANE / "inbox"
    done = ledger_batches(work / OUT / "_intake_ledger.md")
    return sorted(p for p in inbox.iterdir() if p.is_dir() and (p / "READY").exists() and p.name not in done) \
        if inbox.is_dir() else []


def gather(work: Path, batch: Path) -> tuple[str, list[str], bool]:
    """The batch's text files plus its capture note(s) at the lane root (机制竞价_<source>_<date>.md),
    truncated to MAX_CHARS; other files are listed by name."""
    parts, others = [], []
    for f in sorted(p for p in batch.rglob("*") if p.is_file() and p.name != "READY"):
        rel = f.relative_to(batch).as_posix()
        if f.suffix.lower() in TEXT_SUFFIXES:
            parts.append(f"### {rel}\n{f.read_text(encoding='utf-8', errors='replace')}")
        else:
            others.append(rel)
    m = re.match(r"^(\d{8})_(.+)$", batch.name)
    if m:
        for note in sorted((work / LANE).glob(f"机制竞价_{m[2]}_{m[1]}*.md")):
            parts.append(f"### {LANE}/{note.name}\n{note.read_text(encoding='utf-8', errors='replace')}")
    text = "\n\n".join(parts)
    return (text[:MAX_CHARS], others, True) if len(text) > MAX_CHARS else (text, others, False)


def _cell(s: str) -> str:
    return str(s).replace("|", "／").replace("\n", " ").strip()


def _bullets(items: list[str]) -> list[str]:
    return [f"- {s}" for s in items] or ["- （无）"]


def render(name: str, out: dict, others: list[str], truncated: bool, today: date) -> str:
    lines = [f"# 机制竞价 intake — {name}（自动整理，{today.isoformat()}）", "",
             f"来源：`{LANE}/inbox/{name}/` 及同名采集笔记。由 Codex CLI 自动整理，数字以原文为准；"
             "合并进分省跟踪表前请核对。", ""]
    if truncated:
        lines += [f"> 输入已截断（超过 {MAX_CHARS} 字），后半部分未读，需要时看原文。", ""]
    lines += ["## 要点", *_bullets(out["summary"]), "", "## 数字与规则",
              "| 省份 | 轮次 | 项目/主体 | 事项 | 数值 | 出处 |", "|---|---|---|---|---|---|",
              *[f"| {' | '.join(_cell(r[k]) for k in ('province', 'round', 'subject', 'item', 'value', 'source'))} |"
                for r in out["facts"]], "",
              "## 我方项目", *_bullets(out["our_projects"]), "",
              "## 截止日期与待办", *_bullets(out["deadlines"]), "",
              "## 待核", *_bullets(out["unverified"]), ""]
    if others:
        lines += ["## 未读取的文件（表格、PDF、图片等）", *[f"- `{o}`" for o in others], ""]
    return "\n".join(lines)


def append_ledger(ledger: Path, name: str, today: date) -> None:
    with ledger.open("a", encoding="utf-8") as f:
        f.write(f"| {name} | {today.isoformat()} | intake/{name}.md (auto) |  |\n")


def run(work: Path, today: date, generate=None) -> dict:
    if generate is None:
        from services.feishu_groups.codex_text import generate
    res: dict = {"started_at": datetime.now().astimezone().isoformat(timespec="seconds"), "collected": [], "failed": {}}
    for b in pending_batches(work):
        try:
            text, others, truncated = gather(work, b)
            out = generate(INSTRUCTIONS, text, FIELDS)
            (work / OUT / "intake").mkdir(parents=True, exist_ok=True)
            (work / OUT / "intake" / f"{b.name}.md").write_text(render(b.name, out, others, truncated, today),
                                                                encoding="utf-8")
            append_ledger(work / OUT / "_intake_ledger.md", b.name, today)
            res["collected"].append(b.name)
        except Exception as exc:  # noqa: BLE001 - one batch's failure must not stop the others
            res["failed"][b.name] = f"{type(exc).__name__}: {exc}"[:300]
    res["finished_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    return res


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Collect finished lane-11 机制竞价 batches into lane 04.")
    ap.add_argument("--dry-run", action="store_true", help="list pending batches; no Codex call, no writes")
    args = ap.parse_args(argv)
    if args.dry_run:
        print("\n".join(b.name for b in pending_batches(WORK_ROOT)) or "no pending batches")
        return 0
    res = run(WORK_ROOT, date.today())
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / "LAST_RESULT.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False), flush=True)
    if res["failed"]:
        subprocess.run(["osascript", "-e", 'display notification "机制竞价 intake: some batches failed, see '
                        'LAST_RESULT.json" with title "Claude Code"'], capture_output=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
