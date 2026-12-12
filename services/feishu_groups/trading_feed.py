"""Daily lane-01 feed: the day's trading-relevant items from 资管交易运维产品沟通群.

Lane 05 owns the group (run.py scans it); lane 01 only needs the trading side. Called by the
21:00 run: reads that day's messages from STATE_DIR/raw/<group>.jsonl, asks Claude to pick
the trading items, writes work/01_trading/资管群_feed/交易事项_YYYYMMDD.md. No item -> no file.

Usage (manual / backfill): python trading_feed.py [YYYY-MM-DD]
"""
from __future__ import annotations

import json
import re
import sys
from datetime import datetime
from pathlib import Path

import anthropic

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups import scan as sc  # noqa: E402
from services.feishu_groups.drive_dash import LANE  # noqa: E402
from services.feishu_groups.summarize import MODEL  # noqa: E402

GROUP = "资管交易运维产品沟通群"
OUT_DIR = LANE.parent / "01_trading" / "资管群_feed"

SYSTEM = """你替陈帝澎（电力市场与资产管理总经理，兼电力交易部负责人）筛选飞书「资管交易运维产品沟通群」当天的消息，
只挑出和电力交易相关的事项，写给交易线（lane 01）看。

交易相关 = 影响申报/出清/结算/交易收益的事：申报范围、DOD/SOC 边界、可用容量与限功率、试验或检修占用的时段、
AGC/调频/低穿考核与核减、对充校核、账单与电价问题、充放次数与策略、交易与运维/中台的分工。
纯运维（设备维修过程、消防、人员安排）不要，除非它改变了可交易容量或时段。

人名：陈帝澎本人只认 "我" 或 "Dipeng (dipeng.chen)"，输出里写"陈帝澎"，不写"我"；"Chen (chen.xiang1)" 是向琛。
有数字就写数字（MW、万kWh、元、时段），注明场站和日期。每条的发言人和时间必须是说出该内容的那条消息本身；多人多条的事项合并成一条，列出各自的发言人。标了 机密/不做汇报用 的内容写"（机密内容，见原文）"。

输出格式（只输出这一个标签）：
<feed>
- **<场站/主题>（MM-DD HH:MM，发言人）：** 一句话事实 + 数字；对交易的影响
...
## 给 agent
- [rule|decision|outcome] trading <一行>（只有陈帝澎或向琛明确定下的、长期有效的规则/决定/结果才写；某一天、某次试验的具体数字不算 rule；没有就省略整个小节）
</feed>
当天没有交易相关事项时输出 <feed></feed>。"""


def day_messages(day: str) -> list[dict]:
    f = sc.STATE_DIR / "raw" / f"{GROUP}.jsonl"
    if not f.exists():
        return []
    seen, out = set(), []
    for line in f.read_text().splitlines():
        m = json.loads(line)
        if m["time"].startswith(day) and m["id"] not in seen:
            seen.add(m["id"])
            out.append(m)
    return sorted(out, key=lambda m: m["time"])


def trading_feed(day: str | None = None) -> Path | None:
    day = day or datetime.now().strftime("%Y-%m-%d")
    msgs = day_messages(day)
    if not msgs:
        return None
    body = "\n".join(f"[{m['time']}] {m['sender']}: {m['text']}" for m in msgs)
    resp = anthropic.Anthropic().messages.create(
        model=MODEL, max_tokens=4000, system=SYSTEM,
        messages=[{"role": "user", "content": f"### {GROUP} {day}（{len(msgs)} 条）\n{body}"}],
    )
    if resp.stop_reason in ("refusal", "max_tokens"):
        raise RuntimeError(f"trading feed stopped: {resp.stop_reason}")
    text = "".join(b.text for b in resp.content if b.type == "text")
    m = re.search(r"<feed>(.*?)</feed>", text, re.S)
    if m is None:
        raise RuntimeError(f"no <feed> in reply: {text[:300]}")
    items = m.group(1).strip()
    if not items:
        return None
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"交易事项_{day.replace('-', '')}.md"
    out.write_text(f"# {GROUP} — 交易事项 {day}\n\n"
                   f"Auto feed from lane 05 scan (services/feishu_groups/trading_feed.py), {len(msgs)} 条当天消息。"
                   f"全文见 `../../05_asset_management/feishu_scan/资管群_{day.replace('-', '')}.md`.\n\n{items}\n")
    return out


if __name__ == "__main__":
    from services.feishu_groups.run import load_env
    load_env()
    print(trading_feed(sys.argv[1] if len(sys.argv) > 1 else None))
