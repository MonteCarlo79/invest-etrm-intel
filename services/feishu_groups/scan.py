"""Headless read of Feishu group chats (资产管理 groups) — new messages since the last run.

Read-only: opens each group in a headless Chromium with the KB-ingest session
(~/feishu-ingest/state.json), reads message items from the DOM and scrolls up until
it meets the last message id seen in the previous run (or the backfill limit).
Message ids are Feishu's numeric element ids (monotonic), stored per group in
STATE_DIR/state.json. Raw messages are appended to STATE_DIR/raw/<group>.jsonl.

Usage: python scan.py [--backfill-steps N] [--group NAME]
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

GROUPS = ["资产管理部门群", "资产管理决策", "运维管理部 转商、电许、涉网试验跟踪日报", "资管交易运维产品沟通群"]
# Lane-01 trading groups: captured in the same browser pass by trading_scan (read-only, no typed search,
# edits/recalls, image OCR) into their own store, never into the lane-05 summary, drafts or KB.
TRADING_GROUPS = ["储能交易小组"]
MESSENGER = "https://envision-energy.feishu.cn/next/messenger/"
SESSION = Path(os.environ.get("FEISHU_INGEST_HOME", Path.home() / "feishu-ingest")) / "state.json"
STATE_DIR = Path(os.environ.get("FEISHU_SCAN_HOME", Path.home() / "feishu-scan"))
OFFLINE = re.compile(r"No internet connection|Loading failed|网络连接不可用|加载失败")

# One pass over the rendered message list. The sender is only rendered on the first
# message of a run from the same person, so carry it forward in Python.
_JS_ITEMS = r"""() => Array.from(document.querySelectorAll('.js-message-item')).map(e => {
  const q = s => { const n = e.querySelector(s); return n ? n.innerText.trim() : '' };
  const links = Array.from(e.querySelectorAll('a[href]')).map(a => a.href)
      .filter(h => /feishu\.cn\/(docx|docs|wiki|sheets|base|file|slides|minutes)\//.test(h));
  const body = e.querySelector('.message-section-left') || e;
  return { id: e.id, self: e.classList.contains('message-self'),
           name: q('.message-info-name'),
           text: body.innerText.trim(), links: Array.from(new Set(links)),
           cls: e.className };
})"""


class SessionExpired(RuntimeError):
    pass


def load_state() -> dict:
    f = STATE_DIR / "state.json"
    return json.loads(f.read_text()) if f.exists() else {}


def save_state(st: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / "state.json").write_text(json.dumps(st, ensure_ascii=False, indent=1))


def open_group(pg, group: str, attempts: int = 3) -> None:
    """Open a group chat; the China link drops for minutes at a time, so retry."""
    for i in range(attempts):
        try:
            return _open_once(pg, group)
        except SessionExpired:
            raise
        except Exception:
            if i == attempts - 1:
                raise
            time.sleep(30)


def _open_once(pg, group: str) -> None:
    pg.goto(MESSENGER, timeout=90000)
    time.sleep(5)
    if "accounts." in pg.url or "/login" in pg.url:
        raise SessionExpired(pg.url)
    g = pg.get_by_text(group, exact=True).first
    try:
        g.wait_for(timeout=40000)
    except Exception:
        pg.keyboard.press("Meta+K")
        time.sleep(1)
        pg.keyboard.type(group)
        time.sleep(4)
        g = pg.get_by_text(group, exact=True).first
        g.wait_for(timeout=30000)
        g.click()
        time.sleep(1)
        pg.keyboard.press("Escape")
    else:
        g.click()
    time.sleep(6)
    if OFFLINE.search(pg.inner_text("body")[:5000]):
        raise RuntimeError("Feishu offline banner")


def read_group(pg, group: str, last_id: int, backfill_steps: int) -> list[dict]:
    """Messages with id > last_id, oldest first. Scrolls up until last_id (or the top /
    the step limit) is on screen."""
    open_group(pg, group)
    got: dict[str, dict] = {}
    lst = pg.locator(".messageList").first
    box = lst.bounding_box()
    still = 0
    steps = backfill_steps if last_id == 0 else 200
    for _ in range(steps):
        before = len(got)
        for it in pg.evaluate(_JS_ITEMS):
            if it["id"].isdigit():
                got.setdefault(it["id"], it)
        if last_id and got and min(int(i) for i in got) <= last_id:
            break
        still = still + 1 if len(got) == before else 0
        if still >= 6:  # top of history
            break
        pg.mouse.move(box["x"] + box["width"] / 2, box["y"] + 200)
        pg.mouse.wheel(0, -700)
        time.sleep(1.2 if still < 3 else 3)
    out, name = [], ""
    for i in sorted(got, key=int):
        it = got[i]
        name = it["name"] or name
        if int(i) <= last_id:
            continue
        out.append({"group": group, "id": i, "time": msg_time(i), "sender": "我" if it["self"] else name,
                    "self": it["self"], "text": it["text"], "links": it["links"],
                    "kind": _kind(it["cls"])})
    return out


def msg_time(msg_id: str) -> str:
    """Feishu message ids carry the send time (unix seconds) in their top 32 bits."""
    return datetime.fromtimestamp(int(msg_id) >> 32).strftime("%Y-%m-%d %H:%M")


def _kind(cls: str) -> str:
    for k in ("card-message", "file-message", "im-image-message", "text-message", "post-message"):
        if k in cls:
            return k.replace("-message", "").replace("im-", "")
    return "other"


def scan(backfill_steps: int = 40, only: str | None = None) -> dict[str, list[dict]]:
    from playwright.sync_api import sync_playwright
    if not SESSION.exists():
        raise SessionExpired(f"no session file {SESSION}")
    st = load_state()
    res: dict[str, list[dict]] = {}
    raw = STATE_DIR / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(SESSION), viewport={"width": 1500, "height": 1000})
        pg = ctx.new_page()
        try:
            for g in GROUPS:
                if only and g != only:
                    continue
                last = int(st.get(g, {}).get("last_id", 0))
                try:
                    msgs = read_group(pg, g, last, backfill_steps)
                except SessionExpired:
                    raise
                except Exception as ex:  # one bad group must not stop the others
                    print(f"WARN {g}: {ex}", file=sys.stderr)
                    pg.screenshot(path=str(STATE_DIR / f"fail_{datetime.now():%Y%m%d-%H%M}.png"))
                    continue
                res[g] = msgs
                if msgs:
                    with open(raw / f"{g}.jsonl", "a") as f:
                        for m in msgs:
                            f.write(json.dumps(m, ensure_ascii=False) + "\n")
                    st[g] = {"last_id": max(int(m["id"]) for m in msgs),
                             "last_run": datetime.now().isoformat(timespec="minutes")}
                    save_state(st)
                print(f"{g}: {len(msgs)} new")
            if not only:
                from services.feishu_groups import trading_scan
                try:
                    print(f"trading: {trading_scan.scan_groups(pg, st)}")
                except SessionExpired:
                    raise
                except Exception as ex:  # noqa: BLE001 - never stops the 资管 groups
                    print(f"WARN trading groups: {ex}", file=sys.stderr)
                save_state(st)
            ctx.storage_state(path=str(SESSION))  # keep refreshed cookies
        finally:
            br.close()
    return res


if __name__ == "__main__":
    a = sys.argv
    n = int(a[a.index("--backfill-steps") + 1]) if "--backfill-steps" in a else 40
    g = a[a.index("--group") + 1] if "--group" in a else None
    r = scan(n, g)
    print(json.dumps({k: len(v) for k, v in r.items()}, ensure_ascii=False))
