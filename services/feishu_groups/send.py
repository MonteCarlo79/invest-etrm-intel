"""Send ONE approved reply draft as the owner. Run only after the owner approves the draft
by number in a Claude session ("send 3", optionally with an edited text).

Usage: python send.py <draft_no> [--text "edited text"] [--dry-run] [--plain]
  --dry-run: open the group, find the original message, open Reply, then Escape (types nothing).

Posts exactly the draft text (or --text) as a quote-reply to the draft's reply_to_id message
(scroll to it, right-click, Reply), only in groups in SENDABLE; the bot feed is excluded.
If the original message or the Reply item cannot be found, nothing is posted (--plain to
send as a plain message instead). Verifies the message appears as the owner's own latest
message carrying the quote, screenshots it, and marks the draft sent in drafts.json.
"""
from __future__ import annotations

import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups.scan import SESSION, STATE_DIR, open_group  # noqa: E402

SENDABLE = {"资产管理部门群", "资产管理决策", "资管交易运维产品沟通群"}  # owner 2026-12-12: 3rd group added
DRAFTS = STATE_DIR / "drafts.json"


def open_reply(pg, msg_id: str) -> bool:
    """Scroll the chat until message msg_id is rendered, right-click it, click Reply."""
    lst = pg.locator(".messageList").first
    box = lst.bounding_box()
    el = pg.locator(f'[id="{msg_id}"]')
    for _ in range(150):
        if el.count():
            break
        pg.mouse.move(box["x"] + box["width"] / 2, box["y"] + 200)
        pg.mouse.wheel(0, -700)
        time.sleep(1.2)
    if not el.count():
        return False
    el.first.scroll_into_view_if_needed()
    time.sleep(1)
    # right-click the text, not an image: on an image Feishu shows the image menu (no Reply)
    tgt = el.first.locator("span.text-only, .message-text").last
    if not tgt.count():
        tgt = el.first.locator(".message-content, .message-section-left").first
    (tgt if tgt.count() else el.first).click(button="right")
    time.sleep(1.2)
    item = pg.get_by_text(re.compile(r"^(Reply|回复)$")).first
    if not item.count():
        pg.keyboard.press("Escape")
        return False
    item.click()
    time.sleep(1.5)
    return True


def clear_box(pg, box) -> None:
    """Leave no draft behind (Feishu syncs input drafts to the owner's other devices):
    empty the editor and close the quote bar."""
    box.click()
    pg.keyboard.press("Meta+A")
    pg.keyboard.press("Backspace")
    time.sleep(0.5)
    for _ in range(3):
        x = pg.locator("[class*='reply'] svg[data-icon='CloseOutlined'], [class*='quote'] svg[data-icon='CloseOutlined']")
        if not x.count():
            break
        x.first.click()
        time.sleep(0.5)
    time.sleep(1)


def main() -> int:
    a = sys.argv
    no = int(a[1])
    text_override = a[a.index("--text") + 1] if "--text" in a else None
    dry = "--dry-run" in a
    plain = "--plain" in a
    drafts = json.loads(DRAFTS.read_text())
    d = next((x for x in drafts if x["no"] == no), None)
    if d is None:
        sys.exit(f"no draft {no}")
    if d.get("status") == "sent":
        sys.exit(f"draft {no} already sent at {d['sent_at']}")
    if d["group"] not in SENDABLE:
        sys.exit(f"group {d['group']!r} is not sendable")
    text = (text_override or d["text"]).strip()
    from playwright.sync_api import sync_playwright
    shots = STATE_DIR / "sent"
    shots.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(SESSION), viewport={"width": 1500, "height": 1000})
        pg = ctx.new_page()
        try:
            open_group(pg, d["group"])
            box = pg.locator("[data-slate-editor='true']").last
            box.wait_for(timeout=30000)
            quoted = False
            if not plain:
                if not d.get("reply_to_id") or not open_reply(pg, d["reply_to_id"]):
                    pg.screenshot(path=str(shots / f"draft{no}_noreply_{datetime.now():%Y%m%d-%H%M}.png"))
                    sys.exit(f"NOT SENT: could not open Reply on message {d.get('reply_to_id')} (use --plain to override)")
                quoted = True
            if dry:
                pg.screenshot(path=str(shots / f"draft{no}_dryrun_{datetime.now():%Y%m%d-%H%M}.png"))
                clear_box(pg, box)
                print(f"DRY-RUN ok: {'Reply opened on ' + d['reply_to_id'] if quoted else 'plain'} in {d['group']}; would send: {text}")
                return 0
            box.click()
            pg.keyboard.insert_text(text)
            time.sleep(1)
            pg.keyboard.press("Enter")
            time.sleep(5)
            mine = pg.locator(".js-message-item.message-self").last
            got = mine.inner_text() if mine.count() else ""
            shot = shots / f"draft{no}_{datetime.now():%Y%m%d-%H%M}.png"
            pg.screenshot(path=str(shot))
            ok = text[:20] in got.replace("\n", "") and (not quoted or "Reply to" in got or "回复" in got)
            d.update(status="sent" if ok else "unverified", sent_at=datetime.now().isoformat(timespec="minutes"),
                     sent_text=text, screenshot=str(shot))
            DRAFTS.write_text(json.dumps(drafts, ensure_ascii=False, indent=1))
            print(("SENT" if ok else "UNVERIFIED (check screenshot)") + f" draft {no} -> {d['group']}: {shot}")
            ctx.storage_state(path=str(SESSION))
            return 0 if ok else 1
        finally:
            br.close()


if __name__ == "__main__":
    sys.exit(main())
