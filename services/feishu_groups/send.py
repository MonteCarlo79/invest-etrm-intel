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

import fcntl
import json
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups.scan import SESSION, STATE_DIR, open_group  # noqa: E402

SENDABLE = {"资产管理部门群", "资产管理决策", "资管交易运维产品沟通群"}  # owner 2026-12-12: 3rd group added
DRAFTS = STATE_DIR / "drafts.json"
LOCK = STATE_DIR / "run.lock"  # run.py holds it for a whole scan; drafts.json is only written under it


@contextmanager
def queue_lock(wait_s: float):
    """Hold the scan's lock, waiting up to wait_s for a running scan to finish."""
    f = open(LOCK, "a")
    try:
        deadline, told = time.monotonic() + wait_s, False
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("the Feishu scan is still running")
                if not told:
                    print("waiting for the Feishu scan to finish ...", flush=True)
                    told = True
                time.sleep(1)
        yield
    finally:
        f.close()


def record(no: int, **fields) -> None:
    """Mark draft `no` from a fresh read of the queue, so drafts the scan added meanwhile are kept."""
    with queue_lock(1800):
        drafts = json.loads(DRAFTS.read_text())
        d = next((x for x in drafts if x["no"] == no), None)
        if d is None:
            raise LookupError(f"draft {no} is no longer in {DRAFTS}")
        d.update(fields)
        tmp = DRAFTS.with_suffix(".tmp")
        tmp.write_text(json.dumps(drafts, ensure_ascii=False, indent=1))
        tmp.replace(DRAFTS)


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


MENTION = re.compile(r"@([^@()\n]+?) \(([\w.\-]+)\)")  # "@Ning (ning.zhang11)" -> real @-mention


def type_text(pg, text: str) -> list[str]:
    """Type text into the focused editor; each "@Name (handle)" becomes a real mention picked from
    Feishu's suggestion list. Returns the handles mentioned. Raises if a mention can't be resolved."""
    handles, pos = [], 0
    for m in MENTION.finditer(text):
        if text[pos:m.start()]:
            pg.keyboard.insert_text(text[pos:m.start()])
        handle = m.group(2)
        pg.keyboard.type("@" + handle, delay=100)
        opt = pg.locator(".lark-mention-box .mention-suggestion").filter(
            has=pg.locator(".mention-suggestion_name", has_text=f"({handle})"))
        try:
            opt.first.wait_for(timeout=8000)
        except Exception:  # noqa: BLE001
            pg.keyboard.press("Escape")
            raise RuntimeError(f"mention not found in suggestion list: {handle}")
        opt.first.click()
        time.sleep(0.6)
        handles.append(handle)
        pos = m.end()
        if text[pos:pos + 1] == " ":  # Feishu adds a space after the mention
            pos += 1
    if text[pos:]:
        pg.keyboard.insert_text(text[pos:])
    return handles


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
    try:
        with queue_lock(900):
            drafts = json.loads(DRAFTS.read_text())
    except TimeoutError:
        sys.exit("NOT SENT: the Feishu scan is still running; try again in a few minutes")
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
            box.click()
            try:
                handles = type_text(pg, text)
            except RuntimeError as e:
                clear_box(pg, box)
                sys.exit(f"NOT SENT: {e}")
            time.sleep(1)
            if dry:
                pg.screenshot(path=str(shots / f"draft{no}_dryrun_{datetime.now():%Y%m%d-%H%M}.png"))
                clear_box(pg, box)
                print(f"DRY-RUN ok: {'Reply opened on ' + d['reply_to_id'] if quoted else 'plain'} in {d['group']}; "
                      f"mentions {handles}; would send: {text}")
                return 0
            pg.keyboard.press("Enter")
            time.sleep(5)
            mine = pg.locator(".js-message-item.message-self").last
            got = mine.inner_text() if mine.count() else ""
            shot = shots / f"draft{no}_{datetime.now():%Y%m%d-%H%M}.png"
            pg.screenshot(path=str(shot))
            body = MENTION.sub("", text).strip()
            ok = (body[:15] in got.replace("\n", "") and (not quoted or "Reply to" in got or "回复" in got)
                  and all(mine.locator(".mention", has_text=f"({h})").count() for h in handles))
            try:
                record(no, status="sent" if ok else "unverified", sent_at=datetime.now().isoformat(timespec="minutes"),
                       sent_text=text, screenshot=str(shot))
            except (TimeoutError, LookupError) as e:
                print(f"SENT BUT NOT RECORDED ({e}): mark draft {no} as sent in {DRAFTS} before anyone sends it again: {shot}")
                return 1
            print(("SENT" if ok else "UNVERIFIED (check screenshot)") + f" draft {no} -> {d['group']}: {shot}")
            ctx.storage_state(path=str(SESSION))
            return 0 if ok else 1
        finally:
            br.close()


if __name__ == "__main__":
    sys.exit(main())
