"""Send ONE approved reply draft as the owner. Run only after the owner approves the draft
by number in a Claude session ("send 3", optionally with an edited text).

Usage: python send.py <draft_no> [--text "edited text"] [--dry-run]
  --dry-run: open the group and locate the message box only (types nothing).

Posts exactly the draft text (or --text) as a plain message in the draft's group — only
groups in SENDABLE; the bot feed is excluded. Verifies the message appears as the
owner's own latest message, screenshots it, and marks the draft sent in drafts.json.
"""
from __future__ import annotations

import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups.scan import SESSION, STATE_DIR, open_group  # noqa: E402

SENDABLE = {"资产管理部门群", "资产管理决策"}
DRAFTS = STATE_DIR / "drafts.json"


def main() -> int:
    a = sys.argv
    no = int(a[1])
    text_override = a[a.index("--text") + 1] if "--text" in a else None
    dry = "--dry-run" in a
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
            if dry:
                print(f"DRY-RUN ok: message box found in {d['group']}; would send: {text}")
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
            ok = text[:20] in got.replace("\n", "")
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
