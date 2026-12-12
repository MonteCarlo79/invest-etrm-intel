"""Daily: the 资产管理部_内部共享 drive folder + the 资产管理驾驶舱 app (read-only).

Folder: list it with the KB sync's own list_folder.py, export new / changed files with
export.py (same logs, so the platform's stage_ingest.py still sends them to the KB as
before), and copy the fresh exports into the lane inbox. Takes the KB sync's
weekly.lock so the two never drive Feishu at the same time.

Dashboards (资产管理驾驶舱 app, 转商/电许/涉网 Base): open each page headlessly, save its
text + a screenshot under STATE_DIR/dash/<date>/<dashboard>/, and diff against the previous
snapshot.

Usage: python drive_dash.py [folder|dash]
"""
from __future__ import annotations

import difflib
import fcntl
import json
import os
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))
from services.feishu_ingest import weekly_sync as ws  # noqa: E402

FOLDER = {"url": "https://envision-energy.feishu.cn/drive/folder/YPazfUGaBli1HbdyhKjcEmjPnGh",
          "name": "资产管理部_内部共享", "exclude": ["资产管理部（征求意见稿）"]}
# name -> (url, sidebar pages to click; [] = the landing view only)
DASHES = {
    "资产管理驾驶舱": ("https://envision-energy.feishu.cn/app/NisybHHYgaprY3sOvO2cWX3Innb",
                ["首页", "资产清单", "营收总览", "储能经营", "储能单站", "风机经营", "风机单站",
                 "风机", "储能", "双细则-广西", "结算单拆解"]),
    # the 运维管理部 daily bot card links here; the card itself carries no content.
    # Marked Confidential in Feishu: snapshots stay local, never go to the KB.
    "转商电许涉网跟踪": ("https://envision-energy.feishu.cn/base/H3YubVaaQaSN2psyhalcGXMMnjh",
                 ["综合看板", "项目总览", "涉网试验总览", "涉网试验分项进展", "电许总览", "电许分项进展",
                  "转商总览", "转商分项进展"]),
}
STATE_DIR = Path(os.environ.get("FEISHU_SCAN_HOME", Path.home() / "feishu-scan"))
LANE = Path(os.environ.get(
    "LANE05_DIR",
    Path.home() / "Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/work/05_asset_management"))


def sync_folder() -> dict:
    """New/changed files of the folder -> exported (KB pending as before) + copied to the lane inbox."""
    lock = open(ws.H / "logs/weekly.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return {"skipped": "KB sync running"}
    now = datetime.now()
    wk = STATE_DIR / f"folder/{now:%Y-%m-%d}"
    wk.mkdir(parents=True, exist_ok=True)
    prev = sorted(p for p in (STATE_DIR / "folder").glob("*/tree.json") if p.parent != wk)
    prev_tree = json.load(open(prev[-1])) if prev else []
    raw = ws.list_tree(FOLDER["url"], 8, "", wk / "tree.json", prev_tree)
    tree = [dict(x, path="/".join(filter(None, [FOLDER["name"], x["path"]]))) for x in raw
            if x["name"] not in FOLDER["exclude"]]
    done = ws.exported()
    picks = []
    for x in tree:
        if x["kind"] == "folder" or ws.UNSUPPORTED.search(x["name"]):
            continue
        mod = ws.parse_modified(x.get("modified", ""), now)
        if x["url"] not in done or (mod and mod.timestamp() > done[x["url"]] + 60):
            picks.append(x)
    json.dump(picks, open(wk / "selected.json", "w"), ensure_ascii=False, indent=1)
    if not picks:
        return {"listed": len(tree), "picked": 0, "copied": []}
    ex = ws.export(picks, wk)
    copied = []
    inbox = LANE / "inbox/feishu_drive" / f"{now:%Y%m%d}"
    for log in wk.glob("export_*.log"):
        for line in open(log):
            if line.startswith("OK "):
                rel = line[3:].rsplit(" (", 1)[0].strip()
                src = ws.H / "downloads" / f"{now:%Y-%m-%d}" / rel
                if src.exists():
                    inbox.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, inbox / src.name)
                    copied.append(rel)
    return {"listed": len(tree), "picked": len(picks), "export": ex, "copied": copied}


def snapshot_dash() -> dict:
    """Text + screenshot of every dashboard page; diff vs the previous snapshot."""
    from playwright.sync_api import sync_playwright
    from services.feishu_groups.scan import SESSION, SessionExpired
    day = datetime.now().strftime("%Y-%m-%d")
    root = STATE_DIR / "dash"
    texts: dict[str, str] = {}  # "<dashboard>/<page>" -> text
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(SESSION), viewport={"width": 1600, "height": 1100})
        pg = ctx.new_page()
        try:
            for dash, (url, pages) in DASHES.items():
                out = root / day / dash
                out.mkdir(parents=True, exist_ok=True)
                pg.goto(url, timeout=90000)
                time.sleep(10)
                if "accounts." in pg.url or "/login" in pg.url:
                    raise SessionExpired(pg.url)
                for name in pages or ["landing"]:
                    if pages:
                        el = pg.get_by_text(name, exact=True).first
                        if not el.count():
                            continue
                        el.click()
                        time.sleep(8)
                    t = pg.inner_text("body")
                    texts[f"{dash}/{name}"] = t
                    (out / f"{name}.txt").write_text(t)
                    pg.screenshot(path=str(out / f"{name}.png"), full_page=True)
        finally:
            br.close()
    prev = sorted(d for d in root.glob("*") if d.is_dir() and d.name < day)
    diff = []
    if prev:
        for key, t in texts.items():
            old = prev[-1] / f"{key}.txt"
            if old.exists():
                diff += list(difflib.unified_diff(old.read_text().splitlines(), t.splitlines(),
                                                  f"{prev[-1].name}/{key}", f"{day}/{key}", n=0, lineterm=""))
    (root / day / "diff.txt").write_text("\n".join(diff))
    return {"pages": list(texts), "diff_lines": len(diff), "dir": str(root / day)}


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "dash"
    print(json.dumps(sync_folder() if what == "folder" else snapshot_dash(), ensure_ascii=False, default=str))
