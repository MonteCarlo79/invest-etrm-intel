"""Lane-05 Feishu scan (launchd ai.pjh-etrm.feishu-groups): 资产管理 groups + drive folder + dashboards.

Each run: new messages in the groups (scan.py) -> export docs linked in them + new files in the
groups' Files tab -> Codex summary + reply drafts (summarize.py) -> lane note + drafts queue.
First run of the day (the 08:30 slot) also syncs the 资产管理部_内部共享 folder and snapshots the
dashboards (drive_dash.py). Docs linked in the groups go to the KB when STATE_DIR/kb_enabled exists;
the day's note goes there only when STATE_DIR/kb_summary_enabled exists (off since 2026-12-15, owner).
Nothing is ever sent from here: replies go out only via send.py after the owner approves.

Usage: python run.py [--daily] [--no-llm]
"""
from __future__ import annotations

import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups import scan as sc  # noqa: E402
from services.feishu_groups.drive_dash import LANE, snapshot_dash, sync_folder  # noqa: E402

STATE_DIR = sc.STATE_DIR
H = sc.SESSION.parent
NOTE_DIR = LANE / "feishu_scan"
KB_FLAG = STATE_DIR / "kb_enabled"  # docs linked in the groups -> KB
SUMMARY_KB_FLAG = STATE_DIR / "kb_summary_enabled"  # the daily note -> KB; off since 2026-12-15 (owner)
DOC_KINDS = re.compile(r"feishu\.cn/(docx|docs|wiki|sheets|base|file|slides)/")
SKIP_DOCS = ("H3YubVaaQaSN2psyhalcGXMMnjh",)  # the 转商/电许/涉网 Base: snapshotted by drive_dash, Confidential


def notify(msg: str) -> None:
    subprocess.run(["osascript", "-e", f'display notification "{msg}" with title "资管飞书扫描"'],
                   timeout=10, check=False)


def log(msg: str) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    with open(STATE_DIR / "run.log", "a") as f:
        f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}\n")


def fetch_docs(msgs: dict[str, list[dict]], st: dict) -> list[Path]:
    """Export Feishu docs linked in the new messages (once per URL) into the lane inbox."""
    from playwright.sync_api import sync_playwright
    from services.feishu_ingest import export as ex
    seen = set(st.get("_docs", []))
    todo = []
    for g, ms in msgs.items():
        for m in ms:
            for u in m["links"]:
                base = u.split("?")[0].split("#")[0]
                if DOC_KINDS.search(base) and base not in seen and not any(s in base for s in SKIP_DOCS):
                    todo.append((g, base))
                    seen.add(base)
    if not todo:
        return []
    out, inbox = [], LANE / "inbox/feishu_groups" / f"{datetime.now():%Y%m%d}"
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(sc.SESSION), accept_downloads=True,
                             viewport={"width": 1400, "height": 1000})
        try:
            for g, u in todo:
                r = ex.export_one(ctx, u, f"资管群/{g}")
                log(f"doc {u}: {r[:160]}")
                if not r.startswith("OK "):
                    continue
                rel = r[3:].rsplit(" (", 1)[0].strip()
                src = ex.OUT / rel
                inbox.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, inbox / src.name)
                out.append(inbox / src.name)
                if KB_FLAG.exists():  # registered = picked up by the platform's stage_ingest.py
                    with open(H / "logs/export_results_groups.jsonl", "a") as fh:
                        fh.write(json.dumps({"path": f"资管群/{g}", "name": src.name, "kind": "docx", "url": u,
                                             "result": r}, ensure_ascii=False) + "\n")
        finally:
            ctx.storage_state(path=str(sc.SESSION))
            br.close()
    st["_docs"] = sorted(seen)
    return out


def group_files(st: dict, groups: list[str] | None = None, inbox: Path | None = None, opener=None) -> list[Path]:
    """New entries of each group's Files tab (any file type) -> lane inbox. Defaults: the 资管 groups into the
    lane-05 inbox; the lane-01 trading groups pass their own inbox and trading_scan.open_group (no typing)."""
    from playwright.sync_api import sync_playwright
    from services.wecom_nominations import feishu_fetch as ff
    seen = set(st.get("_files", []))
    out, inbox = [], inbox or LANE / "inbox/feishu_groups" / f"{datetime.now():%Y%m%d}"
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(sc.SESSION), accept_downloads=True,
                             viewport={"width": 1500, "height": 950})
        pg = ctx.new_page()
        try:
            for g in groups or sc.GROUPS:
                if g.startswith("运维管理部"):  # bot feed: no files
                    continue
                try:
                    (opener or sc.open_group)(pg, g)
                    pg.locator("button:has(svg[data-icon='HistorySearchOutlined'])").first.click()
                    time.sleep(3)
                    pg.get_by_text("Files", exact=True).first.click()
                    time.sleep(5)
                    left = pg.get_by_text("Search in chat", exact=True).first.bounding_box()["x"] - 30
                except sc.SessionExpired:
                    raise
                except Exception as e:  # noqa: BLE001 - next run picks it up
                    log(f"files tab {g}: {str(e)[:200]}")
                    continue
                names = pg.locator(r"text=/\.(xlsx|xls|docx|doc|pptx|ppt|pdf|zip|rar|csv|txt)\s*$/i")
                for i in range(min(names.count(), 30)):
                    el = names.nth(i)
                    try:
                        b = el.bounding_box(timeout=5000)
                    except Exception:  # noqa: BLE001 - row scrolled out / re-rendered
                        continue
                    if not b or b["x"] < left:
                        continue
                    row = ff._row_of(el)
                    key = g + "|" + ff.row_key(row.inner_text())
                    if key in seen:
                        continue
                    try:
                        d = ff._download(pg, el, row, left)
                        if d is None:
                            raise RuntimeError("no Download item")
                        inbox.mkdir(parents=True, exist_ok=True)
                        dest = ff.unique_dest(inbox, d.suggested_filename)
                        d.save_as(str(dest))
                        out.append(dest)
                        seen.add(key)
                    except Exception as e:  # noqa: BLE001
                        log(f"file {key[:80]}: {e}")
                    pg.keyboard.press("Escape")
                    time.sleep(1)
        finally:
            ctx.storage_state(path=str(sc.SESSION))
            br.close()
    st["_files"] = sorted(seen)
    return out


def write_note(summary: str, drafts: list[dict], counts: dict, dash: dict | None, folder: dict | None) -> Path:
    NOTE_DIR.mkdir(parents=True, exist_ok=True)
    note = NOTE_DIR / f"资管群_{datetime.now():%Y%m%d}.md"
    head = "" if note.exists() else f"# 资管飞书扫描 {datetime.now():%Y-%m-%d}\n\n来源：飞书 资产管理部门群、资产管理决策、运维管理部 转商电许涉网日报；资产管理部_内部共享 文件夹；资产管理驾驶舱、转商电许涉网跟踪 看板。\n"
    meta = "新消息 " + "，".join(f"{g} {n}" for g, n in counts.items())
    if folder and not folder.get("skipped"):
        meta += f"；文件夹新/改 {folder.get('picked', 0)}"
    if dash:
        meta += f"；看板变化 {dash.get('diff_lines', 0)} 行"
    body = f"\n## {datetime.now():%H:%M}\n\n_{meta}_\n\n{summary or '无新内容。'}\n"
    if drafts:
        body += "\n**回复草稿**（在 Codex 会话里说「发 N」才会发送）：" + "".join(
            f"\n- [{d['no']}] {d['group']} → {d['to']}：{d['text']}" for d in drafts) + "\n"
    with open(note, "a") as f:
        f.write(head + body)
    return note


def queue_drafts(new: list[dict]) -> list[dict]:
    f = STATE_DIR / "drafts.json"
    allq = json.loads(f.read_text()) if f.exists() else []
    n = max((d["no"] for d in allq), default=0)
    from services.feishu_groups.send import SENDABLE
    added = []
    seen = {(d["group"], d.get("reply_to_id")) for d in allq}
    for d in new:
        key = (d.get("group"), d.get("reply_to_id"))
        if not key[1] or key in seen:
            continue
        seen.add(key)
        if d.get("group") not in SENDABLE:  # scan-only groups: no drafts
            log(f"draft dropped (group not sendable): {d.get('group')}")
            continue
        n += 1
        added.append(dict(d, no=n, status="pending", created=datetime.now().isoformat(timespec="minutes")))
    allq += added
    f.write_text(json.dumps(allq, ensure_ascii=False, indent=1))
    pend = [d for d in allq if d["status"] == "pending"]
    md = ["# 待批准的回复草稿", "", "在 Codex 会话里说「发 N」（可附修改后的文字）才会发送。发送后状态改为 sent。", ""]
    md += [f"## [{d['no']}] {d['group']} → {d['to']}（{d['created']}）\n\n> {d['text']}\n\n理由：{d['why']}\n"
           for d in pend]
    (NOTE_DIR / "drafts.md").write_text("\n".join(md))
    return added


def kb_handoff() -> None:
    """Today's note -> KB (via the platform's stage_ingest), minus dashboard sections (Confidential Base)."""
    note = NOTE_DIR / f"资管群_{datetime.now():%Y%m%d}.md"
    if not (SUMMARY_KB_FLAG.exists() and note.exists()):
        return
    text = re.sub(r"\*\*看板变化\*\*.*?(?=\n- \*\*|\n\*\*|\n## |\Z)", "", note.read_text(), flags=re.S)
    text = re.sub(r"\n\*\*回复草稿\*\*.*?(?=\n## |\Z)", "", text, flags=re.S)
    day = datetime.now().strftime("%Y-%m-%d")
    dest = H / "downloads" / day / "资管群" / f"资管群_{datetime.now():%Y%m%d}.txt"
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(text)
    with open(H / "logs/export_results_groups.jsonl", "a") as fh:
        fh.write(json.dumps({"path": "资管群", "name": dest.name, "kind": "file", "url": f"local:{dest.name}",
                             "result": f"OK 资管群/{dest.name} (local)"}, ensure_ascii=False) + "\n")


def main() -> int:
    from services.wecom_nominations.run_daily import wait_for_network
    lock = open(STATE_DIR / "run.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("previous run still going; exit")
        return 0
    if not wait_for_network():
        log("no network; exit")
        return 2
    now = datetime.now()
    daily = "--daily" in sys.argv or now.hour == 8
    try:
        new = sc.scan(backfill_steps=int(os.environ.get("FEISHU_SCAN_BACKFILL", "40")))
        # messages wait in pending.json until a summary has been written for them
        pf = STATE_DIR / "pending.json"
        msgs = json.loads(pf.read_text()) if pf.exists() else {}
        for g, ms in new.items():
            msgs.setdefault(g, []).extend(ms)
        pf.write_text(json.dumps(msgs, ensure_ascii=False))
        st = sc.load_state()
        files = fetch_docs(msgs, st) + group_files(st)
        try:  # 储能交易小组 files -> lane 01 inbox; never part of the lane-05 summary
            from services.feishu_groups import trading_scan
            group_files(st, sc.TRADING_GROUPS, LANE.parent / "01_trading/inbox/储能交易小组" / f"{now:%Y%m%d}",
                        trading_scan.open_group)
        except sc.SessionExpired:
            raise
        except Exception as e:  # noqa: BLE001
            log(f"trading group files: {e}")
        sc.save_state({**sc.load_state(), "_docs": st.get("_docs", []), "_files": st.get("_files", [])})
        dash = folder = None
        diff = ""
        if daily:
            try:
                folder = sync_folder()
                for rel in folder.get("copied", []):
                    files.append(LANE / "inbox/feishu_drive" / f"{now:%Y%m%d}" / Path(rel).name)
            except Exception as e:  # noqa: BLE001
                log(f"folder: {e}")
            try:
                dash = snapshot_dash()
                diff = Path(dash["dir"], "diff.txt").read_text()
            except Exception as e:  # noqa: BLE001
                log(f"dash: {e}")
        counts = {g: len(v) for g, v in msgs.items()}
        log(f"scan {counts} files {len(files)} folder {folder} dash {dash and dash['diff_lines']}")
        if "--no-llm" in sys.argv:
            return 0
        from services.feishu_groups.summarize import summarize
        voice = (NOTE_DIR / "voice.md").read_text() if (NOTE_DIR / "voice.md").exists() else ""
        res = summarize(msgs, diff, files, voice)
        if now.hour >= 21:  # lane-01 feed covers the whole day, so it runs even with no new messages
            try:
                from services.feishu_groups.trading_feed import trading_feed
                log(f"trading feed {trading_feed()}")
            except Exception as e:  # noqa: BLE001
                log(f"trading feed: {e}")
        if now.hour >= 21 or now.hour == 8:  # 储能交易小组 note (lane 01): today at 21:00; yesterday redone in the morning if late posts
            try:
                from services.feishu_groups import trading_group_feed
                log(f"trading group feed {trading_group_feed.daily_run(now)}")
            except Exception as e:  # noqa: BLE001
                log(f"trading group feed: {e}")
        if not res["summary_md"] and not files and not diff.strip():
            pf.unlink(missing_ok=True)
            return 0
        added = queue_drafts(res["drafts"])
        note = write_note(res["summary_md"], added, counts, dash, folder)
        pf.unlink(missing_ok=True)
        if now.hour >= 21:
            kb_handoff()
        n = sum(counts.values())
        if n or files or added:
            notify(f"{n} 条新消息，{len(files)} 个文件" + (f"，{len(added)} 条回复草稿待批" if added else ""))
        log(f"note {note.name}, drafts +{len(added)}")
        return 0
    except sc.SessionExpired:
        notify("飞书登录过期 - 运行 services/feishu_ingest/login.py 扫码")
        log("session expired")
        return 2
    except Exception:  # noqa: BLE001
        log("FAIL " + traceback.format_exc()[-1500:])
        notify("资管飞书扫描失败 - 见 ~/feishu-scan/run.log")
        return 1


if __name__ == "__main__":
    sys.exit(main())
