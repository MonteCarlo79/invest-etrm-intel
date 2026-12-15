"""Feishu group-file downloader for 蒙西 nomination files (from 2026-12-01).

The daily nomination workbooks move from the WeCom group to the Feishu group
资产管理-储能场站日报群 on 2026-12-01 (November's files stay in WeCom). WeCom is
read from the desktop client's cache; there is no Feishu desktop client on the
Mac, so this drives the Feishu web messenger with the session the KB ingest
already keeps (~/feishu-ingest/state.json, refreshed by services/feishu_ingest/
login.py — QR scan when it expires).

Path: messenger → group → "Search in chat" (HistorySearchOutlined icon) →
Files tab → every .xlsx/.xls entry not downloaded before. Downloads land in
FEISHU_ROOT/YYYY-MM/ with the original filename; a repeat upload of the same
name becomes name(N).ext, the convention the WeCom cache uses, so the collector
classifies and versions both sources the same way.

Row DOM was not observable before the first file was posted (the group was
empty on 2026-11-30), so rows are found by their filename text inside the
search panel and the download control by label/icon, with a preview-window
fallback. Every run saves a screenshot + panel HTML under FEISHU_ROOT/logs/
for checking the first live runs.
"""
from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import time
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

logger = logging.getLogger(__name__)

GROUP = "资产管理-储能场站日报群"
MESSENGER = "https://envision-energy.feishu.cn/next/messenger/"
SESSION = Path(os.environ.get("FEISHU_INGEST_HOME", Path.home() / "feishu-ingest")) / "state.json"
# Local (non-OneDrive) drop folder: launchd cannot read dataless OneDrive files.
FEISHU_ROOT = Path(os.environ.get(
    "FEISHU_NOMINATION_DROP",
    Path.home() / "Library/Application Support/bess-platform/feishu-files"))
SEEN_FILE = FEISHU_ROOT / ".seen.json"
FILE_RE = re.compile(r"\.(xlsx|xls)\s*$", re.I)
_DOWNLOAD_HINT = re.compile(r"download|下载", re.I)
# Feishu's own offline banner (the China link drops for minutes at a time). A
# Files list read while it shows can be empty or partial — never trust it.
_OFFLINE = re.compile(r"No internet connection|Loading failed|网络连接不可用|加载失败")


class SessionExpired(RuntimeError):
    pass


def _notify(msg: str) -> None:
    try:
        subprocess.run(["osascript", "-e",
                        f'display notification "{msg}" with title "Feishu nominations"'],
                       timeout=10, check=False)
    except Exception:
        pass


def _load_seen() -> set[str]:
    try:
        return set(json.loads(SEEN_FILE.read_text()))
    except Exception:
        return set()


def _save_seen(seen: set[str]) -> None:
    SEEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    SEEN_FILE.write_text(json.dumps(sorted(seen), ensure_ascii=False, indent=0))


def unique_dest(folder: Path, name: str) -> Path:
    """name.ext, else name(1).ext, name(2).ext … (WeCom cache convention)."""
    dest = folder / name
    stem, suffix = Path(name).stem, Path(name).suffix
    n = 1
    while dest.exists():
        dest = folder / f"{stem}({n}){suffix}"
        n += 1
    return dest


def row_key(row_text: str) -> str:
    """Identity of one posted file: the row's whole text (name + size + sender
    + time), whitespace-collapsed. Two uploads of the same name differ in time."""
    return re.sub(r"\s+", " ", row_text).strip()


# ── Stable identity (2026-12-15) ──────────────────────────────────────────────
# The Files tab shows a relative time label that rolls over (11:06 -> Yesterday -> Dec 10). row_key
# embedded it, so each post was downloaded again whenever its label changed (192 of 204 files had several
# keys; ~3 copies of every 3 MB 武川 schedule). The key is now name|size|sender|post-date, and the seen
# store counts downloads per key, so several same-day posts of one file are each fetched once.

class FileRow(NamedTuple):
    name: str
    size: str
    sender: str
    label: str


_ROW_LEAD = r"^(?P<name>.+?\.[A-Za-z0-9]{2,5})\s+(?P<size>[\d.]+\s*[KMG]?B)\s+"
_ROW_KNOWN = re.compile(_ROW_LEAD + r"(?P<sender>.+?)\s+(?P<label>Yesterday|Today|昨天|今天|\d{1,2}:\d{2}"
                        r"|[A-Z][a-z]{2} \d{1,2}(?:, \d{4})?|\d{1,2}月\d{1,2}日)$")
_ROW_ANY = re.compile(_ROW_LEAD + r"(?P<sender>.+)\s+(?P<label>\S+)$")
_MONTHS = {m: i for i, m in enumerate(
    ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"), start=1)}


def parse_row(text: str) -> FileRow | None:
    """A Files-tab row's text (name, size, sender, time label) — None if it is not a file row."""
    t = re.sub(r"\s+", " ", text or "").strip()
    m = _ROW_KNOWN.match(t) or _ROW_ANY.match(t)
    return FileRow(m["name"], m["size"], m["sender"], m["label"]) if m else None


def label_date(label: str, today: date) -> date | None:
    """Post date of a Files-tab time label, as of `today` (the page load date). None if unreadable."""
    if re.fullmatch(r"\d{1,2}:\d{2}", label) or label in ("Today", "今天"):
        return today
    if label in ("Yesterday", "昨天"):
        return today - timedelta(days=1)
    m = re.fullmatch(r"([A-Z][a-z]{2}) (\d{1,2})(?:, (\d{4}))?", label)
    month_day = (_MONTHS.get(m[1]), int(m[2]), m[3]) if m else None
    if not m:
        m = re.fullmatch(r"(\d{1,2})月(\d{1,2})日", label)
        month_day = (int(m[1]), int(m[2]), None) if m else None
    if not month_day or not month_day[0]:
        return None
    month, day, year = month_day
    try:
        d = date(int(year) if year else today.year, month, day)
    except ValueError:
        return None
    return d.replace(year=d.year - 1) if (not year and d > today) else d


def seen_key(row: FileRow | None, today: date) -> str | None:
    """name|size|sender|post-date (sender without spaces); None when the label is unreadable."""
    d = label_date(row.label, today) if row else None
    if d is None:
        return None
    return f"{row.name}|{row.size}|{re.sub(r'\s+', '', row.sender)}|{d.isoformat()}"


class Seen:
    """Downloads per stable key, stored as {"version": 2, "counts": {...}}."""

    def __init__(self, counts: dict | None = None, path: Path | None = None):
        self.counts: dict[str, int] = dict(counts or {})
        self.path = path

    @classmethod
    def load(cls, path: Path) -> "Seen":
        try:
            data = json.loads(Path(path).read_text())
            counts = data.get("counts", {}) if isinstance(data, dict) else {}
        except Exception:
            counts = {}
        return cls(counts, Path(path))

    def count(self, key: str) -> int:
        return self.counts.get(key, 0)

    def add(self, key: str) -> None:
        self.counts[key] = self.count(key) + 1

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps({"version": 2, "counts": self.counts}, ensure_ascii=False, indent=0))
        tmp.replace(self.path)


def pick_download(keys: list[str | None], seen: Seen, k_max: dict, clicked: dict) -> int | None:
    """Index of the visible row to download next, or None.

    `keys` are the visible rows' stable keys, top (newest) first; None = unreadable or already failed.
    `k_max` keeps the most rows seen at once per key during this run, so a partial view never lowers the
    count. A key needs downloads while k_max exceeds its stored count; its new rows are the top ones, taken
    one per call in order (`clicked` = how many of that key were downloaded in this run)."""
    for k, c in Counter(k for k in keys if k).items():
        if c > k_max.get(k, 0):
            k_max[k] = c
    for k in dict.fromkeys(k for k in keys if k):
        if k_max[k] <= seen.count(k):
            continue
        rows = [i for i, kk in enumerate(keys) if kk == k]
        j = clicked.get(k, 0)
        if j < len(rows):
            return rows[j]
    return None


def _open_files_tab(pg) -> float:
    pg.goto(MESSENGER, timeout=90000)
    time.sleep(5)
    if "accounts." in pg.url or "/login" in pg.url:
        raise SessionExpired(pg.url)
    grp = pg.get_by_text(GROUP, exact=True).first
    try:
        grp.wait_for(timeout=60000)
    except Exception:
        # not in the recent list: search for it
        pg.keyboard.press("Meta+K")
        time.sleep(1)
        pg.keyboard.type(GROUP)
        time.sleep(4)
        grp = pg.get_by_text(GROUP, exact=True).first
        grp.wait_for(timeout=30000)
    grp.click()
    time.sleep(5)
    pg.locator("button:has(svg[data-icon='HistorySearchOutlined'])").first.click()
    time.sleep(3)
    pg.get_by_text("Files", exact=True).first.click()
    time.sleep(5)
    # panel left edge: everything right of the "Search in chat" title
    return pg.get_by_text("Search in chat", exact=True).first.bounding_box()["x"] - 30


def _panel_file_names(pg, left_x: float):
    """Locators of filename texts inside the search panel."""
    out = []
    cands = pg.locator("text=/\\.(xlsx|xls)\\s*$/i")
    for i in range(cands.count()):
        el = cands.nth(i)
        box = el.bounding_box()
        if box and box["x"] >= left_x:
            out.append(el)
    return out


def _row_of(el):
    """The filename's parent holds the whole row (name, size, sender, time) — verified
    on the live Files tab 2026-12-02 (the XPath current() form is XSLT-only and threw)."""
    return el.locator("xpath=..")


def _download(pg, el, row, left_x: float):
    """Hover the row, open its "…" (MoreOutlined) menu, click Download.
    Live menu 2026-12-02: View in Chat / Download / Save to Drive."""
    el.hover()
    time.sleep(0.8)
    box = row.bounding_box() or el.bounding_box()
    more = None
    icons = pg.locator("svg[data-icon='MoreOutlined']")
    for j in range(icons.count()):
        b = icons.nth(j).bounding_box()
        if b and b["x"] >= left_x and box["y"] - 5 <= b["y"] <= box["y"] + box["height"] + 5:
            more = icons.nth(j)
            break
    if more is None:
        return None
    more.click()
    time.sleep(1.0)
    item = pg.get_by_text(re.compile(r"^(Download|下载)$")).first
    if not item.count():
        pg.keyboard.press("Escape")
        return None
    with pg.expect_download(timeout=90000) as dl:
        item.click()
    return dl.value


def fetch(max_files: int = 40) -> dict:
    """Download every Feishu group file not seen before. Returns stats."""
    from playwright.sync_api import sync_playwright
    stats = {"listed": 0, "new": 0, "downloaded": 0, "failed": 0}
    if not SESSION.exists():
        raise SessionExpired(f"no session file {SESSION}")
    seen = _load_seen()
    logs = FEISHU_ROOT / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(SESSION), accept_downloads=True,
                             viewport={"width": 1500, "height": 950})
        pg = ctx.new_page()
        try:
            for attempt in range(3):
                t0 = time.time()
                left_x = _open_files_tab(pg)
                time.sleep(3)
                if not _OFFLINE.search(pg.inner_text("body")):
                    break
                logger.warning("feishu: offline banner after %.0fs (attempt %d) - retrying",
                               time.time() - t0, attempt + 1)
                pg.screenshot(path=str(logs / f"offline_{stamp}_{attempt}.png"))
                time.sleep(30)
            else:
                raise RuntimeError("Feishu web client offline on 3 attempts - file list not trusted")
            logger.info("feishu: Files tab open in %.0fs", time.time() - t0)
            # The list is lazy/virtualised and re-renders after every download, so
            # positional locators go stale: re-query after each download and handle ONE
            # unseen row per pass (matched by its row key), scrolling only when the
            # visible rows are all done; stop after two scrolls that reveal nothing new.
            listed: set[str] = set()
            failed_keys: set[str] = set()
            quiet = 0
            for _ in range(80):
                if not pg.get_by_text("Search in chat", exact=True).count():
                    pg.locator("button:has(svg[data-icon='HistorySearchOutlined'])").first.click()
                    time.sleep(2)
                    pg.get_by_text("Files", exact=True).first.click()
                    time.sleep(3)
                target = None
                before = len(listed)
                for el in _panel_file_names(pg, left_x):
                    row = _row_of(el)
                    try:
                        key = row_key(row.inner_text())
                    except Exception:
                        continue
                    listed.add(key)
                    if (target is None and key not in seen and key not in failed_keys
                            and stats["downloaded"] < max_files):
                        target = (el, row, key)
                if target is not None:
                    el, row, key = target
                    stats["new"] += 1
                    try:
                        d = _download(pg, el, row, left_x)
                        if d is None:
                            raise RuntimeError("no Download item in the row menu")
                        folder = FEISHU_ROOT / datetime.now().strftime("%Y-%m")
                        folder.mkdir(parents=True, exist_ok=True)
                        dest = unique_dest(folder, d.suggested_filename)
                        d.save_as(str(dest))
                        seen.add(key)
                        _save_seen(seen)
                        stats["downloaded"] += 1
                        logger.info("feishu: downloaded %s", dest.name)
                    except Exception as ex:
                        stats["failed"] += 1
                        failed_keys.add(key)
                        logger.warning("feishu: download failed for [%s]: %s", key[:80], ex)
                        try:
                            pg.screenshot(path=str(logs / f"fail_{stamp}_{stats['failed']}.png"))
                        except Exception:
                            pass
                    pg.keyboard.press("Escape")
                    time.sleep(1.0)
                    continue
                quiet = quiet + 1 if len(listed) == before else 0
                if quiet >= 2:
                    break
                pg.mouse.move(left_x + 150, 600)
                pg.mouse.wheel(0, 400)
                time.sleep(1.5)
            stats["listed"] = len(listed)
            pg.screenshot(path=str(logs / f"files_{stamp}.png"))
            if stats["listed"] == 0 or stats["failed"]:
                (logs / f"panel_{stamp}.html").write_text(pg.content())
            ctx.storage_state(path=str(SESSION))  # keep refreshed cookies
        finally:
            br.close()
    return stats


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        print(fetch())
    except SessionExpired as ex:
        _notify("Feishu session expired - run services/feishu_ingest/login.py")
        raise SystemExit(f"session expired: {ex}")
