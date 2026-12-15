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

Since 2026-12-15 one browser session also reads 滨州储能对接群 (山东 滨州 BESS:
clearing results, bid templates; files under BINZHOU_ROOT/files/YYYY-MM/ plus a
manifest.jsonl with each post's date). Both groups are opened by clicking them in
the chat list; the owner pins them in Feishu. Nothing is ever typed into Feishu.
"""
from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import time
from collections import Counter
from dataclasses import dataclass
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
# Outside FEISHU_ROOT: collector.source_files() rglobs that folder for 蒙西 workbooks.
BINZHOU_ROOT = Path(os.environ.get(
    "SHANDONG_BINZHOU_DROP",
    Path.home() / "Library/Application Support/bess-platform/shandong-binzhou"))
FILE_RE = re.compile(r"\.(xlsx|xls)\s*$", re.I)
_DOWNLOAD_HINT = re.compile(r"download|下载", re.I)
# Feishu's own offline banner (the China link drops for minutes at a time). A
# Files list read while it shows can be empty or partial — never trust it.
_OFFLINE = re.compile(r"No internet connection|Loading failed|网络连接不可用|加载失败")
QUIET_SCROLLS = 5   # scrolls (2.5 s apart) with no new Files-tab row before the list counts as complete


class SessionExpired(RuntimeError):
    pass


class GroupNotFound(RuntimeError):
    """The group is not in the chat list (it is never searched for: that would mean typing)."""


@dataclass(frozen=True)
class GroupConfig:
    name: str
    drop_root: Path
    manifest: bool = False       # files under drop_root/files/, one manifest.jsonl line per download
    read_chat: bool = False      # also read the group's messages (bids, efficiency, 调频)
    mirror: Path | None = None   # repo-relative raw-data copy, made only where its parent exists


GROUPS = [
    GroupConfig(GROUP, FEISHU_ROOT),
    GroupConfig("滨州储能对接群", BINZHOU_ROOT, manifest=True, read_chat=True,
                mirror=Path("data/raw/nomination/山东滨州储能/飞书")),
]


def _notify(msg: str) -> None:
    try:
        subprocess.run(["osascript", "-e",
                        f'display notification "{msg}" with title "Feishu nominations"'],
                       timeout=10, check=False)
    except Exception:
        pass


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


def count_rows(keys: list[str | None], k_max: dict) -> None:
    """Keep in k_max the most rows seen at once per key, so a partial view never lowers the count."""
    for k, c in Counter(k for k in keys if k).items():
        if c > k_max.get(k, 0):
            k_max[k] = c


def pick_download(keys: list[str | None], seen: Seen, k_max: dict) -> int | None:
    """Index of the visible row to download next, or None.

    `keys` are the visible rows' stable keys, top (newest) first; None = unreadable or already failed.
    Downloads go oldest first: the bottom-most key that needs one, and within it the oldest row not yet
    downloaded (its seen.count(k) downloads are its oldest posts). So a key's n-th download is its n-th
    post, which payload.match_files pairs with the key's n-th chat message. A key is taken only while
    all its k_max rows are in view, so a key cut off by the loaded list is never paired out of order."""
    count_rows(keys, k_max)
    for k in reversed(list(dict.fromkeys(k for k in keys if k))):
        done = seen.count(k)
        rows = [i for i, kk in enumerate(keys) if kk == k]
        if k_max[k] <= done or len(rows) < k_max[k]:
            continue
        return rows[len(rows) - 1 - done]
    return None


def open_group(pg, name: str, reload: bool) -> None:
    """Click the group in the chat list (reload = load the messenger first). Read-only: a group that
    is not listed raises GroupNotFound — the old Meta+K fallback typed into Feishu's search box."""
    if reload:
        # Not the load event: it waits on slow resources and passed the 90 s timeout on 2026-12-15
        # (that day's 11:00 fetch failed). The group appearing in the chat list means the app is ready.
        pg.goto(MESSENGER, timeout=90000, wait_until="domcontentloaded")
        time.sleep(5)
    if "accounts." in pg.url or "/login" in pg.url:
        raise SessionExpired(pg.url)
    grp = pg.get_by_text(name, exact=True).first
    try:
        grp.wait_for(timeout=120000 if reload else 20000)
    except Exception as ex:
        if "accounts." in pg.url or "/login" in pg.url:
            raise SessionExpired(pg.url) from ex
        raise GroupNotFound(name) from ex
    grp.click()
    time.sleep(5)


def _files_panel(pg) -> float:
    """Open "Search in chat" → Files for the open chat; returns the panel's left edge."""
    if not pg.get_by_text("Search in chat", exact=True).count():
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


def local_names(paths) -> set[str]:
    """Posted names of downloaded files: each file name, and the name without the "(N)" that
    unique_dest adds to a repeat download."""
    names = set()
    for p in paths:
        names.add(p.name)
        names.add(re.sub(r"\(\d+\)(\.[A-Za-z0-9]+)$", r"\1", p.name))
    return names


def seed_counts(k_max: dict[str, int], before: date, names: set[str]) -> dict[str, int]:
    """Seen counts for a group switching to the stable key (one-off, 2026-12-15): a listed row posted
    on or before `before` whose file name was already downloaded counts as downloaded."""
    return {k: n for k, n in k_max.items()
            if date.fromisoformat(k.rsplit("|", 1)[1]) <= before and k.split("|", 1)[0] in names}


def _record_download(cfg: GroupConfig, row: FileRow, row_date: date, seq: int, dest: Path) -> None:
    """Append one manifest.jsonl line: the post (name, size, sender, post date), which of its same-key
    posts this is (seq, 0 = first) and where it landed (relative to drop_root)."""
    line = {"name": row.name, "size": row.size, "sender": row.sender, "row_date": row_date.isoformat(),
            "seq": seq, "downloaded_at": datetime.now().isoformat(timespec="seconds"),
            "path": dest.relative_to(cfg.drop_root).as_posix()}
    with open(cfg.drop_root / "manifest.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(line, ensure_ascii=False) + "\n")


def _mirror(cfg: GroupConfig, dest: Path) -> Path | None:
    """Best-effort copy into the repo's raw-data folder, kept only where that folder's parent exists
    (the OneDrive checkout launchd runs from; not worktrees or tests)."""
    if cfg.mirror is None or not cfg.mirror.parent.is_dir():
        return None
    try:
        folder = cfg.mirror / dest.parent.name
        folder.mkdir(parents=True, exist_ok=True)
        out = unique_dest(folder, dest.name)
        shutil.copy2(dest, out)
        return out
    except Exception as ex:
        logger.warning("feishu %s: mirror copy of %s failed: %s", cfg.name, dest.name, ex)
        return None


def _read_chat(pg, cfg: GroupConfig) -> dict:
    """Messages of the open chat into drop_root/chat.json; a failure is reported, never raised."""
    from services.wecom_nominations import feishu_chat
    try:
        return feishu_chat.read_and_store(pg, cfg.drop_root / "chat.json")
    except Exception as ex:
        logger.warning("feishu %s: chat read failed: %s", cfg.name, ex)
        return {"error": str(ex)[:300]}


def _fetch_group(pg, cfg: GroupConfig, reload: bool, max_files: int, seed_before: date | None = None) -> dict:
    """Download every file of one group's Files tab not downloaded before (read_chat groups:
    read the messages first, before the search panel narrows the message list). Returns stats.
    seed_before: list only, then mark rows posted by that date whose file is already in the
    drop as downloaded (one-off switch from the old row-text key)."""
    if seed_before is not None:
        max_files = 0
    stats = {"listed": 0, "new": 0, "downloaded": 0, "failed": 0, "unparsed": 0}
    logs = cfg.drop_root / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    for attempt in range(3):
        t0 = time.time()
        open_group(pg, cfg.name, reload or attempt > 0)
        if cfg.read_chat and "chat" not in stats:
            stats["chat"] = _read_chat(pg, cfg)
        left_x = _files_panel(pg)
        time.sleep(3)
        if not _OFFLINE.search(pg.inner_text("body")):
            break
        logger.warning("feishu %s: offline banner after %.0fs (attempt %d) - retrying",
                       cfg.name, time.time() - t0, attempt + 1)
        pg.screenshot(path=str(logs / f"offline_{stamp}_{attempt}.png"))
        time.sleep(30)
    else:
        raise RuntimeError("Feishu web client offline on 3 attempts - file list not trusted")
    logger.info("feishu %s: Files tab open in %.0fs", cfg.name, time.time() - t0)
    today = date.today()
    seen = Seen.load(cfg.drop_root / ".seen_v2.json")
    # 1) List: older rows load in pages a few seconds after a scroll (live 2026-12-15: up to ~3 polls
    #    apart), so scroll until QUIET_SCROLLS scrolls in a row reveal nothing new. Every row of a key
    #    is counted before anything is downloaded.
    # 2) Download oldest first (pick_download), one row per pass: the list re-renders after every
    #    download, so it is re-read each time; when the rows a key needs are not loaded, scroll.
    k_max: dict[str, int] = {}
    failed_keys: set[str] = set()
    unparsed: set[str] = set()

    def view():
        nonlocal left_x
        if not pg.get_by_text("Search in chat", exact=True).count():
            left_x = _files_panel(pg)
        els, rows, keys = [], [], []
        for el in _panel_file_names(pg, left_x):
            row = _row_of(el)
            try:
                text = row.inner_text()
            except Exception:
                continue
            fr = parse_row(text)
            key = seen_key(fr, today)
            if key is None:
                unparsed.add(re.sub(r"\s+", " ", text).strip())
            els.append(el)
            rows.append((row, fr))
            keys.append(None if key in failed_keys else key)
        count_rows(keys, k_max)
        return els, rows, keys

    def scroll():
        pg.mouse.move(left_x + 150, 600)
        pg.mouse.wheel(0, 400)
        time.sleep(2.5)

    quiet = 0
    for _ in range(80):
        before = (sum(k_max.values()), len(unparsed))
        view()
        quiet = quiet + 1 if (sum(k_max.values()), len(unparsed)) == before else 0
        if quiet >= QUIET_SCROLLS:
            break
        scroll()
    stuck = 0
    for _ in range(400):
        if stats["downloaded"] >= max_files:
            break
        els, rows, keys = view()
        i = pick_download(keys, seen, k_max)
        if i is None:
            if stuck >= QUIET_SCROLLS or not any(n > seen.count(k) for k, n in k_max.items() if k not in failed_keys):
                break
            stuck += 1
            scroll()
            continue
        stuck = 0
        key, (row, fr) = keys[i], rows[i]
        stats["new"] += 1
        try:
            d = _download(pg, els[i], row, left_x)
            if d is None:
                raise RuntimeError("no Download item in the row menu")
            folder = cfg.drop_root / ("files" if cfg.manifest else "") / datetime.now().strftime("%Y-%m")
            folder.mkdir(parents=True, exist_ok=True)
            dest = unique_dest(folder, d.suggested_filename)
            d.save_as(str(dest))
            seq = seen.count(key)
            seen.add(key)
            seen.save()
            stats["downloaded"] += 1
            if cfg.manifest:
                _record_download(cfg, fr, date.fromisoformat(key.rsplit("|", 1)[1]), seq, dest)
            _mirror(cfg, dest)
            logger.info("feishu %s: downloaded %s", cfg.name, dest.name)
        except Exception as ex:
            stats["failed"] += 1
            failed_keys.add(key)
            logger.warning("feishu %s: download failed for [%s]: %s", cfg.name, key[:80], ex)
            try:
                pg.screenshot(path=str(logs / f"fail_{stamp}_{stats['failed']}.png"))
            except Exception:
                pass
        pg.keyboard.press("Escape")
        time.sleep(1.0)
    stats["listed"] = sum(k_max.values())
    stats["unparsed"] = len(unparsed)
    if seed_before is not None:
        files = [f for f in cfg.drop_root.rglob("*") if f.is_file() and f.suffix.lower() in (".xls", ".xlsx")]
        seeded = seed_counts(k_max, seed_before, local_names(files))
        for k, n in seeded.items():
            seen.counts[k] = max(seen.count(k), n)
        seen.save()
        stats["seeded"] = len(seeded)
    if unparsed:
        logger.warning("feishu %s: %d rows without a readable post date, not downloaded, e.g. %s",
                       cfg.name, len(unparsed), sorted(unparsed)[:3])
    pg.screenshot(path=str(logs / f"files_{stamp}.png"))
    if stats["listed"] == 0 or stats["failed"]:
        (logs / f"panel_{stamp}.html").write_text(pg.content())
    return stats


def _fetch_groups(pg, groups: list[GroupConfig], max_files: int,
                  seed_before: date | None = None) -> dict[str, dict]:
    """Each group in turn on one page. A failed group is reported, never fatal to the next one;
    only an expired session stops the run."""
    out: dict[str, dict] = {}
    reload = True
    for cfg in groups:
        try:
            out[cfg.name] = _fetch_group(pg, cfg, reload, max_files, seed_before=seed_before)
            reload = False
        except SessionExpired:
            raise
        except GroupNotFound:
            _notify(f"Feishu group not found: {cfg.name} — pin it in Feishu")
            out[cfg.name] = {"error": "group not in the chat list - pin it in Feishu"}
            reload = False
        except Exception as ex:
            logger.warning("feishu %s: failed: %s", cfg.name, ex)
            out[cfg.name] = {"error": str(ex)[:300]}
            reload = True
    return out


def fetch(max_files: int = 40, only: str | None = None, seed_before: date | None = None) -> dict[str, dict]:
    """Download new files from every group in GROUPS (or just `only`) in one browser session.
    Returns stats per group; a group that failed has an `error` key instead."""
    from playwright.sync_api import sync_playwright
    groups = [g for g in GROUPS if only in (None, g.name)]
    if not groups:
        raise ValueError(f"unknown group: {only}")
    if not SESSION.exists():
        raise SessionExpired(f"no session file {SESSION}")
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(SESSION), accept_downloads=True,
                             viewport={"width": 1500, "height": 950})
        pg = ctx.new_page()
        try:
            out = _fetch_groups(pg, groups, max_files, seed_before)
            ctx.storage_state(path=str(SESSION))  # keep refreshed cookies
        finally:
            br.close()
    return out


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Download new files from the Feishu groups (read-only).")
    ap.add_argument("--max-files", type=int, default=40, help="per group")
    ap.add_argument("--group", choices=[g.name for g in GROUPS], help="only this group")
    ap.add_argument("--seed-before", type=date.fromisoformat, metavar="YYYY-MM-DD",
                    help="list only; rows posted by this date whose file is already in the drop count as "
                         "downloaded (one-off, when a group switches to .seen_v2.json)")
    args = ap.parse_args()
    if args.seed_before and not args.group:
        ap.error("--seed-before needs --group")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        print(json.dumps(fetch(args.max_files, args.group, args.seed_before), ensure_ascii=False, indent=1))
    except SessionExpired as ex:
        _notify("Feishu session expired - run services/feishu_ingest/login.py")
        raise SystemExit(f"session expired: {ex}")
