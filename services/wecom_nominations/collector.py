"""WeCom group-file collector for 蒙西 nomination files.

Source of truth for received files: the WeCom desktop client's local cache
(~/Library/Containers/com.tencent.WeWorkMac/Data/Documents/Profiles/<id>/Caches/Files/YYYY-MM/),
which mirrors group-chat attachments with original filenames — no UI driving
needed (CDP/UI probes proved WeCom's CEF exposes neither a debug port nor a
download context menu).

Conventions (verified against the existing folders 2026-11):
- root: the LAST-VERSION monthly nomination file per month
  (调度计划表X月 complete month; mid-month versions X月(N) → archived/)
- archived/: mid-month nomination versions + 汇总 summary files
- client-reports/: date-named daily files (电价日报2026-XX.XX, 【X月X日】运营统计)
- Station folder mapping by filename (verified against rm_assets plants);
  unmatched → _unclassified/ with a log line (never silently dropped).
"""
from __future__ import annotations

import logging
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

CACHE_ROOT = Path.home() / ("Library/Containers/com.tencent.WeWorkMac/Data/Documents/"
                            "Profiles/A33BD293713FD025106CC5D8F9DFA9B9/Caches/Files")
# Feishu group files (from 2026-12-01; see feishu_fetch.py) land here with the
# same naming convention as the WeCom cache; collect() scans both.
FEISHU_ROOT = Path(os.environ.get(
    "FEISHU_NOMINATION_DROP",
    Path.home() / "Library/Application Support/bess-platform/feishu-files"))


def source_files():
    """Every received file across sources (WeCom cache + Feishu drop),
    excluding dotfiles and the Feishu run logs."""
    for root in (CACHE_ROOT, FEISHU_ROOT):
        if not root.is_dir():
            continue
        for f in root.rglob("*"):
            if f.is_file() and not f.name.startswith(".") and "logs" not in f.relative_to(root).parts:
                yield f


# Repo copy on OneDrive: what people browse and what dispatch_ingest reads.
ONEDRIVE_ROOT = Path("data/raw/nomination")
# The launchd job must NOT work on OneDrive: background processes cannot
# materialise offloaded ("dataless") files — reads fail with EDEADLK
# "Resource deadlock avoided" (verified 2026-11-09). That broke parsing, and
# made monthly_max_day() score real root files as 0 days, which would demote
# complete workbooks. WECOM_NOMINATION_ROOT points the job at a local tree;
# mirror_to() then copies new files into ONEDRIVE_ROOT write-only.
_LOCAL_ROOT = os.environ.get("WECOM_NOMINATION_ROOT")
NOMINATION_ROOT = Path(_LOCAL_ROOT) if _LOCAL_ROOT else ONEDRIVE_ROOT
STATE_FILE = (NOMINATION_ROOT / ".checkpoint" if _LOCAL_ROOT
              else Path("services/wecom_nominations/.checkpoint"))
# Unmatched files (policy PDFs, decks, …) are never parsed by the job — they go straight into the
# OneDrive copy (write-only copy-in, like mirror_to) so the local working tree holds only station
# folders. Before 2026-12-09 they piled up locally (12 GB in _unclassified/, a third copy).
UNCLASSIFIED_ROOT = ONEDRIVE_ROOT

# Filename → station folder (place name). Verified against rm_assets plants
# and the existing folders.
PLANT_TO_FOLDER: list[tuple[str, str]] = [
    ("裕昭沙子坝", "谷山梁"),
    ("景蓝乌尔图", "苏右"),
    ("悦杭独贵", "杭锦旗"),
    ("景怡查干哈达", "巴盟"),
    ("四子王旗", "四子王旗"),       # WeCom filenames use place names (not registry plant names)
    ("景通四益堂", "四子王旗"),
    ("远景乌拉特", "乌拉特中旗"),
    ("乌拉特中旗", "乌拉特中旗"),
    ("乌海康富", "乌海"),
    ("乌海", "乌海"),
    ("武川储能", "武川"),
    ("武川", "武川"),
    ("阿拉善储能", "阿拉善"),
    ("阿拉善", "阿拉善"),
    ("景敖乌珠日", "阿拉善"),       # per existing client-report convention there
    ("阿拉腾敖包", "阿拉善"),
    ("阿拉善左旗", "阿拉善"),
    ("旭纯哈乐", "武川"),          # user-confirmed: 旭纯哈乐 station is in 武川
]

_MONTHLY_RE = re.compile(r"调度计划表(?P<mm>\d{1,2})月(?P<suffix>\(\d+\))?")
_DAILY_DATE_RES = [
    re.compile(r"【\d{1,2}月\d{1,2}日】"),
    re.compile(r"\d{4}[.-]\d{2}[.-]\d{2}"),          # 电价日报2026-09.25 / 2026.10.01
    re.compile(r"\d{2}-\d{2}"),                       # 09-28...
    re.compile(r"调度计划表\d{2}\.\d{2}"),              # 调度计划表09.29 / 10.01 (daily variant)
]


@dataclass(frozen=True)
class Classification:
    station: str | None          # station folder name, or None → _unclassified
    kind: str                    # 'monthly' | 'daily' | 'summary' | 'other'
    month: int | None = None     # for monthly: which month (1-12)


def classify(filename: str) -> Classification:
    """Map a cached filename to (station folder, kind, month)."""
    plant = next((folder for key, folder in PLANT_TO_FOLDER if key in filename), None)
    if "汇总" in filename:
        return Classification(plant, "summary")
    m = _MONTHLY_RE.search(filename)
    if m and not any(r.search(filename) for r in _DAILY_DATE_RES[:3]):
        # monthly nomination (调度计划表X月) — the daily variant 调度计划表09.29 is excluded
        if not re.search(r"调度计划表\d{2}\.\d{2}", filename):
            return Classification(plant, "monthly", int(m.group("mm")))
    # daily-versioned nomination: 调度计划表DD.MM — same accumulating monthly
    # file, named by version date rather than month. Treat as monthly with the
    # version's month (retention keeps the fullest version via monthly_max_day).
    dv = re.search(r"调度计划表(\d{2})\.(\d{2})", filename)
    if dv:
        return Classification(plant, "monthly", int(dv.group(1)))
    if any(r.search(filename) for r in _DAILY_DATE_RES):
        return Classification(plant, "daily")
    return Classification(plant, "other")


def _checkpoint_mtime() -> float:
    try:
        return float(STATE_FILE.read_text().strip())
    except (OSError, ValueError):
        return 0.0


def _write_checkpoint(ts: float) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(str(ts))


_DAY_SHEET_RE = re.compile(r"^(\d{1,2})\.(\d{1,2})$")


def monthly_max_day(path: Path) -> float:
    """Highest day-sheet number in a monthly nomination file (completeness key).
    openpyxl for .xlsx; pandas/xlrd for legacy .xls (wulate since July 2026)."""
    try:
        if path.suffix.lower() == ".xls":
            import pandas as pd
            sheetnames = pd.ExcelFile(path).sheet_names
        else:
            import openpyxl
            sheetnames = openpyxl.load_workbook(path, read_only=True).sheetnames
    except Exception:
        return 0.0
    days = []
    for s in sheetnames:
        m = _DAY_SHEET_RE.match(s.strip())
        if m:
            days.append(int(m.group(1)) + int(m.group(2)) / 100.0)
    return max(days) if days else 0.0


def _monthly_target(station_dir: Path, filename: str, month: int, src: Path) -> Path:
    """Root holds the MOST COMPLETE version per month (max day sheet), not the
    last-copied one. A new file replaces root only if it covers more days;
    otherwise it goes to archived/ itself."""
    new_day = monthly_max_day(src)
    # same-month candidates: both 调度计划表X月 and 调度计划表MM.DD (daily-versioned),
    # .xlsx and legacy .xls
    pats = [f"*调度计划表{month}月*.xlsx", f"*调度计划表{month:02d}.*.xlsx",
            f"*调度计划表{month}月*.xls", f"*调度计划表{month:02d}.*.xls"]
    root_candidates = sorted({p for pat in pats for p in station_dir.glob(pat)})
    arch = station_dir / "archived"
    arch.mkdir(exist_ok=True)
    for old in root_candidates:
        old_day = monthly_max_day(old)
        if new_day > old_day:
            shutil.move(str(old), arch / old.name)
            logger.info("demoted %s (day %.2f) for %s (day %.2f)",
                        old.name, old_day, filename, new_day)
        elif new_day < old_day:
            # older-or-equal completeness in root already → archive the new one
            logger.info("archived %s (day %.2f ≤ root day %.2f)",
                        filename, new_day, old_day)
            return arch / filename
        # equal day: likely the same file — leave in place
    return station_dir / filename


def _versioned(src: Path, cls: Classification) -> tuple[str, Classification]:
    """(target filename, classification) for one cached file.

    武川's operator re-sends ONE accumulating workbook under a name with no
    month or date (…电力交易调度计划表.xls). Classified 'other', only the first
    copy ever seen was kept (`if not dest.exists()`), freezing its data at
    2026-10-13 while the cache held versions through 11-18. Such a file is
    stamped with its last day sheet — the 调度计划表MM.DD convention bameng's
    files already use — and then follows monthly retention (fullest version
    per month in root)."""
    if cls.kind != "other" or cls.station is None or "调度计划表" not in src.name:
        return src.name, cls
    day = monthly_max_day(src)
    if day <= 0:
        return src.name, cls
    month = int(day)
    dd = round((day - month) * 100)
    return (f"{src.stem}{month:02d}.{dd:02d}{src.suffix}",
            Classification(cls.station, "monthly", month))


def replace_monthly(dry_run: bool = False) -> dict:
    """Re-place every monthly-classified file in the cache by completeness.
    Independent of the checkpoint: converges to the fullest version per
    (station, month) in root, all weaker versions in archived/."""
    files = []
    for f in sorted(source_files(), key=lambda p: p.stat().st_mtime):
        cls = classify(f.name)
        if cls.kind == "monthly" and cls.station:
            files.append((f, cls))
    moved = 0
    for f, cls in files:
        dest = _monthly_target(NOMINATION_ROOT / cls.station, f.name, cls.month or 0, f)
        if not dry_run:
            NOMINATION_ROOT.joinpath(cls.station).mkdir(parents=True, exist_ok=True)
            if not dest.exists():
                shutil.copy2(f, dest)
                moved += 1
        else:
            logger.info("DRY %s → %s", f.name, dest)
    return {"monthly_files": len(files), "copied": moved}


def collect(since: float | None = None, dry_run: bool = False) -> dict:
    """Scan the cache, classify, copy to station folders per conventions.

    Returns stats {scanned, copied, skipped, unclassified, demoted}.
    """
    cutoff = since if since is not None else _checkpoint_mtime()
    stats = {"scanned": 0, "copied": 0, "skipped": 0, "unclassified": 0, "demoted": 0}
    newest = cutoff
    if not CACHE_ROOT.is_dir():
        logger.warning("WeCom cache root missing: %s", CACHE_ROOT)
    for f in sorted(source_files()):
        stats["scanned"] += 1
        mt = f.stat().st_mtime
        if mt <= cutoff:
            stats["skipped"] += 1
            continue
        newest = max(newest, mt)
        name, cls = _versioned(f, classify(f.name))
        folder = cls.station or "_unclassified"
        if cls.station is None:
            stats["unclassified"] += 1
            logger.warning("unclassified file: %s", f.name)
        station_dir = (NOMINATION_ROOT if cls.station else UNCLASSIFIED_ROOT) / folder
        if dry_run:
            logger.info("DRY %s → %s [%s]", name, station_dir, cls.kind)
            continue
        station_dir.mkdir(parents=True, exist_ok=True)
        if cls.kind == "monthly":
            dest = _monthly_target(station_dir, name, cls.month or 0, f)
            stats["demoted"] += 0  # demotions logged inside _monthly_target
        elif cls.kind == "daily":
            dest = station_dir / "client-reports"
            dest.mkdir(exist_ok=True)
            dest = dest / name
        elif cls.kind == "summary":
            dest = station_dir / "archived"
            dest.mkdir(exist_ok=True)
            dest = dest / name
        else:
            dest = station_dir / name
        if not dest.exists():
            shutil.copy2(f, dest)
            stats["copied"] += 1
            logger.info("copied %s → %s", f.name, dest)
    if not dry_run:
        _write_checkpoint(newest)
    return stats


def mirror_to(dst_root: Path, src_root: Path | None = None) -> dict:
    """Write-only mirror of the working tree into dst_root (the OneDrive copy).

    Never reads content under dst_root — stat, copy-in and rename only, all of
    which work on OneDrive placeholders from launchd. A file the working tree
    demoted to archived/ is renamed on the dst side instead of duplicated, so
    dst root keeps holding only the fullest monthly version. No deletes.
    """
    src_root = src_root or NOMINATION_ROOT
    if Path(src_root).resolve() == Path(dst_root).resolve():
        return {"mirror_copied": 0, "mirror_moved": 0}
    copied = moved = 0
    for src in sorted(Path(src_root).rglob("*")):
        if not src.is_file() or src.name.startswith("."):
            continue
        rel = src.relative_to(src_root)
        dst = Path(dst_root) / rel
        if dst.exists():
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        stale = Path(dst_root) / rel.parent.parent / rel.name
        if rel.parent.name == "archived" and stale.is_file():
            shutil.move(str(stale), dst)
            moved += 1
            continue
        shutil.copy2(src, dst)
        copied += 1
    return {"mirror_copied": copied, "mirror_moved": moved}

