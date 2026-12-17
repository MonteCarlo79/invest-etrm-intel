"""Upload Codex's 储能申报 captures to AWS (owner, 2026-12-15).

Codex captures the 蒙西 (资产管理-储能场站日报群) and 滨州 (滨州储能对接群) groups on the Mac: files, chat
text, screenshots and their OCR. It has no AWS access. After each capture it writes one run folder,
CAPTURE_ROOT/<group>/inbox/<run_id>/, and finishes it with an empty READY file. This job (launchd
ai.pjh-etrm.capture-upload at 07:00, 15:00 and 23:00) uploads every finished run:

  1. archive   aws s3 sync of each run folder to s3://<bucket>/codex-capture/<group>/runs/<run_id>/
  2. load      binzhou: merge the runs into <group>/merged/ (the loader dates each file from the chat
               message that posted it), then services.shandong_storage.payload --ship
               mengxi: copy the workbooks into the nomination collector's drop (FEISHU_ROOT/codex/),
               then the nomination pipeline without its own Feishu fetch (mengxi_ship.py)
  3. confirm   wait for the ECS writers the load launched; their exit codes and last log lines (row
               counts) go into the result, so nobody has to check RDS by hand
  4. clean up  only when every writer succeeded: delete the run folders and the drop copies. 滨州
               workbooks posted in the last RETAIN_DAYS stay in merged/, because each load rebuilds those
               days from them. Older ones are deleted, and loads never reach back past them.

Each upload writes <group>/results/<stamp>.json and <group>/LAST_RESULT.json (status, db_writes,
deleted), which Codex reads instead of asking for a receipt. A run that fails stays in the inbox and is
retried at the next slot; MAX_ATTEMPTS failures in a row raise a Mac notification.

Feeds (FEEDS, design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md): each group is a Feed
that says how to load its runs, how to clean up after a successful load, and when to wait. A feed's load
may report rejected days (res["rejected"] = {run_id: {key: reason}}): those days were not written, and
after the successful load their run moves to <group>/rejected/<run_id>/ instead of being deleted, so
Codex can fix the source and submit a new run. LAST_RESULT then lists them under moved_to_rejected.

Run folder contract (Codex writes; brief work/01_trading/任务_Codex_储能申报采集修复与上传_20261215.md):
  manifest.jsonl  one line per workbook downloaded in this run: {name, size, sender, row_date,
                  downloaded_at, path}, path relative to the run folder, under files/
  files/          the workbooks
  chat.json       the messages seen in this run, {id: {id, time, sender, kind, text, file_name, file_size,
                  recalled}}; screenshots have kind "image", `image` (path under images/) and `ocr_text`
  images/         the screenshots
  READY           written last; the folder is not touched afterwards

weiqiao runs (魏桥 代理 thermal units, book 31; loader services.thermal_agency.payload):
  manifest.jsonl  one line per file: {name, kind (bids | clearing | image), posted_at, path, backfill?};
                  backfill: true lets history older than 14 days through (the year check still applies)
  files/bids.csv  Codex's OCR of the bid screenshots: 运行日, 机组, 版本, 段, 出力MW, 报价元/MWh, 热态启动,
                  温态启动, 冷态启动, file, 额定MW, 最小技术MW, ocr_agree (1 = two independent reads agree)
  files/*.xls     the exchange's original M.D可靠性机组组合出清结果.xls files (parsed directly, no OCR)
  images/         the bid screenshots named in the file column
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
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
from services.wecom_nominations import collector  # noqa: E402

CAPTURE_ROOT = Path(os.environ.get(
    "CODEX_CAPTURE_ROOT", Path.home() / "Library/Application Support/bess-platform/codex-capture"))
MAX_ATTEMPTS = 3   # three slots a day: a failure streak is reported after about a day
RETAIN_DAYS = 7    # 滨州 workbooks kept after upload; each load rebuilds the days they cover
BUCKET = "bess-uploader-data-chen-singp-2026"  # same bucket as wecom_nominations.run_daily
# The nomination job runs from the OneDrive checkout; its mirror path (collector.ONEDRIVE_ROOT) is relative.
NOMINATION_CWD = Path.home() / "Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform"
NOMINATION_LABEL = "ai.pjh-etrm.wecom-nominations-daily"
# Both loads write RDS through one-off ECS writers on the mengxi-dashboard task definition
# (wecom_nominations.run_daily._launch_writer); the job waits for them before it deletes anything.
WRITER_RE = re.compile(r"ECS writer launched: \S+/([0-9a-f]{32})")
WRITER_LOGS = ("/ecs/bess-platform", "mengxi-dashboard/mengxi-dashboard/{}")
WRITER_WAIT_S = 2400


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _read(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _write(path: Path, obj) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)


def _run(cmd: list[str], cwd: Path, env: dict | None = None, timeout: int = 3600) -> str:
    r = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
    out = (r.stdout or "") + (r.stderr or "")
    if r.returncode:
        raise RuntimeError(f"exit {r.returncode}: {out[-800:]}")
    return out


def _aws() -> str:
    return shutil.which("aws") or str(Path.home() / ".local/bin/aws")


def notify(msg: str) -> None:
    subprocess.run(["osascript", "-e", f'display notification "{msg}" with title "Codex 采集上传"'],
                   capture_output=True)


def _aws_json(*args: str) -> dict:
    err = ""
    for _ in range(3):
        r = subprocess.run([_aws(), *args, "--region", "ap-southeast-1", "--output", "json"],
                           capture_output=True, text=True, timeout=120)
        if r.returncode == 0:
            return json.loads(r.stdout or "{}")
        err = r.stderr[-300:]
        time.sleep(10)
    raise RuntimeError(f"aws {' '.join(args[:2])} failed: {err}")


def confirm_writers(output: str) -> dict:
    """Wait for the ECS writers the load launched and return each one's exit code and last log lines,
    so the result shows what reached RDS without anyone looking it up. Raises if one failed."""
    ids = WRITER_RE.findall(output)
    if not ids:
        raise RuntimeError("the load launched no ECS writer")
    deadline = time.monotonic() + WRITER_WAIT_S
    while True:
        tasks = _aws_json("ecs", "describe-tasks", "--cluster", "bess-platform-cluster", "--tasks", *ids)["tasks"]
        if len(tasks) == len(ids) and all(t["lastStatus"] == "STOPPED" for t in tasks):
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f"ECS writers still running after {WRITER_WAIT_S} s: {ids}")
        time.sleep(30)
    group, stream = WRITER_LOGS
    writes = {}
    for t in tasks:
        tid = t["taskArn"].rsplit("/", 1)[1]
        events = _aws_json("logs", "get-log-events", "--log-group-name", group,
                           "--log-stream-name", stream.format(tid), "--limit", "5").get("events", [])
        writes[tid] = {"exit": t["containers"][0].get("exitCode"), "log": [e["message"] for e in events][-3:]}
    failed = {k: v for k, v in writes.items() if v["exit"] != 0}
    if failed:
        raise RuntimeError(f"ECS writer(s) failed: {json.dumps(failed, ensure_ascii=False)}")
    return writes


def _nomination_job_running() -> bool:
    r = subprocess.run(["launchctl", "print", f"gui/{os.getuid()}/{NOMINATION_LABEL}"],
                       capture_output=True, text=True)
    return "state = running" in r.stdout


def _manifest(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]


def pending_runs(group: str) -> list[Path]:
    inbox = CAPTURE_ROOT / group / "inbox"
    if not inbox.is_dir():
        return []
    return sorted(p for p in inbox.iterdir() if p.is_dir() and (p / "READY").exists())


def archive(group: str, run: Path) -> None:
    cmd = [_aws(), "s3", "sync", str(run), f"s3://{BUCKET}/codex-capture/{group}/runs/{run.name}/",
           "--only-show-errors", "--region", "ap-southeast-1"]
    last = None
    for _ in range(3):  # the China Mac's link to S3 drops often
        try:
            _run(cmd, REPO, timeout=1800)
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise RuntimeError(f"s3 sync {run.name} failed: {last}")


def merge_binzhou(runs: list[Path], merged: Path) -> int:
    """Add the runs' workbooks and messages to merged/ (idempotent). seq is recomputed over all
    workbooks: the n-th download (by downloaded_at) of a (name, size, sender, day) key pairs with the
    n-th such chat message in payload.match_files."""
    entries = _manifest(merged / "manifest.jsonl")
    have = {e["path"] for e in entries}
    chat = _read(merged / "chat.json") or {}
    added = 0
    for run in runs:
        for e in _manifest(run / "manifest.jsonl"):
            rel = f"files/{run.name}/{Path(e['path']).name}"
            if rel in have:
                continue
            src = run / e["path"]
            if not src.is_file():
                raise FileNotFoundError(f"{run.name}: {e['path']} is in manifest.jsonl but missing")
            (merged / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, merged / rel)
            entries.append({**e, "path": rel})
            have.add(rel)
            added += 1
        chat.update(_read(run / "chat.json") or {})
    count: dict[tuple, int] = {}
    for e in sorted(entries, key=lambda e: (e.get("downloaded_at") or "", e["path"])):
        key = (e["name"], str(e["size"]), e["sender"], e["row_date"])
        e["seq"] = count.get(key, 0)
        count[key] = e["seq"] + 1
    merged.mkdir(parents=True, exist_ok=True)
    tmp = merged / "manifest.tmp"
    tmp.write_text("".join(json.dumps(e, ensure_ascii=False) + "\n" for e in entries), encoding="utf-8")
    tmp.replace(merged / "manifest.jsonl")
    _write(merged / "chat.json", chat)
    return added


def load_binzhou(merged: Path, floor: str | None) -> str:
    cmd = [sys.executable, "-m", "services.shandong_storage.payload", "--root", str(merged), "--ship"]
    if floor:  # older workbooks were deleted: never replace the days they covered
        cmd += ["--since", floor]
    return _run(cmd, REPO)


def retain_binzhou(merged: Path, state: dict) -> int:
    """Delete merged workbooks posted before today - RETAIN_DAYS. Results belong to the posting day
    or the next one (results.trading_day), so later loads start the day after the cutoff."""
    cutoff = date.today() - timedelta(days=RETAIN_DAYS)
    gone = 0
    for e in _manifest(merged / "manifest.jsonl"):
        f = merged / e["path"]
        if e["row_date"] < cutoff.isoformat() and f.is_file():
            f.unlink()
            gone += 1
    floor = (cutoff + timedelta(days=1)).isoformat()
    if gone and (not state.get("reload_floor") or floor > state["reload_floor"]):
        state["reload_floor"] = floor
    return gone


def _drop() -> Path:
    return collector.FEISHU_ROOT / "codex"


def stage_mengxi(runs: list[Path]) -> int:
    """Copy the runs' workbooks into the drop. Same name and size is already there; same name with
    other content is kept beside it (the collector keeps the fullest version)."""
    drop = _drop()
    drop.mkdir(parents=True, exist_ok=True)
    copied = 0
    for run in runs:
        for f in sorted((run / "files").glob("*")):
            if not f.is_file() or f.suffix.lower() not in (".xlsx", ".xls"):
                continue
            dest = drop / f.name
            if dest.exists():
                if dest.stat().st_size == f.stat().st_size:
                    continue
                dest = drop / f"{f.stem}(codex-{run.name}){f.suffix}"
            shutil.copy2(f, dest)
            copied += 1
    return copied


def load_mengxi() -> str:
    env = dict(os.environ, WECOM_NOMINATION_ROOT=os.environ.get(
        "WECOM_NOMINATION_ROOT", str(Path.home() / "Library/Application Support/bess-platform/nomination")))
    return _run([sys.executable, str(REPO / "services/capture_upload/mengxi_ship.py")], NOMINATION_CWD, env)


def clear_drop() -> int:
    """The collector has copied the workbooks into the station folders by now."""
    gone = 0
    for f in _drop().glob("*") if _drop().is_dir() else []:
        if f.is_file():
            f.unlink()
            gone += 1
    return gone


@dataclass(frozen=True)
class Feed:
    """One capture group. load(runs, feed_dir, state, res) returns the loader output (where the
    "ECS writer launched" lines appear) and may set res["rejected"]; cleanup(feed_dir, state) runs after
    a successful load and returns extra "deleted" counts; busy() names a reason to wait for the next slot."""
    name: str
    load: Callable[[list[Path], Path, dict, dict], str]
    cleanup: Callable[[Path, dict], dict] = lambda feed_dir, state: {}
    busy: Callable[[], str | None] = lambda: None
    may_write_nothing: bool = False  # a load whose every day was rejected launches no writer


# The wrappers look the module's functions up at call time, so tests can monkeypatch them.
def _load_mengxi(runs: list[Path], feed_dir: Path, state: dict, res: dict) -> str:
    res["staged_workbooks"] = stage_mengxi(runs)
    return load_mengxi()


def _load_binzhou(runs: list[Path], feed_dir: Path, state: dict, res: dict) -> str:
    res["merged_workbooks"] = merge_binzhou(runs, feed_dir / "merged")
    return load_binzhou(feed_dir / "merged", state.get("reload_floor"))


def load_weiqiao(runs: list[Path], result: Path) -> str:
    return _run([sys.executable, "-m", "services.thermal_agency.payload", "--ship", "--result", str(result),
                 *map(str, runs)], REPO)


def _load_weiqiao(runs: list[Path], feed_dir: Path, state: dict, res: dict) -> str:
    result = feed_dir / ".last_build.json"
    result.unlink(missing_ok=True)  # never read an earlier slot's result
    out = load_weiqiao(runs, result)
    build = _read(result) or {}
    res["rejected"], res["stats"] = build.get("rejected") or {}, build.get("stats") or {}
    if build.get("shipped") and not WRITER_RE.search(out):  # rows went to S3 but no writer task started
        raise RuntimeError("weiqiao: rows were shipped but no ECS writer was launched")
    return out


def _cleanup_mengxi(feed_dir: Path, state: dict) -> dict:
    return {"drop_copies": clear_drop()}


def _cleanup_binzhou(feed_dir: Path, state: dict) -> dict:
    return {"old_workbooks": retain_binzhou(feed_dir / "merged", state)}


def _mengxi_busy() -> str | None:
    return "nomination job running; next slot" if _nomination_job_running() else None


FEEDS: dict[str, Feed] = {
    "mengxi": Feed("mengxi", load=_load_mengxi, cleanup=_cleanup_mengxi, busy=_mengxi_busy),
    "binzhou": Feed("binzhou", load=_load_binzhou, cleanup=_cleanup_binzhou),
    "weiqiao": Feed("weiqiao", load=_load_weiqiao, may_write_nothing=True),
}


def process(feed: Feed) -> str | None:
    group = feed.name
    gdir = CAPTURE_ROOT / group
    runs = pending_runs(group)
    if not runs:
        return None
    wait = feed.busy()
    if wait:
        return wait
    state = _read(gdir / ".state.json") or {}
    res = {"runs": [r.name for r in runs], "started_at": _now()}
    try:
        for run in runs:  # in S3 before anything is changed or deleted
            archive(group, run)
        out = feed.load(runs, gdir, state, res)
        res["output"] = out[-1500:]
        if feed.may_write_nothing and not WRITER_RE.search(out):
            res["db_writes"] = {}
        else:
            res["db_writes"] = confirm_writers(out)  # nothing is deleted unless every writer succeeded
    except Exception as exc:  # noqa: BLE001
        state["failures"] = state.get("failures", 0) + 1
        res.update(status="failed", error=str(exc)[-1500:], failures_in_a_row=state["failures"])
        if state["failures"] == MAX_ATTEMPTS:
            notify(f"{group}: upload failed {MAX_ATTEMPTS} times in a row, see LAST_RESULT.json")
    else:
        state["failures"] = 0
        rejected = res.get("rejected") or {}
        moved = []
        for run in runs:
            if run.name in rejected:  # its good days are loaded; the run waits for Codex's fix
                (gdir / "rejected").mkdir(exist_ok=True)
                shutil.move(str(run), str(gdir / "rejected" / run.name))
                moved.append(run.name)
            else:
                shutil.rmtree(run)
        deleted = {"run_folders": len(runs) - len(moved), **feed.cleanup(gdir, state)}
        res.update(status="shipped", deleted=deleted)
        if moved:
            res["moved_to_rejected"] = sorted(moved)
    res["finished_at"] = _now()
    _write(gdir / ".state.json", state)
    (gdir / "results").mkdir(exist_ok=True)
    _write(gdir / "results" / f"{datetime.now():%Y%m%d-%H%M%S}.json", res)
    _write(gdir / "LAST_RESULT.json", res)
    return f"{len(runs)} run(s) {res['status']}"


def main() -> int:
    CAPTURE_ROOT.mkdir(parents=True, exist_ok=True)
    with open(CAPTURE_ROOT / ".upload.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return 0  # the previous slot is still uploading
        for feed in FEEDS.values():
            (CAPTURE_ROOT / feed.name / "inbox").mkdir(parents=True, exist_ok=True)
            try:
                msg = process(feed)
            except Exception as exc:  # noqa: BLE001 - one feed's problem must not stop the others
                msg = f"error {type(exc).__name__}: {exc}"
            if msg:
                print(f"{_now()} {feed.name}: {msg}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
