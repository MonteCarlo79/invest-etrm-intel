"""Upload Codex's 储能申报 captures to AWS (owner, 2026-12-15).

Codex captures the 蒙西 (资产管理-储能场站日报群) and 滨州 (滨州储能对接群) groups on the Mac: files, chat
text, screenshots and their OCR. It has no AWS access. It keeps one cumulative capture folder per group
under CAPTURE_ROOT and, after each capture run, writes READY.json there last. This job (launchd
ai.pjh-etrm.capture-upload, every 5 minutes) uploads each new run once:

  binzhou  python -m services.shandong_storage.payload --root <folder> [--since D] --ship
  mengxi   new workbooks are copied into the nomination collector's drop (FEISHU_ROOT/codex/), then the
           nomination pipeline runs without its own Feishu fetch (mengxi_ship.py)
  archive  aws s3 sync of the whole group folder to s3://<bucket>/codex-capture/<group>/, so chat text,
           screenshots and OCR reach AWS even before a parser reads them

The outcome goes to UPLOAD_RESULT.json in the group folder, which Codex reads. A failed load is retried on
every poll up to MAX_ATTEMPTS, then reported with a Mac notification.

Folder contract (Codex writes; brief work/01_trading/任务_Codex_储能申报采集修复与上传_20261215.md):
  <group>/manifest.jsonl, files/, chat.json    the format of services/shandong_storage/payload.py
  <group>/images/ + chat.json `ocr_text`       screenshots and their OCR text
  <group>/READY.json  {"run_id": str, "finished_at": ISO, "since": "YYYY-MM-DD" or null}, written last
"""
from __future__ import annotations

import fcntl
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
from services.wecom_nominations import collector  # noqa: E402

CAPTURE_ROOT = Path(os.environ.get(
    "CODEX_CAPTURE_ROOT", Path.home() / "Library/Application Support/bess-platform/codex-capture"))
GROUPS = ("mengxi", "binzhou")
MAX_ATTEMPTS = 6
BUCKET = "bess-uploader-data-chen-singp-2026"  # same bucket as wecom_nominations.run_daily
# The nomination job runs from the OneDrive checkout; its mirror path (collector.ONEDRIVE_ROOT) is relative.
NOMINATION_CWD = Path.home() / "Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform"
NOMINATION_LABEL = "ai.pjh-etrm.wecom-nominations-daily"


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _read(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def _write(path: Path, obj: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1))
    tmp.replace(path)


def _run(cmd: list[str], cwd: Path, env: dict | None = None, timeout: int = 3600) -> str:
    r = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
    out = (r.stdout or "") + (r.stderr or "")
    if r.returncode:
        raise RuntimeError(f"exit {r.returncode}: {out[-800:]}")
    return out


def _aws() -> str:
    return shutil.which("aws") or str(Path.home() / ".local/bin/aws")


def archive(group: str, folder: Path) -> None:
    cmd = [_aws(), "s3", "sync", str(folder), f"s3://{BUCKET}/codex-capture/{group}/",
           "--exclude", "UPLOAD_RESULT.json", "--exclude", "*.tmp", "--only-show-errors",
           "--region", "ap-southeast-1"]
    last = None
    for _ in range(3):  # the China Mac's link to S3 drops often
        try:
            _run(cmd, REPO, timeout=1800)
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise RuntimeError(f"s3 sync failed: {last}")


def load_binzhou(folder: Path, since: str | None) -> str:
    cmd = [sys.executable, "-m", "services.shandong_storage.payload", "--root", str(folder), "--ship"]
    if since:
        cmd += ["--since", since]
    return _run(cmd, REPO)


def stage_mengxi(folder: Path) -> int:
    """Copy workbooks the drop doesn't hold yet (same name and size) into FEISHU_ROOT/codex/.
    A same-name file with other content is kept beside it; the collector keeps the fullest version."""
    drop = collector.FEISHU_ROOT / "codex"
    drop.mkdir(parents=True, exist_ok=True)
    copied = 0
    for f in sorted((folder / "files").glob("*")):
        if not f.is_file() or f.suffix.lower() not in (".xlsx", ".xls"):
            continue
        dest = drop / f.name
        if dest.exists():
            if dest.stat().st_size == f.stat().st_size:
                continue
            dest = drop / f"{f.stem}(codex-{datetime.now():%Y%m%d%H%M%S}){f.suffix}"
        shutil.copy2(f, dest)
        copied += 1
    return copied


def load_mengxi(folder: Path) -> str:
    staged = stage_mengxi(folder)
    env = dict(os.environ, WECOM_NOMINATION_ROOT=os.environ.get(
        "WECOM_NOMINATION_ROOT", str(Path.home() / "Library/Application Support/bess-platform/nomination")))
    out = _run([sys.executable, str(REPO / "services/capture_upload/mengxi_ship.py")], NOMINATION_CWD, env)
    return f"staged {staged} workbook(s)\n{out}"


def _nomination_job_running() -> bool:
    r = subprocess.run(["launchctl", "print", f"gui/{os.getuid()}/{NOMINATION_LABEL}"],
                       capture_output=True, text=True)
    return "state = running" in r.stdout


def notify(msg: str) -> None:
    subprocess.run(["osascript", "-e", f'display notification "{msg}" with title "Codex 采集上传"'],
                   capture_output=True)


def process(group: str) -> str:
    folder = CAPTURE_ROOT / group
    ready = _read(folder / "READY.json")
    if not ready or not ready.get("run_id"):
        return "no READY.json"
    run_id = str(ready["run_id"])
    path = folder / "UPLOAD_RESULT.json"
    res = _read(path) or {}
    if res.get("run_id") == run_id:
        if res.get("status") == "shipped" and res.get("archive") == "failed" \
                and res.get("archive_attempts", 0) < MAX_ATTEMPTS:
            _archive_into(res, group, folder)
            _write(path, res)
            return f"{run_id} archive {res['archive']}"
        if res.get("status") in ("shipped", "gave_up"):
            return f"{run_id} already {res['status']}"
        attempts = res.get("attempts", 0)
    else:
        attempts = 0
    if group == "mengxi" and _nomination_job_running():
        return "nomination job running; next poll"
    res = {"run_id": run_id, "status": "running", "attempts": attempts + 1, "started_at": _now(), "ready": ready}
    _write(path, res)
    try:
        out = load_binzhou(folder, ready.get("since")) if group == "binzhou" else load_mengxi(folder)
        res.update(status="shipped", output=out[-1500:])
    except Exception as exc:  # noqa: BLE001
        res.update(status="gave_up" if res["attempts"] >= MAX_ATTEMPTS else "failed", error=str(exc)[-1500:])
        if res["status"] == "gave_up":
            notify(f"{group} {run_id}: upload failed {MAX_ATTEMPTS} times, see UPLOAD_RESULT.json")
    _archive_into(res, group, folder)
    res["finished_at"] = _now()
    _write(path, res)
    return f"{run_id} {res['status']} (archive {res['archive']})"


def _archive_into(res: dict, group: str, folder: Path) -> None:
    try:
        archive(group, folder)
        res["archive"] = "ok"
        res.pop("archive_error", None)
    except Exception as exc:  # noqa: BLE001
        res["archive"] = "failed"
        res["archive_error"] = str(exc)[-500:]
        res["archive_attempts"] = res.get("archive_attempts", 0) + 1


def main() -> int:
    CAPTURE_ROOT.mkdir(parents=True, exist_ok=True)
    with open(CAPTURE_ROOT / ".upload.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return 0  # the previous poll is still uploading
        for group in GROUPS:
            (CAPTURE_ROOT / group).mkdir(exist_ok=True)
            try:
                msg = process(group)
            except Exception as exc:  # noqa: BLE001 - one group's problem must not stop the other
                msg = f"error {type(exc).__name__}: {exc}"
            if msg != "no READY.json" and not msg.endswith(("already shipped", "already gave_up")):
                print(f"{_now()} {group}: {msg}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
