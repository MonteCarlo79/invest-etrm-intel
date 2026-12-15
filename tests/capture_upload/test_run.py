"""capture_upload: each new READY run is loaded once, retried on failure, archived to S3 best-effort;
蒙西 workbooks are staged into the nomination drop without duplicates."""
import json

import pytest

from services.capture_upload import run


@pytest.fixture
def env(tmp_path, monkeypatch):
    root = tmp_path / "capture"
    for g in run.GROUPS:
        (root / g).mkdir(parents=True)
    calls = {"load": [], "archive": [], "notify": []}
    monkeypatch.setattr(run, "CAPTURE_ROOT", root)
    monkeypatch.setattr(run.collector, "FEISHU_ROOT", tmp_path / "drop")
    monkeypatch.setattr(run, "_nomination_job_running", lambda: False)
    monkeypatch.setattr(run, "load_binzhou", lambda folder, since: calls["load"].append(("binzhou", since)) or "DONE")
    monkeypatch.setattr(run, "load_mengxi", lambda folder: calls["load"].append(("mengxi", None)) or "DONE")
    monkeypatch.setattr(run, "archive", lambda group, folder: calls["archive"].append(group))
    monkeypatch.setattr(run, "notify", lambda msg: calls["notify"].append(msg))
    return root, calls


def ready(root, group, run_id, since=None):
    (root / group / "READY.json").write_text(json.dumps(
        {"run_id": run_id, "finished_at": "2026-12-15T23:00:00+08:00", "since": since}))


def result(root, group):
    return json.loads((root / group / "UPLOAD_RESULT.json").read_text())


def test_a_new_run_is_loaded_once_and_archived(env):
    root, calls = env
    ready(root, "binzhou", "r1", since="2026-12-14")
    run.main()
    run.main()
    assert calls["load"] == [("binzhou", "2026-12-14")]
    assert calls["archive"] == ["binzhou"]
    assert result(root, "binzhou")["status"] == "shipped"


def test_a_later_run_is_loaded_again(env):
    root, calls = env
    ready(root, "mengxi", "r1")
    run.main()
    ready(root, "mengxi", "r2")
    run.main()
    assert calls["load"] == [("mengxi", None), ("mengxi", None)]
    assert result(root, "mengxi")["run_id"] == "r2"


def test_a_failed_load_is_retried_then_reported_once(env, monkeypatch):
    root, calls = env

    def boom(folder, since):
        raise RuntimeError("s3 cp failed")

    monkeypatch.setattr(run, "load_binzhou", boom)
    ready(root, "binzhou", "r1")
    for _ in range(run.MAX_ATTEMPTS + 2):
        run.main()
    res = result(root, "binzhou")
    assert (res["status"], res["attempts"]) == ("gave_up", run.MAX_ATTEMPTS)
    assert len(calls["notify"]) == 1


def test_an_archive_failure_does_not_block_and_is_retried(env, monkeypatch):
    root, calls = env
    outcomes = iter([RuntimeError("link dropped"), None])

    def flaky(group, folder):
        err = next(outcomes)
        if err:
            raise err
        calls["archive"].append(group)

    monkeypatch.setattr(run, "archive", flaky)
    ready(root, "binzhou", "r1")
    run.main()
    assert (result(root, "binzhou")["status"], result(root, "binzhou")["archive"]) == ("shipped", "failed")
    run.main()
    assert result(root, "binzhou")["archive"] == "ok"
    assert calls["load"] == [("binzhou", None)]


def test_mengxi_waits_while_the_nomination_job_runs(env, monkeypatch):
    root, calls = env
    monkeypatch.setattr(run, "_nomination_job_running", lambda: True)
    ready(root, "mengxi", "r1")
    run.main()
    assert calls["load"] == []
    assert not (root / "mengxi" / "UPLOAD_RESULT.json").exists()


def test_stage_mengxi_copies_new_and_changed_workbooks_only(tmp_path, monkeypatch):
    monkeypatch.setattr(run.collector, "FEISHU_ROOT", tmp_path / "drop")
    files = tmp_path / "cap" / "files"
    files.mkdir(parents=True)
    (files / "a.xlsx").write_bytes(b"1234")
    (files / "b.xls").write_bytes(b"xy")
    (files / "note.txt").write_text("not a workbook")
    assert run.stage_mengxi(tmp_path / "cap") == 2
    assert run.stage_mengxi(tmp_path / "cap") == 0      # same name and size: already in the drop
    (files / "a.xlsx").write_bytes(b"123456")          # re-posted with new content
    assert run.stage_mengxi(tmp_path / "cap") == 1
    names = sorted(p.name for p in (tmp_path / "drop" / "codex").iterdir())
    assert len(names) == 3 and names[0].startswith("a(codex-") and "a.xlsx" in names
