"""capture_upload: finished run folders are archived to S3, loaded, then deleted; failures keep them;
滨州 workbooks stay RETAIN_DAYS and later loads never reach back past deleted ones; 蒙西 drop copies go."""
import json
from datetime import date, timedelta

import pytest

from services.capture_upload import run

TODAY = date.today()


@pytest.fixture
def env(tmp_path, monkeypatch):
    calls = {"archive": [], "binzhou": [], "mengxi": [], "notify": []}
    monkeypatch.setattr(run, "CAPTURE_ROOT", tmp_path / "capture")
    monkeypatch.setattr(run.collector, "FEISHU_ROOT", tmp_path / "drop")
    monkeypatch.setattr(run, "_nomination_job_running", lambda: False)
    monkeypatch.setattr(run, "archive", lambda group, r: calls["archive"].append(r.name))
    monkeypatch.setattr(run, "load_binzhou", lambda merged, floor: calls["binzhou"].append(floor) or "DONE")
    monkeypatch.setattr(run, "load_mengxi", lambda: calls["mengxi"].append(
        sorted(p.name for p in (tmp_path / "drop" / "codex").iterdir())) or "DONE")
    monkeypatch.setattr(run, "notify", lambda msg: calls["notify"].append(msg))
    monkeypatch.setattr(run, "confirm_writers", lambda out: {"t1": {"exit": 0, "log": ["DONE 1"]}})
    return tmp_path / "capture", calls


def make_run(root, group, run_id, workbooks=(), ready=True):
    d = root / group / "inbox" / run_id
    (d / "files").mkdir(parents=True)
    lines = []
    for name, data, row_date, downloaded_at in workbooks:
        (d / "files" / name).write_bytes(data)
        lines.append(json.dumps({"name": name, "size": f"{len(data)} B", "sender": "交易员", "row_date": row_date,
                                 "downloaded_at": downloaded_at, "path": f"files/{name}"}, ensure_ascii=False))
    (d / "manifest.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (d / "chat.json").write_text(json.dumps({"1": {"id": "1", "kind": "text", "text": "已申报"}}), encoding="utf-8")
    if ready:
        (d / "READY").write_text("")
    return d


def last(root, group):
    return json.loads((root / group / "LAST_RESULT.json").read_text(encoding="utf-8"))


def test_finished_runs_are_archived_loaded_then_deleted(env):
    root, calls = env
    day = TODAY.isoformat()
    r1 = make_run(root, "binzhou", "20261215-1000", [("出清.xlsx", b"aaaa", day, f"{day}T10:00:00")])
    r2 = make_run(root, "binzhou", "20261215-1400", [("计划.xlsx", b"bbbb", day, f"{day}T14:00:00")])
    run.main()
    assert calls["archive"] == ["20261215-1000", "20261215-1400"] and calls["binzhou"] == [None]
    assert not r1.exists() and not r2.exists()
    assert last(root, "binzhou")["status"] == "shipped"
    assert len(list((root / "binzhou" / "merged" / "files").rglob("*.xlsx"))) == 2


def test_an_unfinished_run_is_left_alone(env):
    root, calls = env
    r = make_run(root, "binzhou", "20261215-1000", ready=False)
    run.main()
    assert calls["archive"] == [] and r.exists()


def test_a_failed_load_keeps_the_runs_and_notifies_once(env, monkeypatch):
    root, calls = env

    def boom(merged, floor):
        raise RuntimeError("s3 cp failed")

    monkeypatch.setattr(run, "load_binzhou", boom)
    r = make_run(root, "binzhou", "20261215-1000")
    for _ in range(run.MAX_ATTEMPTS + 1):
        run.main()
    assert r.exists() and last(root, "binzhou")["status"] == "failed" and len(calls["notify"]) == 1
    monkeypatch.setattr(run, "load_binzhou", lambda merged, floor: "DONE")
    run.main()
    assert not r.exists() and last(root, "binzhou")["status"] == "shipped"


def test_a_failed_db_write_keeps_the_runs(env, monkeypatch):
    root, calls = env

    def writer_failed(out):
        raise RuntimeError("ECS writer(s) failed")

    monkeypatch.setattr(run, "confirm_writers", writer_failed)
    r = make_run(root, "binzhou", "20261215-1000")
    run.main()
    assert r.exists() and last(root, "binzhou")["status"] == "failed"


def test_confirm_writers_records_exit_codes_and_logs(monkeypatch):
    ids = ["a" * 32, "b" * 32]
    out = "".join(f"INFO ECS writer launched: arn:aws:ecs:x:1:task/bess-platform-cluster/{i}\n" for i in ids)
    exit_codes = {"a" * 32: 0, "b" * 32: 0}

    def fake_aws(*args):
        if args[1] == "describe-tasks":
            return {"tasks": [{"taskArn": f"t/{i}", "lastStatus": "STOPPED", "containers": [{"exitCode": exit_codes[i]}]}
                              for i in ids]}
        return {"events": [{"message": "zones 10 rows"}, {"message": "DONE 10"}]}

    monkeypatch.setattr(run, "_aws_json", fake_aws)
    writes = run.confirm_writers(out)
    assert set(writes) == set(ids) and writes[ids[0]] == {"exit": 0, "log": ["zones 10 rows", "DONE 10"]}
    exit_codes["b" * 32] = 1
    with pytest.raises(RuntimeError, match="failed"):
        run.confirm_writers(out)
    with pytest.raises(RuntimeError, match="no ECS writer"):
        run.confirm_writers("nothing launched")


def test_an_archive_failure_skips_the_load_and_keeps_the_runs(env, monkeypatch):
    root, calls = env

    def no_s3(group, r):
        raise RuntimeError("link dropped")

    monkeypatch.setattr(run, "archive", no_s3)
    r = make_run(root, "binzhou", "20261215-1000")
    run.main()
    assert calls["binzhou"] == [] and r.exists()


def test_merge_pairs_repeat_downloads_in_download_order_and_is_idempotent(tmp_path):
    day = TODAY.isoformat()
    root = tmp_path / "capture"
    a = make_run(root, "binzhou", "run-b", [("结果.xlsx", b"x", day, f"{day}T15:00:00")])
    b = make_run(root, "binzhou", "run-a", [("结果.xlsx", b"x", day, f"{day}T09:00:00")])
    merged = tmp_path / "merged"
    assert run.merge_binzhou([a, b], merged) == 2
    assert run.merge_binzhou([a, b], merged) == 0
    seq = {e["downloaded_at"][11:16]: e["seq"] for e in run._manifest(merged / "manifest.jsonl")}
    assert seq == {"09:00": 0, "15:00": 1}


def test_old_binzhou_workbooks_go_and_later_loads_start_after_them(env):
    root, calls = env
    old, recent = (TODAY - timedelta(days=10)).isoformat(), (TODAY - timedelta(days=1)).isoformat()
    make_run(root, "binzhou", "r1", [("旧.xlsx", b"o", old, f"{old}T10:00:00"),
                                     ("新.xlsx", b"n", recent, f"{recent}T10:00:00")])
    run.main()
    kept = sorted(p.name for p in (root / "binzhou" / "merged" / "files").rglob("*.xlsx"))
    floor = (TODAY - timedelta(days=run.RETAIN_DAYS - 1)).isoformat()
    assert kept == ["新.xlsx"] and last(root, "binzhou")["deleted"]["old_workbooks"] == 1
    make_run(root, "binzhou", "r2")
    run.main()
    assert calls["binzhou"] == [None, floor]


def test_mengxi_workbooks_are_staged_loaded_then_the_drop_is_cleared(env):
    root, calls = env
    r = make_run(root, "mengxi", "r1", [("调度计划表12月.xlsx", b"1234", TODAY.isoformat(), "x")])
    (r / "files" / "note.txt").write_text("not a workbook")
    run.main()
    assert calls["mengxi"] == [["调度计划表12月.xlsx"]]
    assert not r.exists() and list((root.parent / "drop" / "codex").iterdir()) == []


def test_mengxi_waits_while_the_nomination_job_runs(env, monkeypatch):
    root, calls = env
    monkeypatch.setattr(run, "_nomination_job_running", lambda: True)
    r = make_run(root, "mengxi", "r1", [("a.xlsx", b"1", TODAY.isoformat(), "x")])
    run.main()
    assert calls["archive"] == [] and r.exists()


def test_stage_mengxi_keeps_a_changed_same_name_workbook_beside_the_old_one(tmp_path, monkeypatch):
    monkeypatch.setattr(run.collector, "FEISHU_ROOT", tmp_path / "drop")
    root = tmp_path / "capture"
    r1 = make_run(root, "mengxi", "r1", [("a.xlsx", b"1234", "d", "x")])
    r2 = make_run(root, "mengxi", "r2", [("a.xlsx", b"123456", "d", "y")])
    assert run.stage_mengxi([r1]) == 1 and run.stage_mengxi([r1]) == 0 and run.stage_mengxi([r2]) == 1
    assert sorted(p.name for p in (tmp_path / "drop" / "codex").iterdir()) == ["a(codex-r2).xlsx", "a.xlsx"]


def test_feeds_are_registered_in_order():
    assert list(run.FEEDS) == ["mengxi", "binzhou", "weiqiao"]


def test_a_run_with_rejected_days_moves_to_rejected_after_the_load(env, monkeypatch):
    root, calls = env
    bad, good = make_run(root, "fake", "20261216-0700"), make_run(root, "fake", "20261216-1400")

    def load(runs, feed_dir, state, res):
        res["rejected"] = {"20261216-0700": {"bids #6 2026-12-13": "OCR 两次识别不一致"}}
        return "ECS writer launched: x/" + "a" * 32

    monkeypatch.setitem(run.FEEDS, "fake", run.Feed("fake", load=load))
    run.main()
    assert (root / "fake" / "rejected" / "20261216-0700" / "READY").exists()
    assert not bad.exists() and not good.exists()
    res = last(root, "fake")
    assert res["status"] == "shipped" and res["moved_to_rejected"] == ["20261216-0700"]
    assert res["deleted"]["run_folders"] == 1


def test_a_feed_that_wrote_nothing_ships_without_waiting_for_writers(env, monkeypatch):
    root, calls = env
    make_run(root, "fake", "20261216-0700")
    monkeypatch.setattr(run, "confirm_writers", lambda out: pytest.fail("no writer to wait for"))
    monkeypatch.setitem(run.FEEDS, "fake", run.Feed("fake", load=lambda *a: "nothing to load",
                                                    may_write_nothing=True))
    run.main()
    assert last(root, "fake")["status"] == "shipped" and last(root, "fake")["db_writes"] == {}


def test_weiqiao_runs_load_and_a_rejected_run_moves(env, monkeypatch):
    root, calls = env
    make_run(root, "weiqiao", "20261216-0630"); ok = make_run(root, "weiqiao", "20261216-1400")

    def fake(runs, result):
        result.write_text(json.dumps({"rejected": {"20261216-0630": {"bids #6 2026-12-13": "OCR 两次识别不一致"}},
                                      "stats": {"bid_unit_days": 2, "clear_unit_days": 3}, "shipped": True}))
        return "ECS writer launched: x/" + "b" * 32

    monkeypatch.setattr(run, "load_weiqiao", fake)
    run.main()
    res = last(root, "weiqiao")
    assert res["status"] == "shipped" and res["moved_to_rejected"] == ["20261216-0630"]
    assert res["stats"]["clear_unit_days"] == 3 and not ok.exists()


def test_an_all_rejected_weiqiao_run_ships_nothing_and_moves_to_rejected(env, monkeypatch):
    root, calls = env
    make_run(root, "weiqiao", "20261216-0630")

    def fake(runs, result):
        result.write_text(json.dumps({"rejected": {"20261216-0630": {"clear #4 2026-12-13": "点数 95 ≠ 96"}},
                                      "stats": {"bid_unit_days": 0, "clear_unit_days": 0}, "shipped": False}))
        return "nothing to load"

    monkeypatch.setattr(run, "load_weiqiao", fake)
    monkeypatch.setattr(run, "confirm_writers", lambda out: pytest.fail("nothing was written"))
    run.main()
    res = last(root, "weiqiao")
    assert res["status"] == "shipped" and res["db_writes"] == {}
    assert (root / "weiqiao" / "rejected" / "20261216-0630").is_dir()


def test_a_stale_weiqiao_build_result_is_never_reused(env, monkeypatch):
    root, calls = env
    r = make_run(root, "weiqiao", "20261216-1400")
    (root / "weiqiao" / ".last_build.json").write_text(json.dumps(
        {"rejected": {"20261216-1400": {"bids #6 2026-12-12": "OCR 两次识别不一致"}}, "stats": {}}))
    monkeypatch.setattr(run, "load_weiqiao", lambda runs, result: "ECS writer launched: x/" + "c" * 32)
    run.main()
    res = last(root, "weiqiao")
    assert res["status"] == "shipped" and "moved_to_rejected" not in res and not r.exists()


def test_weiqiao_shipped_without_a_writer_fails_and_keeps_the_runs(env, monkeypatch):
    root, calls = env
    r = make_run(root, "weiqiao", "20261216-1400")

    def fake(runs, result):  # RunTask placed no task: the launch line carries no task id
        result.write_text(json.dumps({"rejected": {}, "stats": {"bid_unit_days": 1, "clear_unit_days": 1},
                                      "shipped": True}))
        return "ECS writer launched: None"

    monkeypatch.setattr(run, "load_weiqiao", fake)
    run.main()
    assert last(root, "weiqiao")["status"] == "failed" and r.exists()
