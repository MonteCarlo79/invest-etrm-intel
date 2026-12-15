"""send.py shares the scan's run.lock and must not drop drafts the scan queued while a reply was going out."""
import fcntl
import json

import pytest

from services.feishu_groups import send


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setattr(send, "DRAFTS", tmp_path / "drafts.json")
    monkeypatch.setattr(send, "LOCK", tmp_path / "run.lock")
    return tmp_path


def queue(nos):
    send.DRAFTS.write_text(json.dumps([{"no": n, "group": "资产管理决策", "status": "pending"} for n in nos]))


def test_record_keeps_drafts_queued_during_a_send(state):
    queue([1, 2, 3])                 # send.py read this queue before posting draft 2
    queue([1, 2, 3, 4])              # meanwhile a scan run queued draft 4
    send.record(2, status="sent", sent_at="2026-12-15T14:00")
    q = {d["no"]: d for d in json.loads(send.DRAFTS.read_text())}
    assert sorted(q) == [1, 2, 3, 4]
    assert q[2]["status"] == "sent" and q[4]["status"] == "pending"


def test_queue_lock_waits_for_a_running_scan(state):
    scan = open(send.LOCK, "w")
    fcntl.flock(scan, fcntl.LOCK_EX | fcntl.LOCK_NB)   # the scan holds the lock for its whole run
    with pytest.raises(TimeoutError):
        with send.queue_lock(0.5):
            pass
    scan.close()                                       # scan finished
    with send.queue_lock(0.5):
        pass


def test_record_reports_a_missing_draft(state):
    queue([1])
    with pytest.raises(LookupError):
        send.record(9, status="sent")
