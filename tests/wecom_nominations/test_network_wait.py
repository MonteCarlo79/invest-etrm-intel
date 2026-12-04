"""The Mac runs these jobs from DarkWake, often with no network (2026-12-02/04: every
S3 ship failed after a 25-min retry crawl). Wait for the network up front; give up early."""
import pytest

from services.wecom_nominations import run_daily


def test_wait_for_network_returns_when_reachable(monkeypatch):
    calls = []
    def fake_conn(addr, timeout):
        calls.append(addr)
        if len(calls) < 3:
            raise OSError("no route")
        class S:
            def close(self): pass
        return S()
    monkeypatch.setattr(run_daily.socket, "create_connection", fake_conn)
    monkeypatch.setattr(run_daily.time, "sleep", lambda s: None)
    assert run_daily.wait_for_network(max_wait_s=600, poll_s=30) is True
    assert len(calls) == 3


def test_wait_for_network_gives_up(monkeypatch):
    def fake_conn(addr, timeout):
        raise OSError("no route")
    monkeypatch.setattr(run_daily.socket, "create_connection", fake_conn)
    monkeypatch.setattr(run_daily.time, "sleep", lambda s: None)
    assert run_daily.wait_for_network(max_wait_s=60, poll_s=30) is False


def test_main_exits_without_shipping_when_offline(monkeypatch):
    monkeypatch.setattr(run_daily, "_stay_awake", lambda: None)
    monkeypatch.setattr(run_daily, "wait_for_network", lambda **k: False)
    called = []
    monkeypatch.setattr(run_daily, "fetch_feishu", lambda: called.append("feishu"))
    monkeypatch.setattr(run_daily, "collect", lambda: called.append("collect"))
    with pytest.raises(SystemExit) as ex:
        run_daily.main()
    assert ex.value.code == 2 and called == []
