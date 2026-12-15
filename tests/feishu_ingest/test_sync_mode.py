import importlib.util
import sys
from pathlib import Path

import pytest

_p = Path(__file__).resolve().parents[2] / "services/feishu_ingest/weekly_sync.py"
_s = importlib.util.spec_from_file_location("weekly_sync", _p)
ws = importlib.util.module_from_spec(_s)
sys.modules["weekly_sync"] = ws
_s.loader.exec_module(ws)

FOLDERS = ["内部-各省专题研究", "官方-各省披露文件", "对内-项目测算情况"]


def test_daily_drops_only_guanfang():
    assert ws.folders_for_mode("daily", FOLDERS) == ["内部-各省专题研究", "对内-项目测算情况"]


def test_full_returns_all():
    assert ws.folders_for_mode("full", FOLDERS) == FOLDERS


def test_unknown_mode_raises():
    with pytest.raises(ValueError):
        ws.folders_for_mode("hourly", FOLDERS)


def test_offline_exits_2_before_feishu(monkeypatch, tmp_path):
    monkeypatch.setattr(ws, "LOG", tmp_path / "w.log")
    import services.wecom_nominations.run_daily as rd
    monkeypatch.setattr(rd, "wait_for_network", lambda *a, **k: False)
    monkeypatch.setattr(ws, "sessions_ok", lambda *a: pytest.fail("touched Feishu"))
    monkeypatch.setattr(sys, "argv", ["weekly_sync.py", "--mode", "daily"])
    assert ws.main() == 2


@pytest.mark.parametrize("mode,code,notified", [("full", 3, True), ("daily", 0, False)])
def test_lock_contention(monkeypatch, tmp_path, mode, code, notified):
    import fcntl
    import services.wecom_nominations.run_daily as rd
    (tmp_path / "logs").mkdir()
    monkeypatch.setattr(ws, "H", tmp_path)
    monkeypatch.setattr(ws, "LOG", tmp_path / "w.log")
    monkeypatch.setattr(rd, "wait_for_network", lambda *a, **k: True)
    msgs = []
    monkeypatch.setattr(ws, "notify", msgs.append)
    monkeypatch.setattr(ws, "sessions_ok", lambda *a: pytest.fail("ran despite lock"))
    held = open(tmp_path / "logs/weekly.lock", "w")
    fcntl.flock(held, fcntl.LOCK_EX)
    monkeypatch.setattr(sys, "argv", ["weekly_sync.py", "--mode", mode])
    assert ws.main() == code
    assert bool(msgs) == notified


@pytest.mark.parametrize("mode,notified", [("full", True), ("daily", False)])
def test_nothing_new_notifies_only_in_full_mode(monkeypatch, tmp_path, mode, notified):
    import json
    import services.wecom_nominations.run_daily as rd
    (tmp_path / "logs").mkdir()
    (tmp_path / "config.json").write_text(json.dumps({"shared_root": "R"}))
    (tmp_path / "logs/tree_scope.json").write_text("[]")
    (tmp_path / "logs/tree_guanfang.json").write_text("[]")
    monkeypatch.setattr(ws, "H", tmp_path)
    monkeypatch.setattr(ws, "LOG", tmp_path / "w.log")
    monkeypatch.setattr(ws, "KNOWN", tmp_path / "logs/known_urls.json")
    monkeypatch.setattr(rd, "wait_for_network", lambda *a, **k: True)
    monkeypatch.setattr(ws, "sessions_ok", lambda *a: (True, ""))
    monkeypatch.setattr(ws, "list_tree", lambda *a: [])
    monkeypatch.setattr(ws, "exported", lambda: {})
    monkeypatch.setattr(ws, "known_urls", lambda: set())
    monkeypatch.setattr(ws, "select", lambda *a: ([], {"new": 0, "changed": 0, "unparsed": 0}))
    msgs = []
    monkeypatch.setattr(ws, "notify", msgs.append)
    monkeypatch.setattr(sys, "argv", ["weekly_sync.py", "--mode", mode])
    assert ws.main() == 0
    assert msgs == (["No new or changed documents this week"] if notified else [])


def _fake_playwright(fails):
    """sync_playwright stand-in: each goto raises a timeout while `fails` is non-empty."""
    from playwright.sync_api import TimeoutError as PwTimeout

    class Page:
        url = ""
        def goto(self, url, timeout):
            if fails:
                fails.pop()
                raise PwTimeout("Timeout 120000ms exceeded.")
            self.url = url
        def wait_for_timeout(self, ms): pass
        def locator(self, sel): return type("L", (), {"count": lambda self: 0})()
        def close(self): pass

    class Browser:
        def new_context(self, storage_state): return type("C", (), {"new_page": lambda self: Page()})()
        def close(self): pass

    class PW:
        chromium = type("Ch", (), {"launch": lambda self, headless: Browser()})()
        def __enter__(self): return self
        def __exit__(self, *a): return False

    return lambda: PW()


@pytest.fixture
def feishu_home(monkeypatch, tmp_path):
    import json
    (tmp_path / "config.json").write_text(json.dumps({"home": "https://x.feishu.cn/drive/home/"}))
    monkeypatch.setattr(ws, "H", tmp_path)
    monkeypatch.setattr(ws, "LOG", tmp_path / "w.log")
    monkeypatch.setattr(ws.time, "sleep", lambda s: None)
    return tmp_path


def test_login_check_retries_until_page_loads(monkeypatch, feishu_home):
    fails = [1, 1]  # two timeouts, then the page loads
    monkeypatch.setattr("playwright.sync_api.sync_playwright", _fake_playwright(fails))
    assert ws.sessions_ok([]) == (True, "")
    assert fails == []


def test_login_check_gives_up_after_three_tries(monkeypatch, feishu_home):
    monkeypatch.setattr("playwright.sync_api.sync_playwright", _fake_playwright([1, 1, 1]))
    with pytest.raises(ws.FeishuUnreachable):
        ws.sessions_ok([])


def test_unreachable_feishu_stops_cleanly(monkeypatch, tmp_path):
    import services.wecom_nominations.run_daily as rd
    (tmp_path / "logs").mkdir()
    monkeypatch.setattr(ws, "H", tmp_path)
    monkeypatch.setattr(ws, "LOG", tmp_path / "w.log")
    monkeypatch.setattr(rd, "wait_for_network", lambda *a, **k: True)
    msgs = []
    monkeypatch.setattr(ws, "notify", msgs.append)
    def unreachable(*a):
        raise ws.FeishuUnreachable("x.feishu.cn: Timeout")
    monkeypatch.setattr(ws, "sessions_ok", unreachable)
    monkeypatch.setattr(sys, "argv", ["weekly_sync.py", "--mode", "daily"])
    assert ws.main() == 2
    assert msgs == []
    assert "did not load after 3 tries" in (tmp_path / "w.log").read_text()

