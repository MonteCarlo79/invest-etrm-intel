"""Read-only fetch of both Feishu groups in one browser session."""
import json
import logging
from datetime import date
from pathlib import Path

import pytest

from services.wecom_nominations import feishu_fetch as ff


class _Keyboard:
    def __init__(self):
        self.calls = []

    def press(self, *a, **k):
        self.calls.append(("press", a))

    def type(self, *a, **k):
        self.calls.append(("type", a))


class _Loc:
    def __init__(self, listed):
        self.listed, self.clicked = listed, 0

    @property
    def first(self):
        return self

    def wait_for(self, timeout=None):
        if not self.listed:
            raise TimeoutError("not listed")

    def click(self):
        self.clicked += 1


class _Page:
    def __init__(self, listed):
        self.keyboard, self.url, self.loc = _Keyboard(), "https://envision-energy.feishu.cn/next/messenger/", _Loc(listed)

    def goto(self, url, timeout=None):
        self.url = url

    def get_by_text(self, text, exact=False):
        return self.loc


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(ff.time, "sleep", lambda s: None)


def test_groups_config():
    names = [g.name for g in ff.GROUPS]
    assert names == ["资产管理-储能场站日报群", "滨州储能对接群"]
    mx, bz = ff.GROUPS
    assert (mx.drop_root, mx.manifest, mx.read_chat, mx.mirror) == (ff.FEISHU_ROOT, False, False, None)
    assert (bz.drop_root, bz.manifest, bz.read_chat) == (ff.BINZHOU_ROOT, True, True)
    assert bz.mirror == Path("data/raw/nomination/山东滨州储能/飞书")
    assert ff.FEISHU_ROOT not in bz.drop_root.parents and bz.drop_root != ff.FEISHU_ROOT


def test_open_group_never_types():
    pg = _Page(listed=False)
    with pytest.raises(ff.GroupNotFound):
        ff.open_group(pg, "滨州储能对接群", reload=True)
    assert pg.keyboard.calls == []


def test_open_group_clicks_when_listed():
    pg = _Page(listed=True)
    ff.open_group(pg, "滨州储能对接群", reload=False)
    assert pg.loc.clicked == 1 and pg.keyboard.calls == []


def test_one_group_failure_does_not_stop_the_other(monkeypatch):
    seen = []

    def fake(pg, cfg, reload, max_files):
        seen.append((cfg.name, reload))
        if cfg.name == "资产管理-储能场站日报群":
            raise RuntimeError("files tab broke")
        return {"listed": 3, "new": 1, "downloaded": 1, "failed": 0}

    monkeypatch.setattr(ff, "_fetch_group", fake)
    out = ff._fetch_groups(object(), ff.GROUPS, 40)
    assert "files tab broke" in out["资产管理-储能场站日报群"]["error"]
    assert out["滨州储能对接群"]["downloaded"] == 1
    assert seen == [("资产管理-储能场站日报群", True), ("滨州储能对接群", True)]   # page reloaded after a failure


def test_group_not_found_notifies_and_continues_without_reload(monkeypatch):
    notes, seen = [], []
    monkeypatch.setattr(ff, "_notify", notes.append)

    def fake(pg, cfg, reload, max_files):
        seen.append((cfg.name, reload))
        if cfg.name == "资产管理-储能场站日报群":
            raise ff.GroupNotFound("not listed")
        return {"downloaded": 0}

    monkeypatch.setattr(ff, "_fetch_group", fake)
    out = ff._fetch_groups(object(), ff.GROUPS, 40)
    assert "error" in out["资产管理-储能场站日报群"] and notes and "pin" in notes[0]
    assert seen[1] == ("滨州储能对接群", False)


def test_session_expiry_stops_the_fetch(monkeypatch):
    def fake(pg, cfg, reload, max_files):
        raise ff.SessionExpired("login page")

    monkeypatch.setattr(ff, "_fetch_group", fake)
    with pytest.raises(ff.SessionExpired):
        ff._fetch_groups(object(), ff.GROUPS, 40)


def test_manifest_line_written(tmp_path):
    cfg = ff.GroupConfig("滨州储能对接群", tmp_path, manifest=True, read_chat=True)
    dest = tmp_path / "files" / "2026-12" / "日前充放电填充模板.xlsx"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"x")
    row = ff.parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 Dec 9")
    ff._record_download(cfg, row, date(2026, 12, 9), 0, dest)
    line = json.loads((tmp_path / "manifest.jsonl").read_text().splitlines()[0])
    assert set(line) == {"name", "size", "sender", "row_date", "seq", "downloaded_at", "path"}
    assert {k: line[k] for k in ("name", "size", "sender", "row_date", "seq", "path")} == {
        "name": "日前充放电填充模板.xlsx", "size": "10.6 KB", "sender": "高婷婷",
        "row_date": "2026-12-09", "seq": 0, "path": "files/2026-12/日前充放电填充模板.xlsx"}
    assert line["downloaded_at"]


def test_mirror_copy_best_effort(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cfg = ff.GroupConfig("滨州储能对接群", tmp_path / "drop", manifest=True, read_chat=True,
                         mirror=Path("data/raw/nomination/山东滨州储能/飞书"))
    dest = tmp_path / "drop" / "files" / "2026-12" / "a.xlsx"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"x")
    assert ff._mirror(cfg, dest) is None                         # not the launchd checkout: skip quietly
    Path("data/raw/nomination/山东滨州储能").mkdir(parents=True)
    out = ff._mirror(cfg, dest)
    assert out == Path("data/raw/nomination/山东滨州储能/飞书/2026-12/a.xlsx") and out.read_bytes() == b"x"


def test_fetch_feishu_logs_each_group(monkeypatch, caplog):
    from services.wecom_nominations import run_daily
    monkeypatch.setattr(ff, "fetch", lambda: {"资产管理-储能场站日报群": {"downloaded": 2},
                                              "滨州储能对接群": {"error": "not listed"}})
    with caplog.at_level(logging.INFO):
        run_daily.fetch_feishu()
    recs = {r.getMessage().split(":")[0]: r for r in caplog.records if r.getMessage().startswith("feishu ")}
    assert set(recs) == {"feishu 资产管理-储能场站日报群", "feishu 滨州储能对接群"}   # one line per group
    assert recs["feishu 资产管理-储能场站日报群"].levelno == logging.INFO
    assert recs["feishu 滨州储能对接群"].levelno == logging.ERROR and "not listed" in recs["feishu 滨州储能对接群"].getMessage()
