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

    def fake(pg, cfg, reload, max_files, **kw):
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

    def fake(pg, cfg, reload, max_files, **kw):
        seen.append((cfg.name, reload))
        if cfg.name == "资产管理-储能场站日报群":
            raise ff.GroupNotFound("not listed")
        return {"downloaded": 0}

    monkeypatch.setattr(ff, "_fetch_group", fake)
    out = ff._fetch_groups(object(), ff.GROUPS, 40)
    assert "error" in out["资产管理-储能场站日报群"] and notes and "pin" in notes[0]
    assert seen[1] == ("滨州储能对接群", False)


def test_session_expiry_stops_the_fetch(monkeypatch):
    def fake(pg, cfg, reload, max_files, **kw):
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


class _LazyPanel:
    """A Files tab whose rows load in pages after scrolls: 14 rows, 28 after one scroll, all 32 only
    after four (live 2026-12-15: the last page came ~3 polls after the previous one)."""
    url = "https://envision-energy.feishu.cn/next/messenger/"

    def __init__(self):
        self.wheels = 0
        self.rows = [f"日内机组计划出清数据 ({i}).xlsx 24.1 KB 用户174271 Dec {5 + i % 9}" for i in range(32)]
        panel = self

        class _Mouse:
            def move(self, *a):
                pass

            def wheel(self, *a):
                panel.wheels += 1

        self.mouse, self.keyboard = _Mouse(), _Keyboard()

    def loaded(self):
        return self.rows[:14 if self.wheels < 1 else 28 if self.wheels < 4 else 32]

    def get_by_text(self, *a, **k):
        return type("L", (), {"count": lambda self: 1})()

    def inner_text(self, sel):
        return ""

    def screenshot(self, path):
        Path(path).write_bytes(b"")

    def content(self):
        return ""


class _El:
    def __init__(self, text):
        self.text = text

    def inner_text(self):
        return self.text


def test_lazy_files_tab_reaches_the_last_page(tmp_path, monkeypatch):
    pg = _LazyPanel()
    monkeypatch.setattr(ff, "open_group", lambda pg, name, reload: None)
    monkeypatch.setattr(ff, "_files_panel", lambda pg: 100.0)
    monkeypatch.setattr(ff, "_panel_file_names", lambda pg, x: [_El(t) for t in pg.loaded()])
    monkeypatch.setattr(ff, "_row_of", lambda el: el)

    class _DL:
        def __init__(self, name):
            self.suggested_filename = name

        def save_as(self, path):
            Path(path).write_bytes(b"x")

    monkeypatch.setattr(ff, "_download", lambda pg, el, row, x: _DL(el.text.split(" 24.1 KB")[0]))
    cfg = ff.GroupConfig("滨州储能对接群", tmp_path, manifest=True, read_chat=False)
    stats = ff._fetch_group(pg, cfg, True, 100)
    assert (stats["listed"], stats["downloaded"], stats["unparsed"]) == (32, 32, 0)


def test_seed_counts_marks_old_downloaded_rows():
    k_max = {"a.xlsx|1 KB|x|2026-12-13": 2, "a.xlsx|1 KB|x|2026-12-15": 1,
             "b (1).xls|2 KB|x|2026-12-10": 1, "c.xlsx|3 KB|y|2026-12-09": 1}
    names = ff.local_names([Path("2026-12/a.xlsx"), Path("2026-12/a(1).xlsx"), Path("2026-12/b (1)(2).xls")])
    assert ff.seed_counts(k_max, date(2026, 12, 14), names) == {"a.xlsx|1 KB|x|2026-12-13": 2,
                                                                "b (1).xls|2 KB|x|2026-12-10": 1}


def test_seed_run_lists_everything_and_downloads_nothing(tmp_path, monkeypatch):
    pg = _LazyPanel()
    monkeypatch.setattr(ff, "open_group", lambda pg, name, reload: None)
    monkeypatch.setattr(ff, "_files_panel", lambda pg: 100.0)
    monkeypatch.setattr(ff, "_panel_file_names", lambda pg, x: [_El(t) for t in pg.loaded()])
    monkeypatch.setattr(ff, "_row_of", lambda el: el)
    monkeypatch.setattr(ff, "_download", lambda *a: pytest.fail("seed run must not download"))
    (tmp_path / "2026-12").mkdir()
    for i in (0, 9, 31):
        (tmp_path / "2026-12" / f"日内机组计划出清数据 ({i}).xlsx").write_bytes(b"x")
    cfg = ff.GroupConfig(ff.GROUP, tmp_path)
    stats = ff._fetch_group(pg, cfg, True, 0, seed_before=date(2026, 12, 13))
    seen = ff.Seen.load(tmp_path / ".seen_v2.json")
    assert (stats["listed"], stats["downloaded"], stats["seeded"]) == (32, 0, 3)
    assert sorted(seen.counts) == sorted(k for k in seen.counts if k.split("|")[0] in
                                         {"日内机组计划出清数据 (0).xlsx", "日内机组计划出清数据 (9).xlsx",
                                          "日内机组计划出清数据 (31).xlsx"})
