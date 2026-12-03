from services.hermes import province_dossier as pd


def test_adopt_ignores_other_text():
    assert pd.adopt("采纳这个建议吧，顺便看看蒙西") is None
    assert pd.adopt("hello") is None


def test_adopt_picks_newest_draft(monkeypatch):
    written = {}

    class C:
        def list_items(self, path):
            return [{"name": "蒙西-2026-12-06.md", "file": {}}, {"name": "蒙西-2026-12-13.md", "file": {}},
                    {"name": "山东-2026-12-13.md", "file": {}}]

    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": f"doc:{path or 'live'}")
    monkeypatch.setattr(pd, "write_note", lambda path, text: written.setdefault(path, text) or True)
    reply = pd.adopt("采纳 蒙西")
    assert "蒙西-2026-12-13.md" in reply
    assert written["provinces/蒙西.md"] == "doc:provinces/_drafts/蒙西-2026-12-13.md"
    assert any(k.startswith("provinces/_archive/蒙西-") for k in written)


def test_adopt_without_draft(monkeypatch):
    class C:
        def list_items(self, path):
            return []
    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    assert "没有找到" in pd.adopt("采纳 甘肃")


def test_dossier_context(monkeypatch):
    pd._CACHE.clear()
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "# 山东档案" if p == "山东" else "")
    assert "山东档案" in pd.dossier_context("山东明年签约策略怎么看")
    assert pd.dossier_context("甘肃调频") == ""
    assert pd.dossier_context("今天天气") == ""


def test_num_handles_nan():
    assert pd._num(float("nan")) == "—"
    assert pd._num(None) == "—"
    assert pd._num(1234.56) == "1,234.6"
