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


def test_dossier_updated_parses_frontmatter():
    assert pd._dossier_updated("---\nnote_type: province_dossier\nupdated: 2026-12-03\n---\n# x") == "2026-12-03"
    assert pd._dossier_updated("# no frontmatter") is None


def test_refresh_skips_when_no_new_kb_docs(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "---\nupdated: 2026-12-03\n---\n")
    monkeypatch.setattr(pd, "new_kb_docs_since", lambda p, d, u: 0)
    monkeypatch.setattr(pd, "build_dossier", lambda *a: (_ for _ in ()).throw(AssertionError("must not build")))
    assert "跳过" in pd.refresh("甘肃", "pg", "k", only_if_new=True)


def test_refresh_builds_draft_when_new_docs(monkeypatch):
    written = {}
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "---\nupdated: 2026-12-03\n---\n")
    monkeypatch.setattr(pd, "new_kb_docs_since", lambda p, d, u: 4)
    monkeypatch.setattr(pd, "build_dossier", lambda *a: "NEW")
    monkeypatch.setattr(pd, "write_note", lambda path, text: written.setdefault(path, text) or True)
    out = pd.refresh("甘肃", "pg", "k", only_if_new=True)
    assert "新草稿" in out and "4" in out
    assert any(k.startswith("provinces/_drafts/甘肃-") for k in written)


def test_covered_provinces():
    assert len(pd.DOSSIER_PROVINCES) == 27 and {"蒙西", "蒙东", "河北南网"} <= set(pd.DOSSIER_PROVINCES)
