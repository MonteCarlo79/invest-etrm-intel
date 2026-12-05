import pytest
import yaml
from datetime import datetime, timezone
from services.knowledge_pool import vault_writer as vw

DOC = dict(id=4711, title='关于加快推动新能源场站配建储能高质量发展的通知（鲁发改能源2026-632号）', file_name="x.pdf",
           category="policy_doc", province="山东", region_province=None, source_name="feishu:官方/山东/政策",
           published_at=None, created_at=datetime(2026, 12, 4, 17, 30, tzinfo=timezone.utc))


def test_channel_rules():
    assert vw.derive_channel(DOC) == ("feishu_doc", "官方/山东/政策")
    assert vw.derive_channel(dict(DOC, source_name=None, category="futures_weekly"))[0] == "citic"
    assert vw.derive_channel(dict(DOC, source_name=None, file_name="field_note_山东_2026-12-01.md"))[0] == "field_note"
    assert vw.derive_channel(dict(DOC, source_name="上海电力交易中心", file_name="https://a.b/c")) == ("news", "上海电力交易中心 · https://a.b/c")
    assert vw.derive_channel(dict(DOC, source_name=None)) == ("other", "")


def test_path_uses_cst_date_and_doc_id():
    area, name = vw.source_note_path(DOC)
    assert area == "sources/2026/12" and name.startswith("2026-12-05-") and name.endswith("-4711.md")


def test_filename_is_one_safe_segment():
    bad = dict(DOC, title='a/b\\c:d*e?f"g<h>i|j\n😀' + "长" * 200)
    _, name = vw.source_note_path(bad)
    assert "/" not in name and "\\" not in name and "\n" not in name and len(name) <= 120
    assert vw.source_note_path(dict(DOC, title=""))[1] == "2026-12-05-x-4711.md"  # file_name stem
    assert vw.source_note_path(dict(DOC, title="", file_name=""))[1] == "2026-12-05-note-4711.md"


def test_render_frontmatter_and_links():
    text = vw.render_source_note(DOC, "摘要一句话。", "feishu_doc", "官方/山东/政策")
    head = text.split("---")[1]
    assert "note_type: source" in head and "doc_id: 4711" in head and "review_status: draft" in head
    assert 'sender: "未知"' in head and "channel: feishu_doc" in head
    assert "[[provinces/山东]]" in text and "摘要一句话。" in text


def test_render_pending_summary_and_yaml_safe_title():
    text = vw.render_source_note(dict(DOC, title='标题: 含"引号"\n换行'), None, "other", "")
    head = text.split("---")[1]
    assert "summary: pending" in head
    assert "\n换行" not in head
    assert 'title: "' in head


def test_write_returns_none_when_upload_fails(monkeypatch):
    monkeypatch.setattr(vw, "_client", lambda: None)
    assert vw.write_source_note(DOC, "s") is None
    assert vw.last_error == "OneDrive not configured"


def test_upload_error_text_is_kept_and_cleared_on_success(monkeypatch):
    class Bad:
        def upload_file(self, *a, **k):
            raise Exception("invalid_grant: token expired")

    class Good:
        def upload_file(self, *a, **k):
            return {"eTag": "e"}
    monkeypatch.setattr(vw, "_client", lambda: Bad())
    assert vw._upload_item("daily", "x.md", "t") is None
    assert "invalid_grant" in vw.last_error
    monkeypatch.setattr(vw, "_client", lambda: Good())
    assert vw._upload_item("daily", "x.md", "t") is not None
    assert vw.last_error is None


def test_write_returns_path_and_etag(monkeypatch):
    class C:
        def upload_file(self, folder, filename, content, conflict_behavior="replace"):
            return {"eTag": '"abc,1"'}
    monkeypatch.setattr(vw, "_client", lambda: C())
    r = vw.write_source_note(DOC, "s")
    assert r["etag"] == '"abc,1"' and r["path"].startswith("sources/2026/12/")


@pytest.mark.parametrize("title", ["2026", "null", "true", "-", "~", "a\nb: c", "a\tb  c", "x: # y", "1e3", "0x1F", ".nan", "yes"])
def test_frontmatter_roundtrips_with_yaml(title):
    text = vw.render_source_note(dict(DOC, title=title), "s", "other", title, sender=title)
    fm = yaml.safe_load(text.split("---")[1])
    want = " ".join(title.split())
    assert fm["title"] == want and fm["origin"] == want and fm["sender"] == want
    assert fm["doc_id"] == 4711 and fm["province"] == "山东"
    fm2 = yaml.safe_load(vw.render_source_note(DOC, "s", "other", "").split("---")[1])
    assert fm2["sender"] == "未知"


def test_untitled_doc_falls_back_to_file_name_stem():
    doc = dict(DOC, title=None, file_name="山东储能 补偿细则.pdf")
    area, fn = vw.source_note_path(doc)
    assert "山东储能-补偿细则" in fn
    text = vw.render_source_note(doc, None, "other", "")
    assert "\n# 山东储能 补偿细则\n" in text and 'title: "山东储能 补偿细则"' in text
    bare = dict(DOC, title="", file_name="")
    assert "-note-" in vw.source_note_path(bare)[1]
    assert f"\n# 文档 {DOC['id']}\n" in vw.render_source_note(bare, None, "other", "")
