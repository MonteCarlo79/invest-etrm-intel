from pathlib import Path

from shared import agent_notes as an

NOTE = """---
note_type: agent_memory
agent: quant
exported_ids: [3, 7, 9]
---

# Quant — reviewed memory

## methodology
- Use pooled capture  <!-- mem:#3 -->
- Owner-added rule without id
"""


def test_reviewed_notes_strips_frontmatter_and_comments(tmp_path, monkeypatch):
    (tmp_path / "quant.md").write_text(NOTE, encoding="utf-8")
    monkeypatch.setattr(an, "NOTES_DIR", tmp_path)
    text, ids = an.reviewed_notes("quant")
    assert ids == {3, 7, 9}
    assert "exported_ids" not in text and "<!--" not in text
    assert "Use pooled capture" in text and "Owner-added rule" in text
    assert text.startswith("## Reviewed knowledge")


def test_missing_note_is_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(an, "NOTES_DIR", tmp_path)
    assert an.reviewed_notes("trader") == ("", set())


def test_long_note_truncated(tmp_path, monkeypatch):
    (tmp_path / "s.md").write_text("---\nexported_ids: []\n---\n" + "x" * 20000, encoding="utf-8")
    monkeypatch.setattr(an, "NOTES_DIR", tmp_path)
    text, _ = an.reviewed_notes("s", max_chars=1000)
    assert len(text) < 1200 and text.rstrip().endswith("…")


def test_render_note_groups_by_category():
    rows = [(1, "methodology", "capture", "pooled"), (2, "red_flag", "蒙西", "flat days"), (3, "methodology", "x", "y")]
    md = an.render_note("quant", "Quant", rows, today="2026-12-04")
    assert "exported_ids: [1, 2, 3]" in md
    assert md.index("## methodology") < md.index("## red_flag")
    assert "- **capture**：pooled  <!-- mem:#1 -->" in md
