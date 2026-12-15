"""The daily lane-05 note stays out of the KB unless kb_summary_enabled exists; kb_enabled (docs) is not enough."""
from datetime import datetime

import pytest

from services.feishu_groups import run


@pytest.fixture
def env(tmp_path, monkeypatch):
    state, notes, home = tmp_path / "state", tmp_path / "notes", tmp_path / "home"
    for d in (state, notes, home / "logs"):
        d.mkdir(parents=True)
    monkeypatch.setattr(run, "KB_FLAG", state / "kb_enabled")
    monkeypatch.setattr(run, "SUMMARY_KB_FLAG", state / "kb_summary_enabled")
    monkeypatch.setattr(run, "NOTE_DIR", notes)
    monkeypatch.setattr(run, "H", home)
    (notes / f"资管群_{datetime.now():%Y%m%d}.md").write_text("## 12:30\n- 摘要\n")
    return state, home


def handed_off(home):
    return list((home / "downloads").rglob("*.txt"))


def test_docs_switch_alone_keeps_the_daily_note_out(env):
    state, home = env
    (state / "kb_enabled").write_text("on")
    run.kb_handoff()
    assert handed_off(home) == []


def test_summary_switch_hands_the_daily_note_over(env):
    state, home = env
    (state / "kb_summary_enabled").write_text("on")
    run.kb_handoff()
    assert len(handed_off(home)) == 1
