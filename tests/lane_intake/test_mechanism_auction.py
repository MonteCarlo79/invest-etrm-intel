"""lane_intake.mechanism_auction: every finished lane-11 batch not yet in the 04 ledger becomes one intake note
in 04 plus a ledger row; a batch whose summary fails stays unlisted and is retried the next day. Synthetic data."""
import json
from datetime import date

from services.lane_intake import mechanism_auction as ma

TODAY = date(2026, 12, 17)
OUT = {"summary": ["山东第二轮机制电价出清 0.330 元/kWh"],
       "facts": [{"province": "山东", "round": "第二轮", "subject": "测试项目", "item": "机制电价", "value": "0.330 元/kWh",
                  "source": "transcript.md"}],
       "our_projects": ["测试项目 中标 50 MW"], "deadlines": ["12-31 前提交承诺书"], "unverified": ["规模是否含配储 待核"]}


def work(tmp_path):
    w = tmp_path / "work"
    (w / "11_mechanism_auction" / "inbox").mkdir(parents=True)
    (w / "04_investment_policy" / "机制竞价").mkdir(parents=True)
    (w / "04_investment_policy" / "机制竞价" / "_intake_ledger.md").write_text(
        "# ledger\n\n| Batch | Collected | Intake note | Merged into trackers |\n|---|---|---|---|\n", encoding="utf-8")
    return w


def batch(w, name, files=None, ready=True):
    d = w / "11_mechanism_auction" / "inbox" / name
    d.mkdir()
    for rel, body in (files or {"transcript.md": "群聊：第二轮出清价 0.330"}).items():
        (d / rel).parent.mkdir(parents=True, exist_ok=True)
        (d / rel).write_bytes(body if isinstance(body, bytes) else body.encode("utf-8"))
    if ready:
        (d / "READY").write_text("")
    return d


def test_pending_batches_skip_unfinished_and_ledgered_ones(tmp_path):
    w = work(tmp_path)
    batch(w, "20261216_山东群"); batch(w, "20261217_广西群"); batch(w, "20261217_飞书群", ready=False)
    with (w / "04_investment_policy/机制竞价/_intake_ledger.md").open("a", encoding="utf-8") as f:
        f.write("| 20261216_山东群 | 2026-12-16 | intake/20261216_山东群.md (auto) | |\n")
    assert [b.name for b in ma.pending_batches(w)] == ["20261217_广西群"]


def test_gather_reads_batch_text_and_the_matching_capture_note_and_lists_other_files(tmp_path):
    w = work(tmp_path)
    b = batch(w, "20261217_山东群", {"transcript.md": "第二轮 0.330", "ocr/1.txt": "截图文字", "结果.xlsx": b"\x00\x01"})
    (w / "11_mechanism_auction" / "机制竞价_山东群_20261217.md").write_text("采集笔记：要点", encoding="utf-8")
    (w / "11_mechanism_auction" / "机制竞价_广西群_20261217.md").write_text("另一个群", encoding="utf-8")
    text, others, truncated = ma.gather(w, b)
    assert "第二轮 0.330" in text and "截图文字" in text and "采集笔记：要点" in text and "另一个群" not in text
    assert others == ["结果.xlsx"] and truncated is False


def test_gather_truncates_long_input(tmp_path, monkeypatch):
    w = work(tmp_path)
    monkeypatch.setattr(ma, "MAX_CHARS", 100)
    text, _, truncated = ma.gather(w, batch(w, "20261217_山东群", {"transcript.md": "长" * 500}))
    assert truncated and len(text) <= 100


def test_run_writes_one_intake_note_and_a_ledger_row(tmp_path):
    w = work(tmp_path)
    batch(w, "20261217_山东群")
    res = ma.run(w, TODAY, generate=lambda instructions, data, fields: OUT)
    note = (w / "04_investment_policy/机制竞价/intake/20261217_山东群.md").read_text(encoding="utf-8")
    assert "山东第二轮机制电价出清 0.330 元/kWh" in note and "| 山东 | 第二轮 | 测试项目 | 机制电价 | 0.330 元/kWh | transcript.md |" in note
    assert "规模是否含配储 待核" in note and "12-31 前提交承诺书" in note
    ledger = (w / "04_investment_policy/机制竞价/_intake_ledger.md").read_text(encoding="utf-8")
    assert "| 20261217_山东群 | 2026-12-17 | intake/20261217_山东群.md (auto) |  |" in ledger
    assert res["collected"] == ["20261217_山东群"] and res["failed"] == {}
    assert ma.pending_batches(w) == []


def test_a_failed_summary_leaves_the_batch_for_tomorrow(tmp_path):
    w = work(tmp_path)
    batch(w, "20261217_山东群")
    def boom(instructions, data, fields):
        raise RuntimeError("Codex exec failed (1). Check login and network.")
    res = ma.run(w, TODAY, generate=boom)
    assert res["collected"] == [] and "Codex exec failed" in res["failed"]["20261217_山东群"]
    assert not (w / "04_investment_policy/机制竞价/intake").exists() or not any((w / "04_investment_policy/机制竞价/intake").iterdir())
    assert [b.name for b in ma.pending_batches(w)] == ["20261217_山东群"]


def test_a_truncated_batch_says_so_in_its_note(tmp_path, monkeypatch):
    w = work(tmp_path)
    monkeypatch.setattr(ma, "MAX_CHARS", 50)
    batch(w, "20261217_山东群", {"transcript.md": "长" * 200, "截图.png": b"\x89PNG"})
    ma.run(w, TODAY, generate=lambda instructions, data, fields: OUT)
    note = (w / "04_investment_policy/机制竞价/intake/20261217_山东群.md").read_text(encoding="utf-8")
    assert "输入已截断" in note and "截图.png" in note
