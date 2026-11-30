"""Feishu group files (from 2026-12-01) flow through the same collector."""
from services.wecom_nominations import collector
from services.wecom_nominations.feishu_fetch import row_key, unique_dest


def test_source_files_scans_wecom_and_feishu_but_not_logs(tmp_path, monkeypatch):
    wc, fs = tmp_path / "wecom", tmp_path / "feishu"
    (wc / "2026-11").mkdir(parents=True)
    (fs / "2026-12").mkdir(parents=True)
    (fs / "logs").mkdir()
    (wc / "2026-11" / "裕昭沙子坝调度计划表11月.xlsx").write_bytes(b"x")
    (fs / "2026-12" / "裕昭沙子坝调度计划表12月.xlsx").write_bytes(b"x")
    (fs / "logs" / "panel_20261201-1100.html").write_text("x")
    (fs / ".seen.json").write_text("[]")
    monkeypatch.setattr(collector, "CACHE_ROOT", wc)
    monkeypatch.setattr(collector, "FEISHU_ROOT", fs)
    names = sorted(f.name for f in collector.source_files())
    assert names == ["裕昭沙子坝调度计划表11月.xlsx", "裕昭沙子坝调度计划表12月.xlsx"]


def test_missing_wecom_cache_still_scans_feishu(tmp_path, monkeypatch):
    fs = tmp_path / "feishu" / "2026-12"
    fs.mkdir(parents=True)
    (fs / "景蓝乌尔图调度计划表12月.xlsx").write_bytes(b"x")
    monkeypatch.setattr(collector, "CACHE_ROOT", tmp_path / "absent")
    monkeypatch.setattr(collector, "FEISHU_ROOT", tmp_path / "feishu")
    assert [f.name for f in collector.source_files()] == ["景蓝乌尔图调度计划表12月.xlsx"]


def test_repeat_upload_gets_wecom_style_version_suffix(tmp_path):
    first = unique_dest(tmp_path, "调度计划表12月.xlsx")
    first.write_bytes(b"x")
    second = unique_dest(tmp_path, "调度计划表12月.xlsx")
    second.write_bytes(b"x")
    assert first.name == "调度计划表12月.xlsx"
    assert second.name == "调度计划表12月(1).xlsx"
    assert unique_dest(tmp_path, "调度计划表12月.xlsx").name == "调度计划表12月(2).xlsx"


def test_row_key_collapses_whitespace():
    assert row_key(" 调度计划表12月.xlsx\n 52 KB  Baozhong Dai \n 12/01 ") == \
        "调度计划表12月.xlsx 52 KB Baozhong Dai 12/01"
