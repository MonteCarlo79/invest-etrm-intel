"""Hermes mirror of zone rules + per-province override notes."""
import json

from shared import zone_rules as zr


class _HTTPErr(Exception):
    def __init__(self, status):
        super().__init__(str(status))
        self.response = type("R", (), {"status_code": status})()


class _Graph:
    def __init__(self, files, rules=None):
        self.files, self.rules = files, rules
    def read_file_by_path(self, path):
        if path.endswith("zones/_分区规则.md"):
            if self.rules is None:
                raise _HTTPErr(404)
            return self.rules.encode("utf-8")
        name = path.rsplit("/", 1)[1]
        return self.files[name].encode("utf-8")
    def list_items(self, folder):
        assert folder.endswith("/zones")
        return [{"name": n} for n in [*self.files, "_分区规则.md", "README.md"]]


class _Conn:
    def close(self): pass


def _setup(monkeypatch, graph, confirm=True):
    from services.hermes import zone_rules_job as job
    from services.knowledge_pool import vault_ledger, vault_writer
    ups, sets = [], []
    monkeypatch.setattr(vault_writer, "_client", lambda: graph)
    monkeypatch.setattr(vault_writer, "_upload_item",
                        lambda area, fn, text, if_match=None, conflict_behavior="replace":
                        ups.append((area, fn, text, conflict_behavior)) or {"id": "x"})
    monkeypatch.setattr(vault_ledger, "set_setting", lambda conn, k, v: sets.append((k, v)))
    monkeypatch.setattr(vault_ledger, "get_setting", lambda conn, k: dict(sets).get(k) if confirm else None)
    monkeypatch.setattr(job, "_connect", lambda pg_url: _Conn())
    return job, ups, sets


FILES = {
    "宁夏-电网分区.md": "---\nx: 1\n---\n# 宁夏\n- 银川: type=负荷中心 grade=A note=好\n- 坏: type=火星\n" + "字" * 2000,
    "蒙西-电网分区.md": "# 蒙西\n- 普通说明\n",
}


def test_mirror_seeds_and_writes_per_province(monkeypatch):
    job, ups, sets = _setup(monkeypatch, _Graph(FILES, rules=None))
    out = job.mirror_zone_notes("postgresql://x")
    assert len(ups) == 1 and ups[0][3] == "fail" and ups[0][:2] == ("zones", "_分区规则.md")
    d = dict(sets)
    assert json.loads(d["zone_rules"]) == zr.DEFAULTS
    assert json.loads(d["zone_overrides:宁夏"]) == [{"match": "银川", "type": "负荷中心", "grade": "A", "note": "好"}]
    assert json.loads(d["zone_overrides:蒙西"]) == []
    note = d["zone_note:宁夏"]
    assert len(note) == 1500 and note.startswith("# 宁夏") and "---" not in note[:10]
    assert out["status"] == "ok" and sorted(out["provinces"]) == ["宁夏", "蒙西"]
    assert len(out["rejected"]) == 1 and "宁夏" in out["rejected"][0]


def test_mirror_reads_existing_rules_and_fails_unconfirmed(monkeypatch):
    job, ups, sets = _setup(monkeypatch, _Graph(FILES, rules="---\nmin_days: 40\n---\n"))
    job.mirror_zone_notes("postgresql://x")
    assert ups == [] and json.loads(dict(sets)["zone_rules"])["min_days"] == 40
    job, ups, sets = _setup(monkeypatch, _Graph(FILES, rules="---\n---\n"), confirm=False)
    assert job.mirror_zone_notes("postgresql://x")["status"] == "failed"


# ── Task 5: brief 节点 section + vault notes ─────────────────────────────────
from datetime import date

from services.hermes import node_zone_notes as nzn
from services.hermes import weekly_brief as wb
from tests.hermes.test_weekly_brief_delivery import _row, _stages


def _entry(name, zt="平衡", grade="A", **kw):
    e = {"node_name": name, "zone_type": zt, "play": "p", "grade": grade, "value_rank_pct": 90.0,
         "spread_2h_yuan_mwh": 120.0, "midday_gap": -1.0, "evening_gap": 2.0, "night_gap": -3.0}
    e.update(kw)
    return e


def _nodes(n=1):
    out = {}
    for i in range(n):
        out[f"省{i}"] = {"counts": {"送出受限": 2, "光伏富集": 3, "平衡": 5},
                         "grades": {"A": 4, "B": 3, "C": 1}, "window_days": 90, "asof": "2026-12-05",
                         "top": [_entry("n1")], "bottom": [_entry("n2", "送出受限", "C")],
                         "changed": [_entry("n3", grade="B", prev_grade="A")]}
    return out


def _brow(nodes, **stage_over):
    zones = stage_over.get("zones", {"status": "ok", "reason": None, "asof": "2026-12-06"})
    r = _row(stages=_stages(zones=zones))
    r["content"]["nodes"] = nodes
    return r


def _card_text(card):
    return card["elements"][0]["text"]["content"]


def test_card_nodes_section():
    t = _card_text(wb.build_card(_brow(_nodes(10))))
    assert "节点（10 省）" in t
    assert "省0：A 4 · B 3 · C 1 · 送出受限 2 · 光伏富集 3 · 风电富集 0" in t
    assert "省8：" not in t and "另 2 省见笔记" in t
    assert t.count("\n变动：") == 5
    assert "变动：省0 n3 A→B" in t


def test_card_nodes_failed_stage():
    r = _brow({}, zones={"status": "failed", "reason": "table missing", "asof": None})
    assert "⚠️ zones：table missing" in _card_text(wb.build_card(r))
    r = _brow({}, zones={"status": "skipped", "reason": "not requested", "asof": None})
    assert "⏭ zones：not requested" in _card_text(wb.build_card(r))


def test_vault_note_render():
    txt = nzn.render_province_note("省0", _nodes()["省0"], "2026-12-06")
    assert txt.startswith("---\nnote_type: node_zones\nprovince: 省0\nasof: 2026-12-05\nreview_status: draft\n---")
    assert "| 送出受限 | 2 |" in txt and "n1" in txt and "n2" in txt and "A→B" in txt
    assert "[[zones/省0-电网分区]]" in txt and "[[provinces/省0]]" in txt
    assert "接入容量与备案排队：无数据" in txt
    assert "分区类型与评级：按近90天节点电价推断（inferred）；owner_note 标注的为主人覆盖；数值为实测（measured）。" in txt
    assert "本笔记每周自动重写；修改请写入 [[zones/省0-电网分区]]" in txt
    assert "asof: 2026-12-05" in txt and "| 依据 |" in txt and "owner_note" in txt
    assert "| 旧→新 |" in txt and "| A→B |" in txt


def test_vault_note_written_per_province(monkeypatch):
    ups = []
    from services.knowledge_pool import vault_writer as vw
    monkeypatch.setattr(vw, "_upload_item", lambda a, f, t, **k: ups.append((a, f)) or {"path": f})
    assert nzn.write_province_notes(_brow(_nodes(2))) is None
    assert ups == [("nodes", "省0-节点分区.md"), ("nodes", "省1-节点分区.md")]
    monkeypatch.setattr(vw, "_upload_item", lambda *a, **k: None)
    assert nzn.write_province_notes(_brow(_nodes(2)))


def test_card_basis_line():
    assert "依据：近90天节点价格推断；owner_note 覆盖另注" in _card_text(wb.build_card(_brow(_nodes(1))))


def test_grades_absent_renders_dash():
    n = _nodes(1)
    del n["省0"]["grades"]
    assert "省0：A — · B — · C —" in _card_text(wb.build_card(_brow(n)))
    assert "评级：A — · B — · C —" in nzn.render_province_note("省0", n["省0"], "x")


def test_old_row_has_no_nodes_section():
    r = _row()
    assert "节点" not in _card_text(wb.build_card(r))


def test_ok_stage_empty_nodes():
    assert "本周无节点分区结果" in _card_text(wb.build_card(_brow({})))


def test_send_survives_node_note_raise(monkeypatch):
    import psycopg2
    from tests.hermes.test_weekly_brief_delivery import _Conn, _Feishu, _tuple
    from services.knowledge_pool import vault_writer as vw
    monkeypatch.setattr(vw, "_upload_item", lambda *a, **k: {"path": "x"})
    def boom(row): raise RuntimeError("kaput")
    monkeypatch.setattr(nzn, "write_province_notes", boom)
    conn = _Conn(window_row=_tuple(_brow(_nodes(1))))
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: conn)
    fs = _Feishu()
    res = wb.send_weekly_brief("postgresql://x", fs, "ou_1")
    assert len(fs.cards) == 1 and "kaput" in res and "kaput" in _card_text(fs.cards[0][1])


def test_vault_note_bottom_title_and_cell_escaping():
    d = _nodes()["省0"]
    d["bottom"] = [_entry("a|b\nc", "风电富集", "C")]
    txt = nzn.render_province_note("省0", d, "2026-12-06")
    assert "## 受限/回避节点（送出受限、风电富集）" in txt
    assert "| a\\|b c |" in txt


def test_card_provinces_ordered_by_grade_a_then_nodes_then_name():
    nodes = {
        "甲": {"grades": {"A": 1}, "counts": {"平衡": 3}},
        "乙": {"grades": {"A": 5}, "counts": {"平衡": 2}},
        "丙": {"grades": {"A": 1}, "counts": {"平衡": 9}},
        "丁": {"grades": {"A": 1}, "counts": {"平衡": 3}},
    }
    t = _card_text(wb.build_card(_brow(nodes)))
    pos = [t.index(f"{p}：A") for p in ("乙", "丙", "丁", "甲")]
    assert pos == sorted(pos)
    nodes = {f"省{i}": {"grades": {"A": i}, "counts": {"平衡": 1}} for i in range(10)}
    t = _card_text(wb.build_card(_brow(nodes)))
    assert "省9：" in t and "省0：" not in t
