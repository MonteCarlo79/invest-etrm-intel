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
