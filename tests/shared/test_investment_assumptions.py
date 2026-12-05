"""Investment assumptions note: parse, seed, precedence, DB load, Hermes mirror."""
import json

from shared import investment_assumptions as ia


def test_parse_defaults_and_overrides():
    text = "---\nhurdle_rate_pct: 9\n---\n\n- 山东.capex_yuan_kwh_bess: 550\n- 冀南.hurdle_rate_pct: 10\n"
    out = ia.parse_note(text)
    assert out["defaults"]["hurdle_rate_pct"] == 9.0
    assert out["defaults"]["capex_yuan_kwh_bess"] == 600
    assert out["overrides"]["山东"] == {"capex_yuan_kwh_bess": 550.0}
    assert out["overrides"]["河北南网"] == {"hurdle_rate_pct": 10.0}


def test_parse_bad_values_fall_back():
    out = ia.parse_note("---\ncapex_yuan_kwh_bess: abc\n---\n- 山东.bogus_key: 1\n- 山东.hurdle_rate_pct: x\n")
    assert out["defaults"] == ia.DEFAULTS and out["overrides"] == {}
    assert ia.parse_note("garbage ---\n::")["defaults"] == ia.DEFAULTS
    assert ia.parse_note(None)["defaults"] == ia.DEFAULTS


def test_for_cell_precedence():
    a = {"defaults": {"hurdle_rate_pct": 9.0}, "overrides": {"山东": {"hurdle_rate_pct": 11.0}}}
    assert ia.for_cell(a, "山东", "hurdle_rate_pct") == 11.0
    assert ia.for_cell(a, "山西", "hurdle_rate_pct") == 9.0
    assert ia.for_cell(a, "山西", "asset_life_years") == ia.DEFAULTS["asset_life_years"]
    assert ia.for_cell({}, "山西", "capex_yuan_kwh_bess") == 600


def test_seed_text_round_trips():
    t = ia.seed_text()
    assert ia.parse_note(t)["defaults"] == ia.DEFAULTS
    assert "label: 沿用代码现值，待主人修订" in t
    assert ia.parse_note(t)["overrides"] == {}


class _Res:
    def __init__(self, row): self.row = row
    def fetchone(self): return self.row


class _Conn:
    def __init__(self, row=None, boom=False): self.row, self.boom, self.closed = row, boom, False
    def execute(self, *a, **k):
        if self.boom:
            raise RuntimeError("db down")
        return _Res(self.row)
    def rollback(self): pass
    def close(self): self.closed = True
    def __enter__(self): return self
    def __exit__(self, *a): self.close()


class _Eng:
    def __init__(self, conn): self.conn = conn
    def connect(self): return self.conn


def test_load_from_db_missing_and_invalid():
    for conn in (_Conn(None), _Conn(("not json",)), _Conn(("[1]",)), _Conn(boom=True)):
        out = ia.load_from_db(_Eng(conn))
        assert out == {"defaults": ia.DEFAULTS, "overrides": {}, "note_asof": None, "source": "default"}


def test_load_from_db_ok():
    payload = {"defaults": {"hurdle_rate_pct": 9}, "overrides": {"山东": {"hurdle_rate_pct": 11}},
               "note_asof": "2026-12-05T00:00:00+00:00", "source": "vault"}
    out = ia.load_from_db(_Eng(_Conn((json.dumps(payload),))))
    assert out["source"] == "vault" and out["overrides"]["山东"]["hurdle_rate_pct"] == 11
    assert out["defaults"]["capex_yuan_kwh_bess"] == 600  # filled from DEFAULTS


# ---- Hermes mirror -------------------------------------------------------
class _HTTPErr(Exception):
    def __init__(self, status):
        super().__init__(str(status))
        self.response = type("R", (), {"status_code": status})()


class _Graph:
    def __init__(self, text=None, status=None):
        self.text, self.status = text, status
    def read_file_by_path(self, path):
        assert path.endswith("investment/投资假设.md")
        if self.status:
            raise _HTTPErr(self.status)
        return self.text.encode("utf-8")


def _setup(monkeypatch, graph, confirm=True):
    from services.hermes import investment_assumptions_job as job
    from services.knowledge_pool import vault_ledger, vault_writer
    ups, sets = [], []
    monkeypatch.setattr(vault_writer, "_client", lambda: graph)
    monkeypatch.setattr(vault_writer, "_upload_item",
                        lambda area, fn, text, if_match=None, conflict_behavior="replace":
                        ups.append((area, fn, text, conflict_behavior)) or {"id": "x"})
    monkeypatch.setattr(vault_ledger, "set_setting", lambda conn, k, v: sets.append((k, v)))
    monkeypatch.setattr(vault_ledger, "get_setting",
                        lambda conn, k: dict(sets).get(k) if confirm else None)
    monkeypatch.setattr(job, "_connect", lambda pg_url: _Conn())
    return job, ups, sets


def test_mirror_seeds_when_absent_and_keeps_mirror_on_error(monkeypatch):
    job, ups, sets = _setup(monkeypatch, _Graph(status=404))
    job._mirror_investment_assumptions("postgresql://x")
    assert len(ups) == 1 and ups[0][3] == "fail" and ups[0][:2] == ("investment", "投资假设.md")
    k, v = sets[0]
    d = json.loads(v)
    assert k == "investment_assumptions" and d["source"] == "vault"
    assert d["defaults"] == ia.DEFAULTS and d["note_asof"]

    job, ups, sets = _setup(monkeypatch, _Graph(status=500))
    job._mirror_investment_assumptions("postgresql://x")
    assert sets == [] and ups == []


def test_mirror_existing_note(monkeypatch):
    job, ups, sets = _setup(monkeypatch, _Graph(text="---\nhurdle_rate_pct: 9\n---\n- 山东.asset_life_years: 20\n"))
    job._mirror_investment_assumptions("postgresql://x")
    d = json.loads(sets[0][1])
    assert ups == [] and d["defaults"]["hurdle_rate_pct"] == 9.0
    assert d["overrides"] == {"山东": {"asset_life_years": 20.0}}


def test_mirror_failed_when_write_not_confirmed(monkeypatch):
    job, ups, sets = _setup(monkeypatch, _Graph(text=ia.seed_text()), confirm=False)
    assert job._mirror_investment_assumptions("postgresql://x")["status"] == "failed"


def test_mirror_seed_upload_none_mirrors_default(monkeypatch):
    from services.knowledge_pool import vault_writer
    for err in ("OneDrive not configured", "HTTPError: 409 uploading 投资假设.md"):
        job, ups, sets = _setup(monkeypatch, _Graph(status=404))
        monkeypatch.setattr(vault_writer, "_upload_item", lambda *a, **k: None)
        monkeypatch.setattr(vault_writer, "last_error", err, raising=False)
        out = job._mirror_investment_assumptions("postgresql://x")
        d = json.loads(sets[0][1])
        assert d["source"] == "default" and d["note_asof"] is None
        assert out["status"] == "failed" and err in out["reason"]


def test_parse_range_validation():
    text = ("---\nasset_life_years: 0\ncapex_yuan_kwh_bess: -1\nhurdle_rate_pct: -5\n"
            "opex_pct_of_capex: -1\n---\n- 山东.asset_life_years: 0\n- 山东.capex_yuan_kw_wind: -1\n"
            "- 山东.hurdle_rate_pct: -5\n- 山东.opex_pct_of_capex: 0\n")
    out = ia.parse_note(text)
    assert out["defaults"] == ia.DEFAULTS
    assert out["overrides"] == {"山东": {"opex_pct_of_capex": 0.0}}


def test_bom_note_parses_frontmatter(monkeypatch):
    """Final review T1: a UTF-8 BOM (Windows editors) must not hide the frontmatter."""
    text = "---\nhurdle_rate_pct: 9\n---\n- 山东.asset_life_years: 20\n"
    assert ia.parse_note("﻿" + text)["defaults"]["hurdle_rate_pct"] == 9.0

    class _BomGraph(_Graph):
        def read_file_by_path(self, path):
            return b"\xef\xbb\xbf" + text.encode("utf-8")
    job, ups, sets = _setup(monkeypatch, _BomGraph())
    job._mirror_investment_assumptions("postgresql://x")
    d = json.loads(sets[0][1])
    assert d["defaults"]["hurdle_rate_pct"] == 9.0
    assert d["overrides"] == {"山东": {"asset_life_years": 20.0}}
