"""守则 note: seeding, frontmatter parsing, proposed-rule append with If-Match."""
import pytest

from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_writer as vw


class _Err(Exception):
    def __init__(self, status):
        super().__init__(f"{status}")
        self.response = type("R", (), {"status_code": status})()


class FakeGraph:
    def __init__(self, text=None, etag="E1"):
        self.text, self.etag = text, etag

    def _get(self, url, params=None):
        if self.text is None:
            raise _Err(404)
        return {"eTag": self.etag}

    def read_file_by_path(self, path):
        assert path.endswith("librarian/守则.md")
        return self.text.encode("utf-8")


@pytest.fixture
def graph(monkeypatch):
    g = FakeGraph()
    ups = []

    def up(area, filename, text, if_match=None, conflict_behavior="replace"):
        ups.append(dict(path=f"{area}/{filename}", text=text, if_match=if_match,
                        conflict_behavior=conflict_behavior))
        if g.conflict:
            vw.last_error = "HTTPError: 412"
            return None
        if g.seed_conflict and conflict_behavior == "fail":
            vw.last_error = "HTTPError: 409 uploading 守则.md"
            return None
        return {"path": f"{area}/{filename}", "etag": "NEW"}
    g.conflict = False
    g.seed_conflict = False
    g.ups = ups
    monkeypatch.setattr(vw, "_client", lambda: g)
    monkeypatch.setattr(vw, "_upload_item", up)
    return g


def test_rules_defaults_when_absent_seeds_note(graph):
    rules = lr.load_rules()
    assert rules.params == lr.DEFAULTS
    (u,) = graph.ups
    assert u["path"] == lr.RULES_PATH and u["conflict_behavior"] == "fail"
    for k in lr.DEFAULTS:
        assert f"{k}:" in u["text"]
    for h in ("## 关注重点", "## 归档规则", "## 可信来源", "## 不可信来源", "## 摘要风格", "## 待确认规则"):
        assert h in u["text"]


def test_rules_frontmatter_overrides(graph):
    graph.text = "---\nmax_notes: 50\n---\n\n## 关注重点\n- x\n"
    rules = lr.load_rules()
    assert rules.params["max_notes"] == 50 and rules.params["max_own_summaries"] == 60
    assert rules.etag == "E1" and "关注重点" in rules.body and graph.ups == []


@pytest.mark.parametrize("text", ["---\nmax_notes: abc\n---\nbody", "---\n: : :\nmax_notes\n",
                                  "---\nbelief_min_confidence: bogus\n---\n"])
def test_rules_bad_frontmatter_falls_back(graph, text):
    graph.text = text
    assert lr.load_rules().params == lr.DEFAULTS


def test_rules_seed_409_returns_defaults(graph):
    graph.seed_conflict = True
    rules = lr.load_rules()
    assert rules.params == lr.DEFAULTS and rules.etag is None
    assert [u["conflict_behavior"] for u in graph.ups] == ["fail"]


@pytest.mark.parametrize("raw,want", [("1", 1), ("99", 99), ("40", 40), ("0", 25), ("100", 25),
                                      ("150", 25), ("-3", 25)])
def test_belief_max_items_clamped(raw, want):
    params, _ = lr.parse_rules(f"---\nbelief_max_items: {raw}\n---\n")
    assert params["belief_max_items"] == want


def test_rules_read_error_returns_defaults(monkeypatch):
    monkeypatch.setattr(vw, "_client", lambda: None)
    assert lr.load_rules() == lr.Rules(lr.DEFAULTS, "", None)


def test_append_proposed_rule_uses_if_match(graph):
    graph.text = "---\nmax_notes: 5\n---\n\n## 摘要风格\n- a\n\n## 待确认规则\n- [待确认 2026-12-01] old\n\n## 尾部\nz\n"
    rule = "配储政策归到专题-Q7 储能价差与调频收益"
    assert lr.append_proposed_rule(rule, "2026-12-05") == lr.RULES_PATH
    (u,) = graph.ups
    assert u["if_match"] == "E1"
    lines = u["text"].split("\n")
    i = lines.index(f"- [待确认 2026-12-05] {rule}")
    assert lines.index("## 待确认规则") < i < lines.index("## 尾部")
    assert lines[i - 1].startswith("- [待确认 2026-12-01]")


def test_append_proposed_rule_conflict_returns_none(graph):
    graph.text = "## 待确认规则\n"
    graph.conflict = True
    assert lr.append_proposed_rule("r", "2026-12-05") is None
    assert len(graph.ups) == 1


def test_prompt_block():
    assert lr.prompt_block(lr.Rules(dict(lr.DEFAULTS), "", None)) == ""
    b = lr.prompt_block(lr.Rules(dict(lr.DEFAULTS), "x" * 5000, None), max_chars=100)
    assert b.startswith("## 主人的整理守则\n") and "待确认" in b and len(b) == 100
