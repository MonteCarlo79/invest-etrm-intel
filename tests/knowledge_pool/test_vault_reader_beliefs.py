from services.knowledge_pool import vault_reader


def _fake_lists(monkeypatch, lists):
    monkeypatch.setattr(vault_reader, "_list_area", lambda area: lists.get(area, []))
    monkeypatch.setattr(vault_reader, "_client", lambda: None)


def test_search_notes_includes_belief_pages(monkeypatch):
    _fake_lists(monkeypatch, {
        "provinces": ["山东.md"],
        "beliefs": ["省份-山东.md", "省份-山西.md", "专题-Q7 储能价差与调频收益.md",
                    "专题-Q10 别的.md", "专题-Q1 首个.md"],
    })
    hits = vault_reader.search_notes(query="山东 储能怎么样", limit=10)
    paths = [h["path"] for h in hits]
    assert "认知/省份-山东.md" in paths
    assert "认知/省份-山西.md" not in paths


def test_search_notes_topic_by_stem_or_label(monkeypatch):
    lists = {"beliefs": ["专题-Q7 储能价差与调频收益.md", "专题-Q10 别的.md", "专题-Q1 首个.md"]}
    _fake_lists(monkeypatch, lists)
    p = lambda q: [h["path"] for h in vault_reader.search_notes(query=q, limit=10)]
    assert "认知/专题-Q7 储能价差与调频收益.md" in p("看看 Q7")
    assert "认知/专题-Q7 储能价差与调频收益.md" in p("Q7 储能价差与调频收益 怎么看")
    r = p("Q1 怎么样")
    assert "认知/专题-Q1 首个.md" in r and "认知/专题-Q10 别的.md" not in r
    assert "认知/专题-Q1 首个.md" not in p("Q10")


def test_reader_refuses_archive_and_drafts():
    assert not vault_reader._agent_readable("认知/_archive/2026-W49.md")
    assert not vault_reader._agent_readable("认知/_drafts/2026-W49.md")
    assert vault_reader._agent_readable("认知/省份-山东.md")
    assert vault_reader.read_note("认知/_archive/x.md") == ""
