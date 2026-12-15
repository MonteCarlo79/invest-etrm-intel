"""给 agent harvest: lanes take turns, corrections first, scan items last, 待核 / near-duplicates / old notes
skipped; catch-up drafts get their own id stem and still parse after ticking."""
from datetime import datetime, timezone

import pytest

from services.knowledge_pool import beliefs
from services.knowledge_pool import give_agent as ga

NOW = datetime(2026, 12, 15, tzinfo=timezone.utc)


class Missing(Exception):
    class response:  # noqa: N801 - mimics requests' HTTPError.response
        status_code = 404


class FakeVault:
    """Notes keyed by lane-relative path; a path containing "old" was last modified on 2026-01-01."""

    def __init__(self, notes):
        self.notes = notes

    def list_items(self, path):
        folder = path.split("work/", 1)[1]
        out = [{"name": rel.rsplit("/", 1)[1],
                "lastModifiedDateTime": "2026-01-01T00:00:00Z" if "old" in rel else "2026-12-14T00:00:00Z"}
               for rel in self.notes if rel.rsplit("/", 1)[0] == folder]
        if not out:
            raise Missing()
        return out

    def read_file_by_path(self, path):
        if path.endswith(ga.STATE_FILE):
            raise Missing()
        return self.notes[path.split("work/", 1)[1]].encode()


def note(*lines):
    return "# note\n\n## 给 agent\n" + "\n".join(lines) + "\n"


@pytest.fixture(autouse=True)
def no_dossier_lookup(monkeypatch):
    monkeypatch.setattr(ga, "route", lambda it, provinces: ga.PAGE[it["agent"]])


def harvest(notes, **kw):
    return ga.harvest(FakeVault(notes), "vault", NOW, **kw)[0]


def test_a_busy_lane_cannot_crowd_out_the_others():
    busy = note(*[f"- [rule] trading 01 规则 {i}" for i in range(40)])
    items = harvest({"01_trading/a.md": busy,
                     "04_investment_policy/b.md": note("- [rule] investment 04 规则 甲", "- [rule] investment 04 规则 乙")},
                    max_items=6)
    assert len(items) == 6
    assert [i["lane"] for i in items].count("04_investment_policy") == 2


def test_corrections_first_and_scan_items_last():
    items = harvest({
        "01_trading/a.md": note("- [belief] trading 看法 一", "- [correction] trading 纠错 二"),
        "01_trading/资管群_feed/交易事项_20261214.md": note("- [correction] trading 自动 三"),
    })
    assert [i["statement"] for i in items] == ["纠错 二", "看法 一", "自动 三"]
    assert [i["auto"] for i in items] == [False, False, True]


def test_unverified_duplicate_old_and_agents_md_items_are_skipped():
    items = harvest({
        "04_investment_policy/a.md": note("- [outcome] investment 收益 100 万（OCR待核）", "- [rule] investment 规则 A（来源 1）"),
        "04_investment_policy/b.md": note("- [rule] investment 规则 A（来源 2）"),
        "04_investment_policy/old_note.md": note("- [rule] investment 很旧的规则"),
        "04_investment_policy/AGENTS.md": note("- [rule] investment 不该收"),
    })
    assert [i["statement"] for i in items] == ["规则 A（来源 1）"]


def test_catchup_drafts_have_own_ids_and_parse_after_ticking(monkeypatch):
    work = [dict(kind="rule", agent="investment", statement=f"04 规则 {i}", hash=f"a{i}", source="work/04/x.md",
                 lane="04_investment_policy", auto=False, page="工作反馈-投资", confidence="高") for i in range(120)]
    work.append(dict(kind="correction", agent="trading", statement="01 纠错", hash="b1", source="work/01/y.md",
                     lane="01_trading", auto=True, page="工作反馈-交易", confidence="高"))
    uploads, saved = {}, set()

    def upload(area, name, text):
        uploads[name] = text
        return {"path": f"{area}/{name}"}

    monkeypatch.setattr(beliefs.vw, "_client", lambda: object())
    monkeypatch.setattr(beliefs.vw, "_upload_item", upload)
    monkeypatch.setattr(ga, "harvest", lambda client, root, now, max_items: (work, []))
    monkeypatch.setattr(ga, "load_seen", lambda client, root: set())
    monkeypatch.setattr(ga, "save_seen", lambda seen: saved.update(seen) or True)

    res = beliefs.build_catchup_drafts(NOW)
    assert res["error"] is None and res["items"] == 121
    assert list(uploads) == ["2026-W51-补课-04投资政策.md", "2026-W51-补课-01交易.md"]
    assert saved == {w["hash"] for w in work}
    items, rejected = beliefs.parse_ticked_items(uploads["2026-W51-补课-04投资政策.md"].replace("- [ ]", "- [x]"))
    assert rejected == [] and len(items) == 120
    assert (items[0]["id"], items[-1]["id"]) == ("B-2026W51A-01", "B-2026W51A-120")
    assert "（纠错，自动）01 纠错" in uploads["2026-W51-补课-01交易.md"]
