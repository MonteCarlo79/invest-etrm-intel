from services.hermes import province_dossier as pd


def test_adopt_ignores_other_text():
    assert pd.adopt("采纳这个建议吧，顺便看看蒙西") is None
    assert pd.adopt("hello") is None


def test_adopt_picks_newest_draft(monkeypatch):
    written = {}

    class C:
        def list_items(self, path):
            return [{"name": "蒙西-2026-12-06.md", "file": {}}, {"name": "蒙西-2026-12-13.md", "file": {}},
                    {"name": "山东-2026-12-13.md", "file": {}}]

    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": f"doc:{path or 'live'}")
    monkeypatch.setattr(pd, "write_note", lambda path, text: written.setdefault(path, text) or True)
    reply = pd.adopt("采纳 蒙西")
    assert "蒙西-2026-12-13.md" in reply
    assert written["provinces/蒙西.md"] == "doc:provinces/_drafts/蒙西-2026-12-13.md"
    assert any(k.startswith("provinces/_archive/蒙西-") for k in written)


def test_adopt_without_draft(monkeypatch):
    class C:
        def list_items(self, path):
            return []
    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    assert "没有找到" in pd.adopt("采纳 甘肃")


def test_dossier_context(monkeypatch):
    pd._CACHE.clear()
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "# 山东档案" if p == "山东" else "")
    assert "山东档案" in pd.dossier_context("山东明年签约策略怎么看")
    assert pd.dossier_context("甘肃调频") == ""
    assert pd.dossier_context("今天天气") == ""


def test_num_handles_nan():
    assert pd._num(float("nan")) == "—"
    assert pd._num(None) == "—"
    assert pd._num(1234.56) == "1,234.6"


def test_dossier_updated_parses_frontmatter():
    assert pd._dossier_updated("---\nnote_type: province_dossier\nupdated: 2026-12-03\n---\n# x") == "2026-12-03"
    assert pd._dossier_updated("# no frontmatter") is None


def test_refresh_skips_when_no_new_kb_docs(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "---\nupdated: 2026-12-03\n---\n")
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, d, u: [])
    monkeypatch.setattr(pd, "build_dossier", lambda *a: (_ for _ in ()).throw(AssertionError("must not build")))
    assert "跳过" in pd.refresh("甘肃", "pg", "k", only_if_new=True)


def test_covered_provinces():
    assert len(pd.DOSSIER_PROVINCES) == 27 and {"蒙西", "蒙东", "河北南网"} <= set(pd.DOSSIER_PROVINCES)


BASE = "---\nupdated: 2026-12-03\n---\n# 甘肃\n\n## Q16 x\n- a\n\n## 开放问题\n1. q\n"


def test_add_field_intel_creates_section_before_open_questions():
    out = pd.add_field_intel(BASE, "2026-12-04", "fr_pool", "记一下：甘肃调频池 2 亿")
    assert out.index(pd.FIELD_INTEL_HEAD) < out.index("## 开放问题")
    assert "- 2026-12-04 [fr_pool] 记一下：甘肃调频池 2 亿 ⚠️未核实" in out


def test_add_field_intel_appends_and_dedupes():
    once = pd.add_field_intel(BASE, "2026-12-04", "fr_pool", "A")
    twice = pd.add_field_intel(once, "2026-12-05", "other", "B")
    assert twice.count(pd.FIELD_INTEL_HEAD) == 1 and twice.index("A") < twice.index("B")
    assert pd.add_field_intel(twice, "2026-12-06", "other", "B") == twice


def test_carry_field_intel_into_rebuilt_dossier():
    old = pd.add_field_intel(BASE, "2026-12-04", "fr_pool", "A")
    new = "---\nupdated: 2026-12-10\n---\n# 甘肃\n\n## Q16 y\n- b\n\n## 开放问题\n1. z\n"
    merged = pd.carry_field_intel(old, new)
    assert "- 2026-12-04 [fr_pool] A ⚠️未核实" in merged and merged.index(pd.FIELD_INTEL_HEAD) < merged.index("## 开放问题")
    assert pd.carry_field_intel(BASE, new) == new


def test_dossier_name_aliases():
    assert pd.dossier_name("河北") == "河北南网" and pd.dossier_name("内蒙古（蒙西）") == "蒙西"
    assert pd.dossier_name("甘肃") == "甘肃" and pd.dossier_name(None) is None and pd.dossier_name("上海") is None


def test_carry_prefers_live_section_over_draft():
    draft = pd.add_field_intel(BASE, "2026-12-04", "x", "A")
    live = pd.add_field_intel(draft, "2026-12-08", "x", "B")
    merged = pd.carry_field_intel(live, draft)
    assert "] A ⚠️" in merged and "] B ⚠️" in merged and merged.count(pd.FIELD_INTEL_HEAD) == 1


def test_related_footer_idempotent_and_mengxi_extras():
    t = pd.with_related(BASE, "甘肃")
    assert t.rstrip().endswith("[[provinces/_index|省份档案总览]]") and pd.RELATED_HEAD in t
    assert pd.with_related(t, "甘肃") == t
    assert "蒙西资产运营手册" in pd.with_related(BASE, "蒙西") and "蒙西资产运营手册" not in t
    assert "[[topics/Q7 储能价差与调频收益|" in t


def test_capture_text_low_theoretical():
    assert "无实质套利空间" in pd.capture_text(36.0, -0.27, 27) and "-0.27" not in pd.capture_text(36.0, -0.27, 27)
    assert "捕获率 0.83" in pd.capture_text(236.0, 0.83, 28)


def test_cap_comp_text_capacity_price_with_peak_hours_and_draft():
    t = pd.cap_comp_text((330, 6, "2026-01-01", "x"), None)
    assert "330 元/kW·年" in t and "顶峰时长 6h" in t and "4h 折算 220，未含供需系数" in t
    t = pd.cap_comp_text((0.28, None, "2026-01-01", "x"), (165, 4, "2026-12-01", "CNESA"))
    assert "0.28 元/kWh（放电量补偿）" in t and "征求意见：165 元/kW·年，顶峰时长 4h（4h 折算 165，未含供需系数）" in t
    assert pd.cap_comp_text(None, (343, None, "2026-12-01", "CNESA")).startswith("征求意见：343 元/kW·年，顶峰时长未明确")


def test_identical_draft_suppressed():
    assert "征求意见" not in pd.cap_comp_text((165, 6, "2026-01-01", "a"), (165, 6, "2026-12-01", "b"))
