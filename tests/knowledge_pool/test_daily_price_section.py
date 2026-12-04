from services.knowledge_pool import markdown_notes as mn

NOTE = "# Spot Market Daily Report — 2026-11-20\n\n## Source-backed Summary\n\n### DA / RT Prices\n\n_x_\n"


def test_render_price_section_sorted_by_spread():
    rows = [("甘肃", 200.0, 210.0, 300.0, 24), ("山东", 290.0, None, 500.0, 24), ("福建", None, None, None, 0)]
    lines = mn.render_price_section(rows)
    text = "\n".join(lines)
    assert lines[0] == mn.PRICE_START and lines[-1] == mn.PRICE_END
    assert text.index("山东") < text.index("甘肃")          # larger spread first
    assert "| 山东 | 290 | — | 500 | 24 |" in text
    assert "福建" not in text                                # no real prices → omitted


def test_insert_is_idempotent_and_after_summary_header():
    sec = mn.render_price_section([("甘肃", 200.0, 210.0, 300.0, 24)])
    once = mn.insert_price_section(NOTE, sec)
    assert once.index(mn.PRICE_START) > once.index("## Source-backed Summary")
    assert once.index(mn.PRICE_START) < once.index("### DA / RT Prices")
    assert mn.insert_price_section(once, sec) == once
    newer = mn.render_price_section([("甘肃", 250.0, 210.0, 300.0, 24)])
    assert "| 甘肃 | 250 |" in mn.insert_price_section(once, newer)
