from services.hermes import mech_auction as ma

ROW_RES = {"province": "湖南", "batch": "2027年", "kind": "结果", "tech": "风电", "price": "0.348",
           "volume": "1189999.999 MWh", "projects": "21", "date": "2026-12-04"}
ROW_NOT = {"province": "河北（冀北电网）", "batch": "2027年", "kind": "通告", "tech": "全部",
           "price_floor": "0.2", "price_cap": "0.36元/千瓦时", "volume": "600亿度", "term_years": "12"}


def test_gate():
    assert ma.GATE.search("湖南2027机制电价：风电0.348元/度")
    assert ma.GATE.search("安徽2027机制竞价：85亿度电量")
    assert not ma.GATE.search("各省电网销售电价(2026年12月)")


def test_merge_rows_dedupes_and_tags_source():
    art = {"title": "湖南2027机制电价", "url": "https://mp.weixin.qq.com/s/x", "date": "2026-12-04"}
    store = {"articles": [], "rows": []}
    added = ma.merge_rows(store, [ROW_RES, dict(ROW_RES)], art)
    assert added == 1 and store["rows"][0]["src_url"] == art["url"]
    assert ma.merge_rows(store, [ROW_RES], art) == 0          # same key again → nothing new
    assert len(store["articles"]) == 1


def test_render_quick_view_prefers_newest_batch_and_aliases():
    store = {"articles": [{"n": 1, "title": "t", "date": "2026-12-04", "url": "u"}],
             "rows": [dict(ROW_RES, src_n=1), dict(ROW_NOT, src_n=1),
                      {"province": "湖南", "batch": "2026年", "kind": "结果", "tech": "风电", "price": "0.33", "src_n": 1}]}
    md = ma.render_note(store, gw=[["湖南", "2026", "集中式陆上风电", 10, 100000.0, 0.33]], dossiers={"湖南"})
    quick = md[md.index("## 跨省速览"):md.index("## 华北") if "## 华北" in md else len(md)]
    assert "| [[provinces/湖南\\|湖南]] | 0.348 |" in quick
    assert "### 冀北" in md and "0.2–0.36" in md                 # alias + notice range
    assert "#1 t（2026-12-04）u" in md


def test_price_and_volume_normalisation():
    assert ma.price("381.6元/兆瓦时") == "0.3816" and ma.price("0.36元/千瓦时") == "0.36"
    assert ma.vol("5501290.790 兆瓦时").startswith("55.01 亿度")
