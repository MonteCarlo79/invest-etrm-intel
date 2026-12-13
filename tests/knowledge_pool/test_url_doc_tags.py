"""Province + summary tags for KB docs ingested from a link (register_url), 2026-12-13.

Root cause: register_url inserted file_name/title/category only — province, region_province and ai_summary
stayed NULL on every link doc (451 of them, 2026-06 → 12). url_doc_tags fills them: province from the title
(exactly one province named), several provinces → NULL (multi-province convention), none → the body via the
news-screener's existing Haiku scoring (region_province + summary); ai_summary from the same call.
"""
from unittest.mock import MagicMock, patch

from services.knowledge_pool import knowledge_docs as kd

BODY_7699 = ("陕西省发展和改革委员会正式发布关于电网侧独立新型储能容量电价有关事项的通知，容量电价按每年每千瓦165元（含税）执行，"
             "净负荷高峰持续时长暂定为6小时。容量电价标准执行期限暂定3年。")


def _haiku(region=None, summary="摘要", relevance=8):
    return lambda title, body, key: {"relevance": relevance, "region_province": region, "summary": summary,
                                     "region_bucket": None, "category": "policy"}


def test_title_province_wins_and_summary_from_haiku():
    with patch("services.hermes.news_screener._score_article", _haiku(region="新疆", summary="陕西储能容量电价165元")):
        t = kd.url_doc_tags("陕西容量电价确定为165元/kW，6h净负荷高峰持续时长", BODY_7699, "k")
    assert t == {"province": "陕西", "ai_summary": "陕西储能容量电价165元"}


def test_several_provinces_in_title_is_null_and_body_not_used():
    with patch("services.hermes.news_screener._score_article", _haiku(region="海南")):
        t = kd.url_doc_tags("独立储能政策及典型区域分析 海南 陕西 吉林", "正文", "k")
    assert t["province"] is None and t["ai_summary"] == "摘要"


def test_nested_names_count_once():
    with patch("services.hermes.news_screener._score_article", _haiku()):
        assert kd.url_doc_tags("河北南网2026年储能容量补偿", "x", "k")["province"] == "河北南网"
        assert kd.url_doc_tags("内蒙古（蒙西）现货结算", "x", "k")["province"] == "蒙西"


def test_no_province_in_title_falls_back_to_body_tag():
    with patch("services.hermes.news_screener._score_article", _haiku(region="陕西省")):
        assert kd.url_doc_tags("容量电价165元/kW，6h净负荷高峰持续时长", BODY_7699, "k")["province"] == "陕西"
    with patch("services.hermes.news_screener._score_article", _haiku(region=None)):
        assert kd.url_doc_tags("国家发改委关于完善发电侧容量电价机制的通知", "全国", "k")["province"] is None
    with patch("services.hermes.news_screener._score_article", _haiku(region="Unknown")):
        assert kd.url_doc_tags("某储能新闻", "x", "k")["province"] is None


def test_no_api_key_still_tags_province_from_title():
    with patch("services.hermes.news_screener._score_article", side_effect=AssertionError("no LLM without key")):
        assert kd.url_doc_tags("陕西容量电价确定为165元/kW", BODY_7699, None) == {"province": "陕西", "ai_summary": None}


def test_haiku_failure_is_tolerated():
    def boom(*a):
        raise RuntimeError("bedrock")
    with patch("services.hermes.news_screener._score_article", boom):
        assert kd.url_doc_tags("陕西容量电价", BODY_7699, "k") == {"province": "陕西", "ai_summary": None}


# ── register_url writes the tags on a NEW link ──────────────────────────────────

_HTML = ("<html><body><h1 id='activity-name'>陕西容量电价确定为165元/kW，6h净负荷高峰持续时长</h1>"
         f"<div id='js_content'><p>{BODY_7699}</p></div></body></html>")


def _resp():
    r = MagicMock(); r.status_code = 200; r.text = _HTML; r.content = _HTML.encode(); r.raise_for_status = MagicMock()
    return r


def _db(fetchone):
    cur = MagicMock(); cur.fetchone.side_effect = fetchone
    conn = MagicMock(); conn.cursor.return_value.__enter__.return_value = cur
    cm = MagicMock(); cm.__enter__.return_value = conn
    return cm, cur


def test_register_url_writes_province_region_and_summary():
    cm, cur = _db([None, (7699,)])           # not seen before → INSERT RETURNING id
    with patch("requests.get", return_value=_resp()), \
         patch.object(kd, "init_knowledge_tables"), patch.object(kd, "get_conn", return_value=cm), \
         patch.object(kd, "auto_categorize", return_value="policy_doc"), \
         patch("services.hermes.news_screener._score_article", _haiku(summary="陕西储能容量电价")):
        doc_id, is_new, cat = kd.register_url("https://mp.weixin.qq.com/s/x", api_key="k")
    assert (doc_id, is_new) == (7699, True)
    upd = [c for c in cur.execute.call_args_list if "SET province" in c.args[0]]
    assert len(upd) == 1 and upd[0].args[1] == ("陕西", "陕西", "陕西储能容量电价", 7699)


def test_register_url_existing_link_is_not_retagged():
    cm, cur = _db([(7699, "policy_doc")])
    with patch("requests.get", return_value=_resp()), \
         patch.object(kd, "init_knowledge_tables"), patch.object(kd, "get_conn", return_value=cm), \
         patch("services.hermes.news_screener._score_article", side_effect=AssertionError("no LLM for dup")):
        assert kd.register_url("https://mp.weixin.qq.com/s/x", api_key="k")[1] is False
