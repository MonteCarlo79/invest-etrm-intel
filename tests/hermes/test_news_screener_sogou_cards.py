"""Sogou's WeChat search moved to <article class="result-card"> (www.sogou.com/iweixin); the old
ul.news-list parser found nothing, so the daily screener discovered 0 articles from 2026-06-28."""
from bs4 import BeautifulSoup

from services.hermes.news_screener import _parse_sogou_result_cards


def _card(title, biz, account, date):
    href = f"http://mp.weixin.qq.com/s?__biz={biz}&amp;mid=1&amp;idx=1&amp;sn=abc"
    return (f'<article class="result-card"><a href="{href}" data-log="{{&quot;linkid&quot;:&quot;title&quot;}}">{title}</a>'
            f'<a href="{href}" data-log="{{&quot;linkid&quot;:&quot;metainfo&quot;}}"><span>{account}</span><span>{date}</span></a></article>')


HTML = "<div>" + "".join([
    _card("92.4GWh!10月储能电站备案项目1003个", "MzA3MjA3MzgwNw==", "储能网", "2026-11-24"),
    _card("中电联发布 | 2026年10月全国电力供应系列指数", "MzIyNDQyNDU0MA==", "中国电力企业联合会", "2026-11-26"),
    _card("资讯分享 | 中电联首次发布《评价报告》", "MzAwNDUxNzI3Ng==", "华越会展", "2026-11-30"),
]) + "</div>"


def test_biz_id_match_keeps_only_the_sources_own_account():
    out = _parse_sogou_result_cards(BeautifulSoup(HTML, "html.parser"), "中电联", "MzIyNDQyNDU0MA==")
    assert [a["title"][:5] for a in out] == ["中电联发布"]
    assert out[0]["url"].startswith("https://mp.weixin.qq.com/s?__biz=MzIyNDQyNDU0MA")
    assert out[0]["published_at"].strftime("%Y-%m-%d") == "2026-11-26"


def test_name_match_when_no_biz_id():
    out = _parse_sogou_result_cards(BeautifulSoup(HTML, "html.parser"), "中国储能网", None)
    assert len(out) == 1 and out[0]["title"].startswith("92.4GWh")


def test_reposts_by_other_accounts_are_dropped():
    out = _parse_sogou_result_cards(BeautifulSoup(HTML, "html.parser"), "华北电力交易中心", None)
    assert out == []


def test_date_from_news_urls():
    from services.hermes.news_screener import _date_from_url
    assert _date_from_url("https://news.bjx.com.cn/html/20261202/1522468.shtml").strftime("%Y-%m-%d") == "2026-12-02"
    assert _date_from_url("https://www.ndrc.gov.cn/xxgk/zcfb/tz/202612/t20261201_1409184.html").strftime("%Y-%m-%d") == "2026-12-01"
    assert _date_from_url("http://www.nea.gov.cn/2017-08/10/c_136515426.htm").strftime("%Y-%m-%d") == "2017-08-10"
    assert _date_from_url("https://www.escn.com.cn/news/show-123.html") is None
