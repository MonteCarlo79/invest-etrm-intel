"""region_province tagging rules in the news-scoring prompts (2026-12-12).

Regression: 「金上—湖北特高压累计输送电量超百亿千瓦时」 (doc 11914) was tagged 新疆. The line runs 西藏/四川 → 湖北,
so the province must be null (ambiguous pair) or 湖北 — never 新疆.
"""
import os

import pytest

from services.hermes import news_screener as ns

REGRESSION_TITLE = "金上—湖北特高压累计输送电量超百亿千瓦时"


@pytest.mark.parametrize("prompt", [ns._AI_PROMPT, ns._BATCH_AI_PROMPT])
def test_prompts_carry_the_region_rules(prompt):
    assert "ABOUT" in prompt and "mentioned in passing" in prompt
    assert "inter-provincial" in prompt.lower() and "null" in prompt
    assert REGRESSION_TITLE in prompt                       # worked example from the regression case
    assert "simplified" in prompt.lower()                   # 江蘇/貴州 spelling drift
    assert "蒙西" in prompt and "蒙东" in prompt              # 内蒙古 must resolve to one of the two markets


def test_prompts_still_format():
    single = ns._AI_PROMPT.format(title="t", excerpt="e")
    batch = ns._BATCH_AI_PROMPT.format(n=2, blocks="B")
    assert '"region_province"' in single and '"region_province"' in batch
    assert REGRESSION_TITLE in single and REGRESSION_TITLE in batch


@pytest.mark.skipif(not (os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("BEDROCK_REGION")),
                    reason="live scoring needs an LLM (runs on ECS, not on the Mac)")
def test_live_regression_not_tagged_xinjiang():
    body = ("截至12月7日，±800千伏金上—湖北特高压直流输电工程已累计输送电量101.68亿千瓦时。该工程线路途经西藏、四川、重庆、湖北，"
            "送端在西藏昌都和四川甘孜分设两座换流站，受端落在湖北黄石永兴换流站。")
    out = ns._score_article(REGRESSION_TITLE, body, os.environ.get("ANTHROPIC_API_KEY", ""))
    assert out["region_province"] in (None, "null", "湖北"), out
