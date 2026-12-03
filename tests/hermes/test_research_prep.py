from services.hermes.agent import HermesAgent
from services.hermes.research_prep import TOPICS, find_province


def test_province_detection_prefers_specific_names():
    assert find_province("帮我准备一份甘肃储能市场调研的问题清单") == "甘肃"
    assert find_province("下周去蒙西调研") == "蒙西"
    assert find_province("准备一份调研问题清单") is None


def test_framework_has_16_topics():
    assert [t[0] for t in TOPICS] == [f"Q{i}" for i in range(1, 17)]


def test_kb_query_strips_conversational_filler():
    assert HermesAgent._kb_query("帮我准备一份甘肃储能市场调研的问题清单") == "甘肃储能市场调研"
    assert HermesAgent._kb_query("给我看看蒙西的容量补偿政策") == "蒙西 容量补偿政策"
    assert HermesAgent._kb_query("吗") == "吗"  # nothing left → original
