from services.hermes.conversation_memory import rank_insights

ROWS = [  # newest first
    {"id": 3, "category": "user_preference", "subject": "回复语言", "content": "用户偏好中文简洁回复"},
    {"id": 2, "category": "market_view", "subject": "山东现货价差", "content": "山东日内价差在午间光伏大发时最大"},
    {"id": 1, "category": "methodology", "subject": "IRR口径", "content": "IRR 用 equity IRR, 不含容量补偿"},
]


def test_recall_by_overlap_not_exact_phrase():
    out = rank_insights("今天山东的价差怎么样？", ROWS)
    assert out[0]["id"] == 2


def test_latin_terms_match():
    assert rank_insights("what equity IRR should we assume", ROWS)[0]["id"] == 1


def test_preferences_fill_when_nothing_matches():
    assert [r["id"] for r in rank_insights("天气", ROWS)] == [3]
