from services.hermes.learning_digest import REVIEW_RE, apply_review


def test_review_command_parsing():
    assert REVIEW_RE.match("记住 12 15").groups() == ("记住", "12 15")
    assert REVIEW_RE.match("忘记13").group(1) == "忘记"
    assert REVIEW_RE.match("记住 12，15、16")
    assert not REVIEW_RE.match("记住这件事")
    assert not REVIEW_RE.match("帮我记住 12")


def test_non_commands_fall_through_without_db():
    assert apply_review("postgresql://unused", "今天山东价差怎么样") is None
