"""thermal_agency.curve: the incremental bid price between two 出力点 is the straight line joining them
(山东电力市场规则 8.3.5); no value below the first point or above the last. Synthetic curve except the
acceptance case Codex gave (198 MW → 780, 222 MW → 790)."""
from services.thermal_agency.curve import bid_price_at

POINTS = [(198.0, 780.0), (222.0, 790.0), (290.0, 800.0), (660.0, 1200.0)]


def test_bid_price_at_interpolates_linearly_between_points():
    assert bid_price_at(POINTS, 210.0) == 785.0  # acceptance case
    assert bid_price_at(POINTS, 198.0) == 780.0 and bid_price_at(POINTS, 660.0) == 1200.0
    assert bid_price_at(list(reversed(POINTS)), 256.0) == 795.0  # order of the input does not matter


def test_bid_price_at_does_not_extrapolate():
    assert bid_price_at(POINTS, 197.9) is None and bid_price_at(POINTS, 660.1) is None
