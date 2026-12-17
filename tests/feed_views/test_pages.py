"""feed_views pages: the 魏桥 bid curve is piecewise linear between the 出力点 (山东电力市场规则 8.3.4–8.3.5:
报价点之间的微增电量价格由相邻两点的连线决定), never stepped or smoothed."""
import pandas as pd

from libs.feed_views.pages import bid_curve_chart


def test_bid_curve_is_linear_between_points():
    b = pd.DataFrame({"mw": [198.0, 240.0, 660.0], "price": [-80.0, 700.0, 1200.0]})
    assert bid_curve_chart(b).to_dict()["mark"]["interpolate"] == "linear"
