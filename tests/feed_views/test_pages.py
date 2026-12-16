"""feed_views pages: the 魏桥 bid curve reads 出力MW as each segment's end point, so price k covers
(MW k-1, MW k] and the last band up to the rating is drawn at its own price."""
import pandas as pd

from libs.feed_views.pages import bid_curve_chart


def test_bid_curve_steps_up_to_each_segment_end():
    b = pd.DataFrame({"mw": [198.0, 240.0, 660.0], "price": [-80.0, 700.0, 1200.0]})
    assert bid_curve_chart(b).to_dict()["mark"]["interpolate"] == "step-before"
