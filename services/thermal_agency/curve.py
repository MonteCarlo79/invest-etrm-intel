"""魏桥 thermal bid curves: up to 10 出力点 (MW) with the incremental energy price at each point (元/MWh).

山东电力市场规则（试行）第 8.3.4、8.3.5 条: the price between two points is set by the straight line joining
them; the first point is the unit's minimum technical output and the last its rated capacity. So a bid curve
is piecewise linear inside [first, last] and undefined outside it. Start-up costs are separate and never part
of the curve. This is the one implementation for any downstream calculation (marginal bid price, clearing
deviation, backtests)."""
from __future__ import annotations


def bid_price_at(points: list[tuple[float, float]], mw: float) -> float | None:
    """Incremental bid price at `mw` by linear interpolation between adjacent (MW, price) points;
    None below the first point or above the last (no extrapolation)."""
    pts = sorted(points)
    if not pts or mw < pts[0][0] or mw > pts[-1][0]:
        return None
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x0 <= mw <= x1:
            return y0 if x1 == x0 else y0 + (y1 - y0) * (mw - x0) / (x1 - x0)
    return pts[-1][1]  # a single point equal to mw
