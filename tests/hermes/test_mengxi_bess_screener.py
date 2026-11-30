from services.hermes.mengxi_bess_screener import _infer_mw


def test_infer_mw_takes_the_larger_side():
    assert _infer_mw(349, -500) == 500   # charges harder than it discharges
    assert _infer_mw(400, -380) == 400
    assert _infer_mw(99.6, -12) == 100
