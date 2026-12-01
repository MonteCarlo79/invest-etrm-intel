from services.interconnector.connectivity import (IM_PROV, channel_partners, connected_pairs,
                                                  province_channels)
from services.interconnector.monthly import matrix_cells
from services.interconnector.registry import get_channels


def _t(send, recv, ch1, ch2=None, vol=1000.0):
    return dict(send_anchor=send, recv_province=recv, send_raw=send, channel_1=ch1, channel_2=ch2,
                channel_3=None, vol_post_mwh=vol, land_price=400.0, send_price=300.0,
                channel_fee=50.0, month_start=__import__("datetime").date(2026, 1, 1), month_end=None)


TRADES = [_t("锡盟", "江苏", "锡泰直流"), _t("甘肃", "上海", "祁韶直流")]
CELLS = matrix_cells(TRADES)
REG = get_channels()


def test_im_pair_attributed_to_trading_anchor_and_dropped():
    pairs = connected_pairs(REG, [], CELLS)
    assert (IM_PROV, "江苏") not in pairs          # 锡泰 attributed to 锡盟 (traded → not grey)
    assert ("锡盟", "江苏") in pairs


def test_unrelated_im_pairs_stay_as_neimenggu():
    pairs = connected_pairs(REG, [], CELLS)
    assert (IM_PROV, "山东") in pairs              # 鲁固/昭沂: no IM anchor trades over them
    assert not any(p[0] in {"蒙西", "蒙东"} for p in pairs)


def test_channel_name_attribution_to_other_counterpart():
    cells = matrix_cells(TRADES + [_t("蒙东", "江苏", "鲁固直流", "锡泰直流")])
    pairs = connected_pairs(REG, [], cells)
    assert ("蒙东", "山东") in pairs               # 鲁固 traded by 蒙东 → 蒙东–山东 connected
    assert (IM_PROV, "山东") in pairs              # 昭沂 still unrelated


def test_grid_im_pair_dropped_when_anchor_trades_counterpart():
    grid = [{"name": "锡盟—泰州特高压直流工程", "start_prov": IM_PROV, "end_prov": "江苏"},
            {"name": "伊敏—穆家直流工程", "start_prov": IM_PROV, "end_prov": "辽宁"},
            {"name": "锡盟—胜利特高压交流工程", "start_prov": IM_PROV, "end_prov": IM_PROV}]
    pairs = connected_pairs([], grid, CELLS)
    assert pairs == {("锡盟", "江苏"), (IM_PROV, "辽宁")}


def test_province_channels_for_anchor_uses_traded_channel_names():
    names = {c["name"] for c in province_channels("锡盟", REG, CELLS)}
    assert names == {"锡泰直流"}
    assert channel_partners("锡盟", province_channels("锡盟", REG, CELLS)) == {"江苏"}


def test_province_channels_registry_province_unchanged():
    gansu = {c["name"] for c in province_channels("甘肃", REG, CELLS)}
    assert {c["name"] for c in REG if "甘肃" in (c["send_prov"], c["recv_prov"])} <= gansu
    assert "祁韶直流" in gansu


# ---- final fix wave: 剩余能力 KPI sums only own (始发/落地) channels ----
from services.interconnector.connectivity import is_own_channel, own_remaining_gwh

XT = dict(name="锡泰直流", send_prov="内蒙古", recv_prov="江苏")
QS = dict(name="祁韶直流", send_prov="甘肃", recv_prov="湖南")
YH = dict(name="雁淮直流", send_prov="山西", recv_prov="江苏")


def test_is_own_channel_send_recv_and_im_anchor():
    assert is_own_channel("甘肃", True, QS) and not is_own_channel("甘肃", True, XT)
    assert is_own_channel("锡盟", True, XT) and is_own_channel("蒙西", True, XT)
    assert is_own_channel("江苏", False, XT) and not is_own_channel("江苏", True, XT)
    assert not is_own_channel("甘肃", False, QS)


def test_own_remaining_excludes_relay_channels():
    chans = [QS, XT, YH]
    rows = [dict(remaining_gwh=100.0), dict(remaining_gwh=500.0), dict(remaining_gwh=None)]
    assert own_remaining_gwh("甘肃", True, chans, rows) == (100.0, 1, 1)
    assert own_remaining_gwh("江苏", False, chans, rows) == (500.0, 2, 1)
    assert own_remaining_gwh("上海", False, chans, rows) == (None, 0, 0)
