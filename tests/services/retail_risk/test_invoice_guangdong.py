# tests/services/retail_risk/test_invoice_guangdong.py
from unittest.mock import patch

import pytest

from services.retail_risk.parsers import invoice_guangdong as gd

OLD_MAIN = [   # 2026-01, None cells already dropped
    ["1、省间中长期合约电费", "0", "0", "0", "1=2+3"],
    ["2、省内中长期合约电费", "14661.103", "372.52", "5461615.3", "4=5+6"],
    ["2.1、年度交易", "9598.511", "372", "3570646.09", "5"],
    ["3、现货偏差电费", "1641.56924", "154.62", "253822.07", "11=12+13"],
    ["4、考核类电费", "", "", "1223.29", "14=15+16+19"],
    ["5、分摊电费", "16302.67224", "5.97", "97484.76", "20=21"],
    ["6、平衡类电费", "", "", "120163.81", "27=28+29"],
    ["8、返还电费", "", "", "", "31"],
    ["购电小计", "16302.67224", "364.0084", "5934309.23", "32=1+4"],
    ["零售小计", "16302.67224", "-381.22", "-6214951.4", "33"],
    ["10、往月退补费用", "", "0", "", "34"],
    ["12、批零差价回收费用", "", "", "85010.11", "36"],
    ["13、批零差价分享费用", "", "", "-17002.02", "37"],
    ["当月收益总计（…）", "16302.672", "-13.043", "-212634.09"],
]
GREEN = [
    ["批发购电小计", "3317", "19.42", "64430"],
    ["零售小计", "3316", "-20.11", "-66680"],
    ["收益总合计（零售小计+批发购电小计）", "3317.000", "-0.678", "-2250.00"],
]
NEW_MAIN = [   # 2026-11 summary table
    ["电能量市场结算电量", "17,874.135"],
    ["电能量市场结算电费", "444,260.87"],
    ["其中：1 跨区跨省点对点中长期交易相关电费", "187,322.75"],
    ["2 省内中长期交易相关电费", "6,956,399.49"],
    ["3 现货交易相关电费", "153,964.10"],
    ["4 市场考核类电费", "3,258.55"],
    ["5 其他分摊（分享）及返还电费", "35,555.96"],
    ["6 电能量峰谷平衡电费", "158,718.62"],
    ["7 电能量零售合同收入", "-7,050,958.60"],
    ["8 批零差价回收与分享费用", "0.00"],
    ["9 退补类电费", "0.00"],
]


def _hdr(doc, side):
    return sum(i["amount_cny"] for i in doc.items if i["side"] == side and len(i["notes"]) == 2)


def _parse(tmp_path, main_rows, green_rows, ym, main_name, green_name):
    main = tmp_path / main_name
    main.write_bytes(b"%PDF")
    (tmp_path / green_name).write_bytes(b"%PDF")
    rows = {main_name: main_rows, green_name: green_rows}
    with patch.object(gd, "_rows", side_effect=lambda p: rows[p.name]), \
         patch.object(gd, "_month", return_value=ym):
        return gd.parse_guangdong_invoice(main)


def test_old_layout_merges_green_bill(tmp_path):
    doc = _parse(tmp_path, OLD_MAIN, GREEN, ("2026", "01"),
                 "202601售电公司结算单.pdf", "202601售电公司结算单_环境权益.pdf")
    assert doc.settlement_month.isoformat() == "2026-01-01"
    assert doc.settled_volume_mwh == 16302.67224
    assert doc.total_amount_cny == pytest.approx(214884.09)          # −(−212634.09 − 2250)
    assert _hdr(doc, "sell") - _hdr(doc, "buy") == pytest.approx(214884.09, abs=0.02)
    a = {(i["side"], i["notes"]): i for i in doc.items}
    assert a[("buy", "01")]["amount_cny"] + a[("buy", "02")]["amount_cny"] \
        - a[("buy", "0201")]["amount_cny"] == pytest.approx(5934309.23)   # = 购电小计
    assert a[("sell", "0101")]["category"] == "retail_revenue"
    assert a[("buy", "0201")]["category"] == "green_premium"


def test_new_layout(tmp_path):
    green = [["批发小计", "4313", "17.542", "75660"], ["零售小计", "4313", "-20.118", "-86770"],
             ["收益总合计（零售小计+批发购电小计）", "4313.000", "-2.576", "-11110.00"]]
    doc = _parse(tmp_path, NEW_MAIN, green, ("2026", "11"),
                 "2026-11_景融绿色能源科技有限公司_售电公司月结算单.pdf",
                 "2026-11_景融绿色能源科技有限公司_绿电售电公司月结算单.pdf")
    assert doc.settled_volume_mwh == 17874.135
    assert doc.total_amount_cny == pytest.approx(-433150.87)
    assert _hdr(doc, "sell") - _hdr(doc, "buy") == pytest.approx(-433150.87, abs=0.02)


def test_green_bill_alone_is_skipped(tmp_path):
    f = tmp_path / "2026-11_景融绿色能源科技有限公司_绿电售电公司月结算单.pdf"
    f.write_bytes(b"%PDF")
    assert gd.parse_guangdong_invoice(f) is None
