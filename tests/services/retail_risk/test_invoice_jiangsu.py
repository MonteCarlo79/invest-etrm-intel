# tests/services/retail_risk/test_invoice_jiangsu.py
from unittest.mock import patch

import pandas as pd
import pytest

from services.retail_risk.parsers.invoice_jiangsu import parse_jiangsu_invoice
from services.retail_risk.reconcile import invoice_by_category_frame

# Jan-2026 bill, watermark already dropped (abridged fee block)
JIANGSU_TEXT = """结算单编号：JSPX2026-1-122226697号
江苏电力交易中心2026年1月交易结算单
期间 购电侧/售电侧 结算电量 合同电量 偏差电量 售电公司收益
购电侧 535117.526 380207.146 154910.380
本月 25235633.32
售电侧 535118.618 - -
结算科目编码 结算科目 结算电量 结算电价/均价 结算电费 备注
购电侧
01 电量清分 380207.146 535118.618 319.966021 171219775.04
0101020304 能量块 155326.300 155326.300 311.829567 48435332.87
01011001 中长期合约 224880.846 224880.846 339.864306 76428972.63
01020201 日前偏差电量 147517.779 296.032013 43669985.09
0102020301 实时偏差 7467.373 362.694945 2708378.44
0102020302 调平电量 -73.680 310.721906 -22893.99
02 - 28314.483 53.805857 1523485.03
02010303 省内绿电交易环境权益预结 - 7027.000 18.169205 127675.00
02040404 - 0.000 -∞ -21091.84
03 结算调整 0.000 -1.092 278.672161 -304.31
030107 退补调平电量 -1.092 278.672161 -304.31
合计 380207.146 535117.526 322.813116 172742955.76
售电侧
01 电量清分 - 535118.618 369.732817 197850914.08
01010202 省内绿电交易电能量 - 7794.496 445.858126 3475239.38
0101020303 按套餐价格结算 - 527324.122 368.607592 194375674.70
02 - 7027.000 18.169205 127675.00
03 结算调整 - 0.000 - -
合计 - 535118.618 369.971409 197978589.08
备注：
景融绿色能源科技有限公司 2026年1月交易结算明细（购电侧）
0101020304 能量块 2026-01-01 合同31 8604.100 8604.100 311.135911 2677044.49
"""


def _hdr(doc, side):
    return sum(i["amount_cny"] for i in doc.items
               if i["side"] == side and len(i["notes"]) == 2)


def test_jiangsu_pdf_ties_printed_margin(tmp_path):
    f = tmp_path / "景融绿色能源科技有限公司2026-01-01结算单.pdf"
    f.write_bytes(b"%PDF-1.4 fake")
    with patch("services.retail_risk.parsers.invoice_jiangsu._pdf_summary_text",
               return_value=JIANGSU_TEXT):
        doc = parse_jiangsu_invoice(f)
    assert doc.settlement_month.isoformat() == "2026-01-01"
    assert doc.total_amount_cny == 25235633.32
    assert doc.settled_volume_mwh == 535117.526
    assert _hdr(doc, "sell") - _hdr(doc, "buy") == pytest.approx(25235633.32, abs=0.01)
    # '-∞' price cell does not swallow the amount
    assert any(i["notes"] == "02040404" and i["amount_cny"] == -21091.84 for i in doc.items)
    # detail section after 备注 is ignored (no dated contract rows)
    assert sum(1 for i in doc.items if i["notes"] == "0101020304") == 1
    assert {i["category"] for i in doc.items if i["side"] == "sell" and i["notes"].startswith("01")} \
        == {"retail_revenue"}


def test_mixed_depth_leaves_all_count():
    """能量块 (10-digit) + 中长期合约 (8-digit) without a 0101 parent: both are top lines."""
    doc_items = pd.DataFrame([
        {"category": "midlong_energy", "notes": "0101020304", "amount_cny": 48435332.87, "side": "buy"},
        {"category": "midlong_energy", "notes": "01011001", "amount_cny": 76428972.63, "side": "buy"},
        {"category": "spot_energy", "notes": "01020201", "amount_cny": 43669985.09, "side": "buy"},
        {"category": "spot_energy", "notes": "0102020301", "amount_cny": 2708378.44, "side": "buy"},
    ])
    cat = invoice_by_category_frame(doc_items)
    assert cat["midlong_energy"] == pytest.approx(124864305.50)
    assert cat["spot_energy"] == pytest.approx(46378363.53)


def test_jiangsu_xlsx_merged_refund_rows(tmp_path):
    rows = [
        ["结算单编号：JSPX2026-8-10000661号"],
        ["江苏电力交易中心2026年8月交易结算单"],
        ["期间", "购电侧/售电侧", "结算电量", "合同电量", "偏差电量", "售电公司收益"],
        ["本月", "购电侧", 572544.68, 401132.833, 171411.847, 10504795.87],
        [None, "售电侧", 572544.68, "-", "-"],
        ["购电侧"],
        ["01", "电量清分", 401132.833, 572544.68, 344.67, 197339218.36],
        ["0101020304", "中长期合约(不含能量块)", 365031.793, 365031.793, 352.32, 128608845.64],
        ["0102020101", "日前偏差电量", None, 165080.867, 325.87, 68730372.72],
        ["02", "权益凭证类", "-", 37717.758, 110.33, 4161407.79],
        ["02040404", "用户侧中长期偏差收益回收费用返还", "-", 0, "#DIV/0!", -2662.46],
        ["03", "结算调整", 0, 0, "-", 268564.68],
        ["030107", "退补清算", 0, "-", 7903.1, "2026年1月补结算"],
        [None, None, None, "-", 18460.31, "2026年2月补结算"],
        [None, None, None, None, 21163, "2026年3月补结算"],
        ["合计", None, 401132.833, 572544.68, 352.41, 201769190.83],
        ["售电侧"],
        ["01", "电量清分", "-", 572544.68, 368.99, 211268094.23],
        ["0101020303", "按套餐价格结算", "-", 546566.319, 366.43, 200277364.07],
        ["02", "权益凭证类", "-", 25954, 9.59, 248955.15],
        ["03", "结算调整", "-", 0, "#DIV/0!", 756937.32],
        ["03010101020303", "按套餐价格结算", "-", -20486.1, 365.27, -7483059.9, "2026年1月零售用户电量补结算"],
        ["合计", "-", 572544.68, 370.76, 212273986.7],
        ["备注："],
        ["020102", "省间绿电交易环境权益退补", "远景能源有限公司", "2026-01-01", "合同581", -1815, 3.613, -6557.59],
    ]
    f = tmp_path / "2026年08月01日景融绿色能源科技有限公司核对单（月结算）.xlsx"
    pd.DataFrame(rows).to_excel(f, header=False, index=False)
    doc = parse_jiangsu_invoice(f)
    assert doc.settlement_month.isoformat() == "2026-08-01"
    assert doc.total_amount_cny == 10504795.87
    assert doc.settled_volume_mwh == 572544.68
    assert _hdr(doc, "sell") - _hdr(doc, "buy") == pytest.approx(10504795.87, abs=0.01)
    refunds = sorted(i["amount_cny"] for i in doc.items if i["notes"] == "030107")
    assert refunds == [7903.1, 18460.31, 21163.0]          # code-less merged rows kept
    assert not any(i["notes"] == "020102" for i in doc.items)  # post-备注 section ignored
    assert not any(i["notes"] == "21163" for i in doc.items)
