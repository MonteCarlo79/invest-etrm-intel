# tests/services/retail_risk/test_invoice_shanghai.py
from unittest.mock import patch

import pytest

from services.retail_risk.parsers.invoice_shanghai import parse_shanghai_invoice

# 2026-01 bill, abridged: buy-side '01' misprinted as the side 小计 (01 + 02)
SH_JAN = """售电公司交易结算单
上海电力交易中心有限公司2026年01月交易结算单
期间 购电侧/售电侧 结算电量 合同电量 偏差电量 售电公司收益
购电侧 98808.903 120971.022 -22162.119
本月 4970490.22
售电侧 98808.903 120971.022 -22162.119
购电侧
01 电量清分 120971.022 98808.903 352.153 34795885.72 120971.022 219779.925 34795885.72
0101 中长期交易 120971.022 120971.022 -83.032 -10044448.97 120971.022 120971.022 -10044448.97
0101040201 绿色电力交易1 29815.397 29815.397 -77.121 -2299405.78 29815.397 29815.397 -2299405.78 送上海多年期省间绿色电力双边协
0102 现货交易 0.000 98808.903 451.620 44624100.40 0.000 98808.903 44624100.40
02 0.000 0.000 0.000 216234.29 0.000 0.000 216234.29
0202 市场运营费用 0.000 0.000 0.000 216234.29 0.000 0.000 216234.29
小计 120971.022 98808.903 352.153 34795885.72 120971.022 98808.903 35012120.01
售电侧
01 电量清分 0.000 98808.903 403.786 39897657.87 0.000 98808.903 39897657.87
0101100001 零售侧电能量费用 0.000 98808.903 403.786 39897657.87 0.000 98808.903 39897657.87
02 0.000 0.000 0.000 -154272.34 0.000 0.000 -106116.09
0211 售电公司服务费 0.000 0.000 0.000 20239.72 0.000 0.000 20239.72
03 结算调整 0.000 0.000 0.000 22990.41 0.000 0.000 22990.41
小计 0.000 98808.903 402.457 39766375.94 0.000 98808.903 39814532.19
"""


def _parse(text, tmp_path, name="月度结算-202601景融绿色能源科技有限公司中长期月结算（2026年）结算单.pdf"):
    f = tmp_path / name
    f.write_bytes(b"%PDF-1.4 fake")
    with patch("services.retail_risk.parsers.invoice_shanghai._summary_text", return_value=text):
        return parse_shanghai_invoice(f)


def _hdr(doc, side):
    return sum(i["amount_cny"] for i in doc.items if i["side"] == side and len(i["notes"]) == 2)


def test_shanghai_jan_misprinted_01_reset(tmp_path):
    doc = _parse(SH_JAN, tmp_path)
    assert doc.settlement_month.isoformat() == "2026-01-01"
    assert doc.total_amount_cny == 4970490.22
    assert doc.settled_volume_mwh == 98808.903
    top01 = next(i for i in doc.items if i["side"] == "buy" and i["notes"] == "01")
    assert top01["amount_cny"] == pytest.approx(34579651.43)       # 0101 + 0102
    assert "printed 34795885.72" in top01["label_cn"]
    assert _hdr(doc, "sell") - _hdr(doc, "buy") == pytest.approx(4970490.22, abs=0.01)
    # 年累计 columns never leak into the month amount
    assert next(i for i in doc.items if i["notes"] == "0102")["amount_cny"] == 44624100.40
    assert next(i for i in doc.items if i["side"] == "sell" and i["notes"] == "0211")["category"] == "rule_charges"


def test_shanghai_consistent_bill_untouched(tmp_path):
    text = SH_JAN.replace("01 电量清分 120971.022 98808.903 352.153 34795885.72",
                          "01 电量清分 120971.022 98808.903 352.153 34579651.43")
    doc = _parse(text, tmp_path)
    top01 = next(i for i in doc.items if i["side"] == "buy" and i["notes"] == "01")
    assert top01["amount_cny"] == 34579651.43
    assert "reset" not in top01["label_cn"]
