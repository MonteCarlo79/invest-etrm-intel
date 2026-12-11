# tests/services/retail_risk/test_invoice_fujian.py
from unittest.mock import patch

import pytest

from services.retail_risk.parsers.invoice_fujian import parse_fujian_invoice

FJ_JAN = """结算单编号: FJPX-2026-01-R07700
福建电力交易中心有限公司2026年01月交易结算单
期间 购电侧/售电侧 结算电量 合同电量 偏差电量 售电公司收益
购电侧 86683.689 70570.044 16113.645
本月 452330.97
售电侧 86683.689 / /
结算科目编码 结算科目 分月交易计划电量 结算电量 结算电价/均价 结算电费 备注
购电侧
01 电能清分 70570.044 86683.689 369.728 32049419.03
0101 中长期交易 70570.044 70570.044 370.462 26143502.15
0102 现货交易 / 16113.645 366.517 5905916.88
0102020301 实时偏差 / 16119.019 366.516 5907876.28
权益凭证类交易
02 及容量、分摊、 / / / 39509.40
0201 权益和凭证交易 / / / 156.49
0202 市场运营费用 / / / 39352.91
0202010300 启动成本补偿分摊 / / / 12511.89 2026年1月机组启动补偿费用分摊-预估
0202010300 启动成本补偿分摊 / / / -3.12 2025年12月机组启动补偿费用分摊-退补
03 结算调整 / / / -40423.61
0302 市场调节类费用 / / / -40423.61
合计 70570.044 86683.689 369.718 32048504.82
售电侧
01 电能清分 / 86683.689 374.936 32500835.79
0101 中长期交易 / 86683.689 374.936 32500835.79
合计 / 86683.689 374.936 32500835.79
"""


def test_fujian_jan(tmp_path):
    f = tmp_path / "景融绿色能源科技有限公司2026-01售电公司中长期(2024起)结算单.pdf"
    f.write_bytes(b"%PDF")
    with patch("services.retail_risk.parsers.invoice_fujian._summary_text", return_value=FJ_JAN):
        doc = parse_fujian_invoice(f)
    assert doc.settlement_month.isoformat() == "2026-01-01"
    assert doc.total_amount_cny == 452330.97
    assert doc.settled_volume_mwh == 86683.689
    hdr = lambda s: sum(i["amount_cny"] for i in doc.items if i["side"] == s and len(i["notes"]) == 2)
    assert hdr("buy") == pytest.approx(32048504.82)
    assert hdr("sell") - hdr("buy") == pytest.approx(452330.97, abs=0.01)
    spot = next(i for i in doc.items if i["notes"] == "0102")
    assert (spot["volume_mwh"], spot["amount_cny"]) == (16113.645, 5905916.88)   # '/' plan cell
    assert sorted(i["amount_cny"] for i in doc.items if i["notes"] == "0202010300") == [-3.12, 12511.89]
    assert next(i for i in doc.items if i["notes"] == "0302")["category"] == "rule_charges"
