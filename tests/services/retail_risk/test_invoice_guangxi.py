# tests/services/retail_risk/test_invoice_guangxi.py
import pandas as pd
import pytest

from services.retail_risk.parsers.invoice_guangxi import parse_guangxi_invoice

ROWS = [
    ["2026年07月广西电力交易月度结算依据"],
    ["售电公司ID：", "SD0403"],
    [],
    ["序号", "结算类型", "月份", "交易品种", "结算电量", "绿证数量", "成交价格/\n协议价格", "结算电费/\n考核电费"],
    [1, "零售侧结算", "202607", "零售结算", 3235.27, None, 340.014, 1100036.16],
    ["小计：", None, None, None, 3235.27, None, None, 1100036.16],
    [1, "批发侧结算", "202606", "市场损益及分摊返还退补电费", None, None, None, 48.63],
    [2, None, "202607", "现货三部制结算", 3225.237, None, 280.851, 905811.07],
    [3, None, "202607", "调平电费结算", 10.033, None, 213.869, 2145.75],
    [6, None, "202607", "用户侧偏差收益回收电费", None, None, None, 4042.02],
    [8, None, "202607", "用户侧偏差收益回收分摊电费", None, None, None, -3189.98],
    [10, None, "202607", "市场发用不平衡偏差分摊电费", None, None, None, -7324.65],
    ["小计：", None, None, None, 3235.27, None, None, 901707.44],
    [1, "售电公司收入", "202606", None, None, None, None, -48.63],
    [2, None, "202607", None, None, None, None, 198551.95],
    ["总计：", None, None, None, 198503.32],
]


def test_guangxi_sd0403(tmp_path):
    f = tmp_path / "景融绿色能源科技有限公司SD0403_202607.xlsx"
    pd.DataFrame(ROWS).to_excel(f, header=False, index=False)
    doc = parse_guangxi_invoice(f)
    a = {(i["side"], i["notes"]): i for i in doc.items}
    assert doc.settlement_month.isoformat() == "2026-07-01"
    assert doc.settled_volume_mwh == pytest.approx(3235.27)
    assert a[("sell", "01")]["amount_cny"] == 1100036.16
    assert a[("buy", "01")]["amount_cny"] == pytest.approx(907956.82)
    assert a[("buy", "0204")]["amount_cny"] == 4042.02
    assert a[("buy", "0202")]["amount_cny"] == pytest.approx(-10514.63)
    assert a[("buy", "03")]["amount_cny"] == 48.63                 # 202606 row = 往月退补
    hdr = lambda s: sum(i["amount_cny"] for i in doc.items if i["side"] == s and len(i["notes"]) == 2)
    assert hdr("sell") - hdr("buy") == pytest.approx(doc.total_amount_cny, abs=0.01)
