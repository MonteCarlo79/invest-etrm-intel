# tests/services/retail_risk/test_invoice_common.py
from pathlib import Path
import pandas as pd
import pytest
from services.retail_risk import schemas
from services.retail_risk.parsers.invoice_common import (
    parse_subject_lines, parse_total_from_summary,
)
from services.retail_risk.parsers.invoice_shandong import parse_shandong_invoice

JINAN_TEXT = """
结算单编号：HEPX-2026-03-SD0100
本月 175251.68
结算科目编码 结算科目 分月交易计划电量 结算电量 结算均价 结算电费 备注
购电侧
01 电量清分 17770.000 21906.460 331.580 7263741.37
0101 中长期交易 17770.000 17770.000 337.685 6000657.47
010105 合同交易 1418.946 1418.946 -60.718 -86155.80
0102 现货交易 - 4136.460 305.354 1263083.90
0202030002 中长期偏差收益回收（差额） - - - 10383.71
0211030001 零售市场超额收益费用 - - - 193111.28
售电侧
01 电量清分 - 21906.460 348.403 7632280.74
0101 中长期交易 - 21906.355 348.403 7632243.26
010110 其他中长期交易 - 21906.460 -0.994 -21772.37
第1页，共6页
"""


def test_subject_lines_tracks_buy_sell_side():
    """售电侧 marker flips side; sell-side 01-tree lines become retail_revenue —
    this is the REAL retail revenue line, not a reconstruction."""
    items = parse_subject_lines(JINAN_TEXT, schemas.JINAN_CATEGORY_RULES)
    sell = [i for i in items if i.get("side") == "sell"]
    assert len(sell) == 3
    assert all(i["category"] == "retail_revenue" for i in sell)
    buy = [i for i in items if i.get("side") != "sell"]
    assert all(i["category"] != "retail_revenue" for i in buy)
    top_sell = [i for i in sell if i["notes"] == "01"][0]
    assert top_sell["amount_cny"] == 7632280.74


ZHEJIANG_7COL = """
购电侧
01 电量清分 24069.407 27007.772 337.848 9124509.97 62770.132 67923.743 22997331.75
0101 中长期交易 24069.407 - - 1395926.90 62770.132 - 1705392.06
0102 现货交易 - 27007.772 286.161 7728583.07 - 67923.743 21291939.69
01020203 实时交易 - 793.817 357.699 283947.29 - -2006.317 -125536.55
"""


def test_subject_lines_seven_column_layout():
    """浙江 invoices append 年累计 (year-cumulative) columns: amount/volume/price
    come from the FIRST four numerics （结算电费 = 4th), never the last."""
    items = parse_subject_lines(ZHEJIANG_7COL, schemas.ZHEJIANG_CATEGORY_RULES)
    by_code = {i["notes"]: i for i in items}
    assert by_code["01"]["amount_cny"] == 9124509.97          # month, not 22.99M year-cum
    assert by_code["01"]["volume_mwh"] == 27007.772
    assert by_code["0101"]["amount_cny"] == 1395926.90        # not the volume 24069.407
    assert by_code["0102"]["amount_cny"] == 7728583.07
    assert by_code["01020203"]["amount_cny"] == 283947.29     # month RT, not -125536.55


def test_parse_summary_volume():
    """Total settled volume lives in the invoice summary header, not the subject
    lines (安徽's '01' line is amount-less). Shapes:
    安徽: '购电侧 57513.494 38101.323 19411.918' -> first numeric （结算电量）
    河北: '购电侧 21906.460 17770.000' -> first numeric
    浙江: '本月 27142.626 27142.626 24069.4070 - 9163096.47' -> first numeric (>=3 nums)
    河北 margin-only '本月 175251.68' -> NOT a volume (single number)."""
    from services.retail_risk.parsers.invoice_common import parse_summary_volume
    assert parse_summary_volume("期间 购电侧/售电侧 结算电量\n购电侧 57513.494 38101.323 19411.918\n本月 462471.22\n") == 57513.494
    assert parse_summary_volume("购电侧 21906.460 17770.000\n本月 175251.68\n") == 21906.460
    assert parse_summary_volume("本月 27142.626 27142.626 24069.4070 - 9163096.47\n") == 27142.626
    assert parse_summary_volume("本月 175251.68\n") is None


def test_subject_lines_categories_and_signs():
    items = parse_subject_lines(JINAN_TEXT, schemas.JINAN_CATEGORY_RULES)
    ml = [i for i in items if i["label_cn"] == "中长期交易"][0]
    assert ml["category"] == "midlong_energy" and ml["amount_cny"] == 6000657.47
    neg = [i for i in items if i["label_cn"] == "合同交易"][0]
    assert neg["price_cny_mwh"] == -60.718 and neg["amount_cny"] == -86155.80
    spot = [i for i in items if i["label_cn"] == "现货交易"][0]
    assert spot["category"] == "spot_energy"
    dev = [i for i in items if "偏差收益回收" in i["label_cn"]][0]
    assert dev["category"] == "imbalance"
    claw = [i for i in items if "超额收益" in i["label_cn"]][0]
    assert claw["category"] == "rule_charges"


def test_total_from_summary():
    assert parse_total_from_summary(JINAN_TEXT) == 175251.68


def test_total_from_summary_multi_number_line():
    """浙江 summary: 本月 <实际用电量> <结算电量> <合同电量> <偏差> <结算电费> —
    the money total is the LAST number on the line, not the first."""
    text = "期间 实际用电量 结算电量 合同电量 偏差考核电量 结算电费\n本月 27142.626 27142.626 24069.4070 - 9163096.47\n"
    assert parse_total_from_summary(text) == 9163096.47


def test_shandong_7021_excel(tmp_path):
    rows = [["2026年3月月清算临时结果单"] + [None] * 7,
            [None] * 8, [None] * 8, [None] * 8,
            ["结算单元名称", "日期", "省内实时市场结算", None, None, "省内日前市场结算", None, None],
            [None, None, "实时用电量", "实时市场电价", "实时电能量电费", "日前出清电量", "日前市场出清电价", "日前电能量电费"],
            ["景融绿色能源科技有限公司", "2026-03-01", 7546.9, 436.69, 3295685.07, 0, 0, 0],
            [None, "2026-03-02", 7662.2, 375.92, 2880362.44, 0, 0, 0],
            ["合计", None, 15209.1, None, 6176047.51, 0, 0, 0]]
    f = tmp_path / "7021-2026-03景融绿色能源科技有限公司结算单.xlsx"
    with pd.ExcelWriter(f, engine="openpyxl") as w:
        pd.DataFrame(rows).to_excel(w, sheet_name="结算依据", index=False, header=False)
    doc = parse_shandong_invoice(f)
    assert doc.settlement_month.isoformat() == "2026-03-01"
    assert len(doc.items) == 2
    assert all(i["category"] == "spot_energy" for i in doc.items)
    assert doc.items[0]["delivery_date"].isoformat() == "2026-03-01"
    assert doc.total_amount_cny == pytest.approx(6176047.51)
    assert doc.total_kind == "spot_subtotal"    # 合计 = Σ spot energy, NOT a margin


def test_subject_lines_keeps_same_line_on_both_sides():
    """安徽 green pass-through prints the identical line on buy AND sell side;
    page-repeat dedup must be per side, else the sell line is lost and the
    sell 合计 (and margin) no longer ties."""
    text = """
购电侧
02010300 绿证 3589.000 20.000 71780.00
02010300 绿证 3589.000 20.000 71780.00
售电侧
0102 现货交易 58364.579 366.065 21365210.83
02010300 绿证 3589.000 20.000 71780.00
"""
    items = parse_subject_lines(text, schemas.JINAN_CATEGORY_RULES)
    green = [(i["side"], i["amount_cny"]) for i in items if i["notes"] == "02010300"]
    assert green == [("buy", 71780.00), ("sell", 71780.00)]
