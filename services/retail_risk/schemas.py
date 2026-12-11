# services/retail_risk/schemas.py
"""Canonical frames and vocabulary maps for retail-risk ingestion.

Every parser emits plain DataFrames with these columns; loader.py is the only DB writer.
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from typing import TypedDict

LOAD_BOOK_PROVINCES = ["冀南", "浙江", "山东", "安徽", "福建", "广东", "江苏", "上海"]

_SPOT_ALIAS = {"冀南": "河北南网"}


def book_name(province: str) -> str:
    return f"景融售电-{province}"


def spot_province(province: str) -> str:
    """Province name as used in marketdata.spot_prices_hourly."""
    return _SPOT_ALIAS.get(province, province)


# Province term -> (rm_positions.channel, rm_positions.instrument_type)
TERM_CHANNEL_INSTRUMENT: dict[str, tuple[str, str]] = {
    "年度双边": ("annual", "bilateral"),
    "年度竞价": ("annual", "forward"),
    "年度挂牌": ("annual", "forward"),
    "月度双边": ("monthly_auction", "bilateral"),
    "月度竞价": ("monthly_auction", "forward"),
    "月度挂牌": ("monthly_listed", "forward"),
    "日滚动": ("intramonth_match", "forward"),
    "滚撮": ("intramonth_match", "forward"),
    "月内": ("intramonth_match", "forward"),
    "10日竞价": ("intramonth_match", "forward"),
    "绿电": ("annual", "forward"),  # tenor overridden by source; counterparty='绿电'
}

TRADES_COLS = ["delivery_date", "hour", "channel", "instrument_type",
               "direction", "volume_mwh", "price_cny_mwh",
               "counterparty", "source_term", "source_file"]

VOLUMES_COLS = ["delivery_date", "hour", "channel", "volume_mwh",
                "vwap_cny_mwh", "nominated_mwh", "settled_mwh", "estimated"]

CURVES_COLS = ["province", "product", "delivery_date", "delivery_hour",
               "price_cny_kwh", "curve_date"]

CONTRACTS_COLS = ["customer_name", "contract_ref", "package_name", "package_class",
                  "contract_type", "price_cny_mwh", "share_ratio",
                  "start_date", "end_date", "annual_mwh", "monthly_mwh",
                  # P2 CRM fields. share_ratio = CHANNEL's share of the margin;
                  # spread_cny_mwh for 价差/联动上浮 contracts (price_cny_mwh NULL);
                  # channel_fee_* = per-MWh 居间费 / annual lump channel fee.
                  "status", "bd_name", "customer_source", "channel_name",
                  "spread_cny_mwh", "channel_fee_cny_mwh", "channel_fee_lump_cny",
                  "k1", "k2", "k3"]

BENCH_COLS = ["province", "channel", "month", "avg_price_cny_mwh", "volume_mwh",
              "source", "source_file"]

# Benchmark (exchange-stat) channel -> ours, for trader-alpha joins
BENCH_CHANNEL_MAP = {
    "双边协商交易": ["annual", "monthly_auction"],   # bilateral side joins annual + monthly bilateral rows
    "集中竞价交易": ["monthly_auction"],
    "挂牌交易": ["monthly_listed"],
    "月内集中竞价": ["intramonth_match"],
    # 山东 信息披露月报 表2
    "年度双边协商交易": ["annual"],
    "年度集中竞价交易": ["annual"],
    "月度集中竞价交易": ["monthly_auction"],
    "月度双边协商交易": ["monthly_auction"],
    "月内集中竞价交易": ["intramonth_match"],
    "滚动撮合交易": ["intramonth_match"],
    # 浙江 复盘 clearing prices
    "年度长协": ["annual"],
    "月度竞价": ["monthly_auction"],
    "月度双边": ["monthly_auction"],
    "上旬竞价": ["intramonth_match"],
    "中旬竞价": ["intramonth_match"],
    "下旬竞价": ["intramonth_match"],
    # 冀南 复盘 hourly 全网 contract prices
    "年度合同": ["annual"],
    "月度合同": ["monthly_auction"],
    "月内合同": ["intramonth_match"],
}

# Benchmark source preference: official disclosure > trader review decks > infohub
BENCH_SOURCE_RANK = {"disclosure": 0, "review": 1, "review_hourly": 1, "infohub": 2}


class InvoiceItem(TypedDict, total=False):
    category: str
    label_cn: str
    volume_mwh: float | None
    price_cny_mwh: float | None
    amount_cny: float
    delivery_date: datetime.date | None
    notes: str | None
    side: str                                 # 'buy' (购电侧) | 'sell' (售电侧)


@dataclass
class InvoiceDoc:
    settlement_month: datetime.date          # 1st of month
    items: list[InvoiceItem] = field(default_factory=list)
    total_amount_cny: float | None = None    # printed 售电公司收益/合计, for cross-check
    total_kind: str = "margin"               # 'margin' (本月=收益) | 'spot_subtotal' (合计=spot bill)
    settled_volume_mwh: float | None = None  # summary-header settled volume (安徽 '01' is amount-less)


# --- Settlement subject-code -> rm_settlement_items.category -----------------
# Ordered longest-prefix-first matching via category_for_code(). Codes come from
# each exchange's 结算科目编码 hierarchy (see data/exchange-annual-reports/2026年政策/).

JINAN_CATEGORY_RULES: list[tuple[str, str]] = [  # 河北 HEPX
    ("0101", "midlong_energy"),
    ("0102", "spot_energy"),
    ("0201", "green_premium"),
    ("0202030001", "imbalance"), ("0202030002", "imbalance"), ("0202030003", "imbalance"),
    ("0202030010", "market_redistribution"),
    ("0202", "market_redistribution"),
    ("0204", "imbalance"),
    ("021103", "rule_charges"),
]

ZHEJIANG_CATEGORY_RULES: list[tuple[str, str]] = [
    ("0101", "midlong_energy"),
    ("0102", "spot_energy"),
    ("0201", "green_premium"),
    ("02020300", "imbalance"),
    ("0202", "market_redistribution"),
    ("0204", "imbalance"),
    ("021103", "rule_charges"),
]

ANHUI_CATEGORY_RULES: list[tuple[str, str]] = [
    ("01010201", "midlong_energy"),
    ("0101", "midlong_energy"),
    ("0102", "spot_energy"),
    ("0201", "green_premium"),
    ("02020300", "imbalance"),
    ("0202", "market_redistribution"),
    ("0204", "imbalance"),
    ("021103", "rule_charges"),
]

SHANDONG_CATEGORY_RULES: list[tuple[str, str]] = [
    ("0101", "midlong_energy"),       # 山东 midlong settles as CfD adjustment (can be negative)
    ("0102", "spot_energy"),
    ("0103", "frequency"),           # 调频/辅助服务分摊 (CHECK has no ancillary_service)
    ("0201", "green_premium"),
    ("02020300", "imbalance"),
    ("0202", "market_redistribution"),
    ("0204", "imbalance"),
    ("0211", "rule_charges"),         # 售电公司服务费用 / 封顶结算差额
    ("0301", "other"),                # 退补
    ("0302", "other"),                # 清算
]

JIANGSU_CATEGORY_RULES: list[tuple[str, str]] = [  # 江苏 JSPX
    ("0101", "midlong_energy"),       # 中长期合约 / 能量块
    ("0102", "spot_energy"),          # 日前偏差 / 实时偏差 / 调平电量
    ("0201", "green_premium"),        # 绿电环境权益预结
    ("0202", "market_redistribution"),  # 启停补偿 / 量价不平衡分摊
    ("0204", "imbalance"),            # 偏差收益回收/返还
]

SHANGHAI_CATEGORY_RULES: list[tuple[str, str]] = [  # 上海 SHPX
    ("0101", "midlong_energy"),       # 中长期 (CfD vs spot; negative prices normal)
    ("0102", "spot_energy"),          # 省间现货 日前/实时
    ("0201", "green_premium"),
    ("0202", "market_redistribution"),  # 市场运营费用 / 月度结算差额
    ("0204", "imbalance"),            # 偏差 / 超分考核
    ("0211", "rule_charges"),         # 售电公司服务费
]

GUANGDONG_CATEGORY_RULES: list[tuple[str, str]] = [  # 广东 GDPEC — synthetic codes, see invoice_guangdong
    ("0101", "midlong_energy"),
    ("0102", "spot_energy"),
    ("0201", "green_premium"),
    ("0202", "market_redistribution"),  # 分摊（分享）
    ("0203", "market_redistribution"),  # 电能量峰谷平衡
    ("0204", "imbalance"),            # 考核
    ("0303", "rule_charges"),         # 批零差价回收与分享
]

GUANGXI_CATEGORY_RULES: list[tuple[str, str]] = [  # 广西 SD0403 — synthetic codes, see invoice_guangxi
    ("0102", "spot_energy"),          # 现货三部制
    ("0103", "spot_energy"),          # 调平
    ("0202", "market_redistribution"),
    ("0204", "imbalance"),
]

FUJIAN_CATEGORY_RULES: list[tuple[str, str]] = [  # 福建 FJPX
    ("0101", "midlong_energy"),       # 电力直接交易 (省内 + 省间绿电)
    ("0102", "spot_energy"),          # 实时偏差 / 调平
    ("0201", "green_premium"),
    ("0202", "market_redistribution"),  # 启动补偿分摊 / 不平衡资金清算
    ("0302", "rule_charges"),         # 市场调节类费用 (超额/缺额获利回收, 返还)
]

PACKAGE_CLASS_TO_CONTRACT_TYPE = {
    "联动": "indexed",
    "固定": "fixed",
    "分时": "peak_offpeak",
    "峰谷": "peak_offpeak",
}


def contract_type_for(package_class: str) -> str:
    for key, ctype in PACKAGE_CLASS_TO_CONTRACT_TYPE.items():
        if key in (package_class or ""):
            return ctype
    return "indexed_band"


def category_for_code(code: str, rules: list[tuple[str, str]]) -> str:
    """Longest matching subject-code prefix wins; default 'other'."""
    best, best_len = "other", -1
    for prefix, cat in rules:
        if code.startswith(prefix) and len(prefix) > best_len:
            best, best_len = cat, len(prefix)
    return best
