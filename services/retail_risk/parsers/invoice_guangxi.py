# services/retail_risk/parsers/invoice_guangxi.py
"""广西 售电公司 月度结算依据 (SD0403 xlsx) -> InvoiceDoc.

Sections (结算类型, forward-filled): 零售侧结算 (revenue, +), 批发侧结算 (costs, +),
售电公司收入 (= retail − wholesale; 总计 = printed margin). 广西 retail is spot-based
(现货三部制) — no 中长期 at retailer level. Rows dated before the settlement month
are 退补 for that month.

Synthetic codes (no subject codes on the sheet):
  购电侧 01 电能量  0102 现货三部制结算  0103 调平电费结算
  购电侧 02 费用    0202 分摊/返还 rows  0204 考核/偏差收益回收 rows
  购电侧 03 调整    0301 往月退补 (rows whose 月份 < settlement month)
  售电侧 01 零售    0101 零售结算
The other two monthly files (批发交易用户三部制结算, 批发交易偏差收益转移) are
per-user detail and are not parsed.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from services.retail_risk import schemas

_TITLE_RE = re.compile(r"(\d{4})年(\d{2})月广西电力交易月度结算依据")


def _num(v) -> float | None:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    try:
        return float(str(v).replace(",", "").strip())
    except ValueError:
        return None


def _item(code, label, amount, side, vol=None) -> schemas.InvoiceItem:
    if side == "sell" and code.startswith("01"):
        cat = "retail_revenue"
    else:
        cat = schemas.category_for_code(code, schemas.GUANGXI_CATEGORY_RULES)
    return schemas.InvoiceItem(category=cat, label_cn=label, volume_mwh=vol, price_cny_mwh=None,
                               amount_cny=round(amount, 2), delivery_date=None, notes=code, side=side)


def parse_guangxi_invoice(path: str | Path) -> schemas.InvoiceDoc:
    path = Path(path)
    df = pd.read_excel(path, header=None, dtype=object)
    flat = " ".join(str(v) for v in df.iloc[:3].values.ravel() if v is not None and not pd.isna(v))
    ym = _TITLE_RE.search(flat)
    if ym is None:
        raise ValueError(f"no '<yyyy>年<mm>月广西电力交易月度结算依据' title in {path.name}")
    month = f"{ym.group(1)}{ym.group(2)}"

    hdr = next(i for i, r in df.iterrows() if any(str(v).strip() == "结算电量" for v in r.values))
    cols = {str(v).replace("\n", "").strip(): j for j, v in enumerate(df.iloc[hdr].values)
            if v is not None and not pd.isna(v)}
    c_type, c_month, c_kind = cols["结算类型"], cols["月份"], cols["交易品种"]
    c_vol, c_amt = cols["结算电量"], cols["结算电费/考核电费"]

    section = None
    retail = retail_vol = 0.0
    spot = level = share = exam = refund = 0.0
    spot_vol = level_vol = 0.0
    total = None
    for _, r in df.iloc[hdr + 1:].iterrows():
        first = str(r.iloc[0]).strip() if not pd.isna(r.iloc[0]) else ""
        if first.startswith("总计"):
            total = next((_num(v) for v in r.values[1:] if _num(v) is not None), None)
            continue
        if first.startswith("小计"):
            continue
        t = r.iloc[c_type]
        if t is not None and not pd.isna(t) and str(t).strip():
            section = str(t).strip()
        kind = "" if pd.isna(r.iloc[c_kind]) else str(r.iloc[c_kind]).strip()
        m = "" if pd.isna(r.iloc[c_month]) else str(r.iloc[c_month]).strip()
        amt = _num(r.iloc[c_amt]) or 0.0
        vol = _num(r.iloc[c_vol]) or 0.0
        if not m:
            continue
        if section == "零售侧结算":
            retail += amt
            retail_vol += vol
        elif section == "批发侧结算":
            if m < month:
                refund += amt
            elif kind.startswith("现货三部制"):
                spot += amt
                spot_vol += vol
            elif kind.startswith("调平"):
                level += amt
                level_vol += vol
            elif "分摊" in kind or "返还" in kind:
                share += amt
            else:
                exam += amt

    vol = spot_vol + level_vol
    items = [
        _item("01", "电能量", spot + level, "buy", vol),
        _item("0102", "现货三部制结算", spot, "buy", spot_vol),
        _item("0103", "调平电费结算", level, "buy", level_vol),
        _item("02", "费用（分摊/返还 + 考核/偏差收益回收）", share + exam, "buy"),
        _item("0202", "分摊/返还", share, "buy"),
        _item("0204", "考核/偏差收益回收", exam, "buy"),
        _item("03", "往月退补", refund, "buy"),
        _item("0301", "往月退补（市场损益及分摊返还）", refund, "buy"),
        _item("01", "零售收入", retail, "sell", retail_vol),
        _item("0101", "零售结算", retail, "sell", retail_vol),
    ]
    return schemas.InvoiceDoc(
        settlement_month=pd.to_datetime(f"{ym.group(1)}-{ym.group(2)}-01").date(),
        items=items,
        total_amount_cny=total,
        settled_volume_mwh=vol,
    )
