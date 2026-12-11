# services/retail_risk/parsers/invoice_guangdong.py
"""广东 售电公司月度结算单 (GDPEC) + 绿电环境价值月度结算单 -> one InvoiceDoc per month.

No subject codes on 广东 bills. The rows are mapped to synthetic codes so the
hierarchy-aware aggregation and the 2-digit-header margin work as elsewhere:

  购电侧 01 电能量      0101 中长期 (跨省点对点 + 省内)   0102 现货 (偏差 [+不平衡分摊, new layout])
  购电侧 02 费用        0201 绿电环境价值 (批发, from the separate 绿电 bill)
                        0202 分摊   0203 平衡 (峰谷平衡)   0204 考核   0205 违约/返还/批零传导
  购电侧 03 调整        0301 退补   0303 批零差价回收与分享
  售电侧 01 零售收入    0101 零售合同收入
  售电侧 02 绿电零售    0201 绿电环境价值 (零售)

Sign: the exchange prints retailer income negative; buy-side amounts are kept as
printed (cost +), sell-side amounts are flipped (revenue +). Margin =
−(main 当月收益总计 / 电能量市场结算电费 + 绿电 收益总合计) = Σsell hdr − Σbuy hdr.

Two main-bill layouts:
- through 2026-09: numbered '1、…13、' rows + 购电小计/零售小计/当月收益总计
- from 2026-10: summary table '其中：1 … 9 退补类电费' + 电能量市场结算电量/电费
The 环境权益/绿电 bill is found next to the main bill (same month token) and merged —
it is never a settlement on its own (glob may hit it: returns None).
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import pdfplumber

from services.retail_risk import schemas

_CODE_RE = re.compile(r"GDPEC-(\d{4})-(\d{2})|周期：(\d{4})年(\d{2})月")
_TOP_RE = re.compile(r"^(?:其中：)?(\d+)(?:、|\s)")


def _num(s) -> float | None:
    if s is None:
        return None
    s = str(s).replace(",", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


def is_green_bill(path: Path) -> bool:
    return "环境权益" in path.name or "绿电" in path.name


def _rows(path: Path) -> list[list[str]]:
    out = []
    with pdfplumber.open(str(path)) as pdf:
        for page in pdf.pages:
            for t in page.extract_tables():
                for r in t:
                    cells = [c if c is not None else None for c in r]
                    cells = [str(c).replace("\n", "") for c in cells if c is not None]
                    if cells and cells[0] == "":
                        cells = cells[1:]
                    if cells:
                        out.append(cells)
    return out


def _month(path: Path) -> tuple[str, str]:
    with pdfplumber.open(str(path)) as pdf:
        m = _CODE_RE.search(pdf.pages[0].extract_text() or "")
    if m is None:
        raise ValueError(f"no GDPEC-<yyyy>-<mm> code or 周期 line in {path.name}")
    return (m.group(1), m.group(2)) if m.group(1) else (m.group(3), m.group(4))


def _main_parts(rows: list[list[str]]) -> dict:
    """-> {'top': {n: amount}, 'vol': settled MWh, 'total': printed net (exchange sign),
           'retail': 零售 amount (exchange sign), 'layout': 'old'|'new'}"""
    top: dict[int, float] = {}
    vol = total = retail = None
    layout = "old"
    for r in rows:
        label = r[0]
        if label.startswith("电能量市场结算电量"):
            layout, vol = "new", _num(r[1])
        elif label.startswith("电能量市场结算电费"):
            total = _num(r[1])
        elif layout == "new" and _TOP_RE.match(label) and len(r) == 2:
            n = int(_TOP_RE.match(label).group(1))
            top[n] = _num(r[1]) or 0.0
        elif label.startswith("购电小计"):
            vol = _num(r[1])
        elif label.startswith("零售小计"):
            retail = _num(r[3])
        elif label.startswith("当月收益总计"):
            total = _num(r[3])
        elif layout == "old" and re.match(r"^\d+、", label) and len(r) >= 4:
            n = int(label.split("、")[0])
            top.setdefault(n, _num(r[3]) or 0.0)          # tables repeat: first wins
    if layout == "new":
        retail = top.pop(7, 0.0)
    return {"top": top, "vol": vol, "total": total, "retail": retail, "layout": layout}


def _green_parts(rows: list[list[str]]) -> dict:
    wholesale = retail = total = None
    for r in rows:
        label = r[0]
        if label.startswith("批发") and label.endswith("小计"):
            wholesale = _num(r[3])
        elif label.startswith("零售小计"):
            retail = _num(r[3])
        elif label.startswith("收益总合计"):
            total = _num(r[3])
    return {"wholesale": wholesale or 0.0, "retail": retail or 0.0, "total": total or 0.0}


def _green_sibling(path: Path, yyyy: str, mm: str) -> Path | None:
    for p in sorted(path.parent.glob("*.pdf")):
        if is_green_bill(p) and (f"{yyyy}{mm}" in p.name or f"{yyyy}-{mm}" in p.name):
            return p
    return None


def _item(code, label, amount, side, vol=None) -> schemas.InvoiceItem:
    if side == "sell" and code.startswith("01"):
        cat = "retail_revenue"
    else:
        cat = schemas.category_for_code(code, schemas.GUANGDONG_CATEGORY_RULES)
    return schemas.InvoiceItem(category=cat, label_cn=label, volume_mwh=vol, price_cny_mwh=None,
                               amount_cny=round(amount, 2), delivery_date=None, notes=code, side=side)


def parse_guangdong_invoice(path: str | Path) -> schemas.InvoiceDoc | None:
    path = Path(path)
    if is_green_bill(path):
        return None                                   # merged into its main bill
    yyyy, mm = _month(path)
    m = _main_parts(_rows(path))
    t = m["top"]
    g = {"wholesale": 0.0, "retail": 0.0, "total": 0.0}
    sib = _green_sibling(path, yyyy, mm)
    if sib is not None:
        g = _green_parts(_rows(sib))

    ml = t.get(1, 0.0) + t.get(2, 0.0)
    spot = t.get(3, 0.0)
    if m["layout"] == "old":
        share, balance, exam = t.get(5, 0.0), t.get(6, 0.0), t.get(4, 0.0)
        misc = t.get(7, 0.0) + t.get(8, 0.0) + t.get(9, 0.0)
        refund = t.get(10, 0.0) + t.get(11, 0.0)
        clawback = t.get(12, 0.0) + t.get(13, 0.0)
    else:   # new layout: 5 其他分摊(分享)及返还, 6 峰谷平衡, 4 考核, 8 批零差价, 9 退补
        share, balance, exam, misc = t.get(5, 0.0), t.get(6, 0.0), t.get(4, 0.0), 0.0
        refund, clawback = t.get(9, 0.0), t.get(8, 0.0)
    retail_rev = -(m["retail"] or 0.0)
    green_rev = -g["retail"]
    vol = m["vol"]

    items = [
        _item("01", "电能量", ml + spot, "buy", vol),
        _item("0101", "中长期合约电费（跨省点对点+省内）", ml, "buy"),
        _item("0102", "现货交易/偏差电费", spot, "buy"),
        _item("02", "费用（绿电环境价值批发+分摊+平衡+考核+其他）",
              g["wholesale"] + share + balance + exam + misc, "buy"),
        _item("0201", "绿电环境价值（批发）", g["wholesale"], "buy"),
        _item("0202", "分摊（分享）电费", share, "buy"),
        _item("0203", "电能量峰谷平衡电费", balance, "buy"),
        _item("0204", "考核类电费", exam, "buy"),
        _item("0205", "违约处置/返还/批零传导", misc, "buy"),
        _item("03", "调整（退补+批零差价回收与分享）", refund + clawback, "buy"),
        _item("0301", "退补", refund, "buy"),
        _item("0303", "批零差价回收与分享", clawback, "buy"),
        _item("01", "零售收入", retail_rev, "sell", vol),
        _item("0101", "电能量零售合同收入", retail_rev, "sell", vol),
        _item("02", "绿电零售", green_rev, "sell"),
        _item("0201", "绿电环境价值（零售）", green_rev, "sell"),
    ]
    printed = None
    if m["total"] is not None:
        printed = round(-(m["total"] + g["total"]), 2)
    return schemas.InvoiceDoc(
        settlement_month=pd.to_datetime(f"{yyyy}-{mm}-01").date(),
        items=items,
        total_amount_cny=printed,
        settled_volume_mwh=vol,
    )
