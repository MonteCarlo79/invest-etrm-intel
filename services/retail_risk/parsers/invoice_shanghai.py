# services/retail_risk/parsers/invoice_shanghai.py
"""上海 中长期月结算 PDF (SHPX) -> InvoiceDoc.

Layout = 浙江-style subject table with 年累计 columns (amount is the 4th numeric).
Two-sided: 购电侧 (0101 中长期 settled as CfD vs spot — negative prices are normal;
0102 省间现货 full volume; 02 fees) and 售电侧 (01 零售侧电能量费用 = revenue; 02 fees;
03 退补/清算). 本月 售电公司收益 = 售电侧小计 − 购电侧小计.

Watermark: rotated stamp chars (matrix b != 0), same STSong-Light font as the
content — filtered by rotation, not font. Detail pages start at '附表'.

2026-01 bill misprints the 购电侧 '01 电量清分' amount as the side 小计 (01 + 02).
When Σ(01's top children) + the other 2-digit headers reproduces the printed 小计
and the printed '01' does not, '01' is reset to Σ children (label marks it).
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import pdfplumber

from services.retail_risk import schemas
from services.retail_risk.parsers.invoice_common import (
    parse_subject_lines, parse_summary_volume, parse_total_from_summary,
)

_TITLE_RE = re.compile(r"(\d{4})年(\d{1,2})月交易结算单")
_SUBTOTAL_RE = re.compile(r"^小计\s+(.*)$")


def _upright(o) -> bool:
    return abs(o["matrix"][1]) < 1e-6 if o.get("object_type") == "char" else True


def _summary_text(path: Path) -> str:
    texts = []
    with pdfplumber.open(str(path)) as pdf:
        for page in pdf.pages:
            t = page.filter(_upright).extract_text() or ""
            cut = t.find("附表")
            if cut >= 0:
                texts.append(t[:cut])
                break
            texts.append(t)
    return "\n".join(texts)


def _subtotals(text: str) -> list[float]:
    """Monthly 小计 amount per side, in order (购电侧, 售电侧) = 4th numeric."""
    out = []
    for line in text.splitlines():
        m = _SUBTOTAL_RE.match(line.strip())
        if m:
            nums = [float(t.replace(",", "")) for t in m.group(1).split()
                    if re.fullmatch(r"-?[\d.,]+", t)]
            if len(nums) >= 4:
                out.append(nums[3])
    return out


def _fix_buy_01(items: list[schemas.InvoiceItem], buy_subtotal: float | None) -> None:
    if buy_subtotal is None:
        return
    buy = [i for i in items if i.get("side") == "buy"]
    hdr = [i for i in buy if len(i["notes"]) == 2]
    top01 = next((i for i in hdr if i["notes"] == "01"), None)
    if top01 is None:
        return
    tol = max(1.0, 1e-6 * abs(buy_subtotal))
    if abs(sum(i["amount_cny"] for i in hdr) - buy_subtotal) <= tol:
        return                                   # consistent bill: leave as printed
    kids = sum(i["amount_cny"] for i in buy if len(i["notes"]) == 4 and i["notes"].startswith("01"))
    others = sum(i["amount_cny"] for i in hdr if i["notes"] != "01")
    if abs(kids + others - buy_subtotal) <= tol:
        top01["label_cn"] = f"{top01.get('label_cn', '')} [printed {top01['amount_cny']:.2f}; reset to Σ0101..]".strip()
        top01["amount_cny"] = round(kids, 2)


def parse_shanghai_invoice(path: str | Path) -> schemas.InvoiceDoc:
    path = Path(path)
    text = _summary_text(path)
    ym = _TITLE_RE.search(text)
    if ym is None:
        raise ValueError(f"Cannot find '<yyyy>年<mm>月交易结算单' title in {path.name}")
    items = parse_subject_lines(text, schemas.SHANGHAI_CATEGORY_RULES)
    subs = _subtotals(text)
    _fix_buy_01(items, subs[0] if subs else None)
    return schemas.InvoiceDoc(
        settlement_month=pd.to_datetime(f"{ym.group(1)}-{int(ym.group(2)):02d}-01").date(),
        items=items,
        total_amount_cny=parse_total_from_summary(text),
        settled_volume_mwh=parse_summary_volume(text),
    )
