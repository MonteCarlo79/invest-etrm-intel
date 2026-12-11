# services/retail_risk/parsers/invoice_fujian.py
"""福建 monthly settlement (FJPX 交易结算单 / 结算依据 PDF) -> InvoiceDoc.

Same subject-code table as 江苏/冀南 (购电侧 then 售电侧, each closed by 合计).
Empty cells print '/', normalised to '-'. Watermark chars (STSong-Light, also
rotated) are dropped; the summary ends at the '注:' footnote.
本月 售电公司收益 = 售电侧合计 − 购电侧合计.

Wrapped subject names can leave a code alone on its line (e.g. 0201020000) with
its numbers on a neighbouring line; such leaves are lost, but their parent line
(0201) and the 2-digit header carry the amount, so category and header totals hold.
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
_SLASH_RE = re.compile(r"(?<!\S)/(?!\S)")


def _keep(o) -> bool:
    if o.get("object_type") != "char":
        return True
    return o.get("fontname") != "STSong-Light" and abs(o["matrix"][1]) < 1e-6


def _summary_text(path: Path) -> str:
    texts = []
    with pdfplumber.open(str(path)) as pdf:
        for page in pdf.pages:
            t = page.filter(_keep).extract_text() or ""
            cut = t.find("注:")
            if cut >= 0:
                texts.append(t[:cut])
                break
            texts.append(t)
    return "\n".join(texts)


def parse_fujian_invoice(path: str | Path) -> schemas.InvoiceDoc:
    path = Path(path)
    text = _SLASH_RE.sub("-", _summary_text(path))
    ym = _TITLE_RE.search(text)
    if ym is None:
        raise ValueError(f"Cannot find '<yyyy>年<mm>月交易结算单' title in {path.name}")
    return schemas.InvoiceDoc(
        settlement_month=pd.to_datetime(f"{ym.group(1)}-{int(ym.group(2)):02d}-01").date(),
        items=parse_subject_lines(text, schemas.FUJIAN_CATEGORY_RULES),
        total_amount_cny=parse_total_from_summary(text),
        settled_volume_mwh=parse_summary_volume(text),
    )
