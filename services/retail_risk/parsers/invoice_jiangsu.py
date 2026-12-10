# services/retail_risk/parsers/invoice_jiangsu.py
"""江苏 monthly settlement (JSPX) -> InvoiceDoc.

Two carriers of the same summary table (pages 1-3 / top of sheet1):
- 交易结算单 PDF (Jan-Jul): watermark stamps render in STSong-Light — dropped at
  char level; detail pages from '交易结算明细' on are ignored.
- 核对单（月结算）xlsx (Aug+): same rows as cells; merged 030107 退补 rows carry no
  code, so the last code is carried forward.

Two-sided bill: 购电侧 (中长期合约/能量块 = midlong, 日前/实时偏差 = spot, 02 fees)
and 售电侧 (01 = retail revenue). 本月 售电公司收益 = 售电侧合计 − 购电侧合计 (margin).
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
_DETAIL_MARK = "交易结算明细"
_BAD_RE = re.compile(r"(?<!\S)(?:-?∞|#DIV/0!|#VALUE!)(?!\S)")


def _pdf_summary_text(path: Path) -> str:
    """Summary pages only (stop at the first '交易结算明细' page — the detail
    section runs to ~300 pages, extracting it costs ~15 s per bill)."""
    texts = []
    with pdfplumber.open(str(path)) as pdf:
        for page in pdf.pages:
            page = page.filter(lambda o: o.get("fontname") != "STSong-Light"
                               if o.get("object_type") == "char" else True)
            t = page.extract_text() or ""
            texts.append(t)
            if _DETAIL_MARK in t:
                break
    return "\n".join(texts)


def _summary_part(text: str) -> str:
    """Up to the '备注：' footer — after it come the 环境权益退补 and 结算明细
    sections, whose code-led rows are per-customer/per-contract detail."""
    for mark in ("备注：", _DETAIL_MARK):
        cut = text.find(mark)
        if cut >= 0:
            text = text[:cut]
    return text


def _clean(text: str) -> str:
    return _BAD_RE.sub("-", text)                # '-∞' / '#DIV/0!' price cells


def _xlsx_text(path: Path) -> str:
    """sheet1 rows -> space-joined lines shaped like the PDF text."""
    df = pd.read_excel(path, sheet_name=0, header=None, dtype=object)
    lines, last_code = [], None
    for row in df.itertuples(index=False):
        cells = [str(v).strip() for v in row if v is not None and not pd.isna(v)
                 and str(v).strip() != ""]
        if not cells:
            continue
        line = " ".join(c.replace(" ", "") for c in cells)
        if _DETAIL_MARK in line:
            break
        first = cells[0]
        if re.fullmatch(r"0\d{1,15}", first):        # subject codes all start with 0
            last_code = first
        elif last_code and last_code.startswith("03") and re.fullmatch(r"[\-\d.,]+", first):
            line = f"{last_code} {line}"        # merged 退补 row: inherit code
        elif first in ("合计", "购电侧", "售电侧"):
            last_code = None
        lines.append(line)
    return "\n".join(lines)


def parse_jiangsu_invoice(path: str | Path) -> schemas.InvoiceDoc:
    path = Path(path)
    if path.suffix.lower() == ".pdf":
        text = _pdf_summary_text(path)
    else:
        text = _xlsx_text(path)
    text = _clean(_summary_part(text))
    ym = _TITLE_RE.search(text)
    if ym is None:
        raise ValueError(f"Cannot find '<yyyy>年<m>月交易结算单' title in {path.name}")
    return schemas.InvoiceDoc(
        settlement_month=pd.to_datetime(f"{ym.group(1)}-{int(ym.group(2)):02d}-01").date(),
        items=parse_subject_lines(text, schemas.JIANGSU_CATEGORY_RULES),
        total_amount_cny=parse_total_from_summary(text),
        settled_volume_mwh=parse_summary_volume(text),
    )
