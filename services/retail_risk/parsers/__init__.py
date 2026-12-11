# services/retail_risk/parsers/__init__.py
"""Province parser registry."""
from services.retail_risk.parsers import (
    trades_anhui, trades_jinan, trades_shandong, trades_zhejiang,
    invoice_anhui, invoice_fujian, invoice_guangdong, invoice_guangxi, invoice_jiangsu, invoice_shanghai, invoice_jinan, invoice_shandong_pdf, invoice_zhejiang,
    mtm_workbook, benchmark_infohub,
)

TRADES_PARSERS = {
    "冀南": trades_jinan.parse_jinan_trades,
    "浙江": trades_zhejiang.parse_zhejiang_trades,
    "山东": trades_shandong.parse_shandong_trades,      # needs ratio_df arg
    "安徽": trades_anhui.parse_anhui_trades,
}

LOAD_PARSERS = {
    "浙江": trades_zhejiang.parse_zhejiang_load,
    "山东": trades_shandong.parse_shandong_load,
}

INVOICE_GLOBS = {   # province -> (glob relative to root, parser)
    "冀南": ("冀南/月结算单/*.pdf", invoice_jinan.parse_jinan_invoice),
    "浙江": ("浙江/月结算单/*.pdf", invoice_zhejiang.parse_zhejiang_invoice),
    "山东": ("山东/2026*/景融/*结算单.pdf", invoice_shandong_pdf.parse_shandong_pdf_invoice),
    "安徽": ("安徽/结算单/*.pdf", invoice_anhui.parse_anhui_invoice),
    # 江苏/<m>月/: 1-7 月 结算单.pdf, 8 月 核对单（月结算）.xlsx (日清分/ subfolder not matched)
    "江苏": ("江苏/*月/*结算*", invoice_jiangsu.parse_jiangsu_invoice),
    "上海": ("上海*/上海*结算单/*结算单*.pdf", invoice_shanghai.parse_shanghai_invoice),
    # 广东/<m>月/: main bill + 环境权益/绿电 bill; parser merges the green one (returns None for it)
    "广东": ("广东/*月/*.pdf", invoice_guangdong.parse_guangdong_invoice),
    "广西": ("广西/*月/*SD0403_*.xlsx", invoice_guangxi.parse_guangxi_invoice),
    # Jan-Feb '...中长期(2024起)结算单.pdf', Mar+ '...-结算依据.pdf' (Mar file name truncated)
    "福建": ("福建/月度结算单/*.pdf", invoice_fujian.parse_fujian_invoice),
}
