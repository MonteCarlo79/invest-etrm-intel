"""
Daily BESS Market Ranking report for Mengxi (Inner Mongolia) market.

Plant list is read from OneDrive data/电站.xlsx — no station_master dependency.
New-BESS detection has been moved to mengxi_bess_screener.py.

Schedule: daily at 23:00 UTC (07:00 Beijing UTC+8).
"""
from __future__ import annotations

import io
import logging
from datetime import date, timedelta
from typing import Optional

# ── Capacity compensation rates ───────────────────────────────────────────────
# Assets with zero compensation (no 350元/MWh eligibility)
_ZERO_COMP_PLANTS: frozenset[str] = frozenset([
    "大航都林储能电站",
    "大航额日和图储能电站",
    "景通红丰储能电站",  # 远景 3.35MW (asset-risk 乌兰察布储能) — no compensation (Dipeng 2026-11-11)
])

# Assets with explicit 280元/MWh compensation (2026-11-11 list confirmed by Dipeng:
# post-2025-11-10 projects absent from 独立新型储能电站名单 → 280, not 350)
_280_COMP_PLANTS: frozenset[str] = frozenset([
    "荣鑫地房子储能电站",
    "华腾南园储能电站",
    "旭纯哈乐储能电站",
    "旭纯哈乐储能电站二",
    "烨荣晟储能电站",
    "明阳把栅储能电站",
    "蒙能翁贡储能电站",
    "国能托清储能电站",
    "景敖乌珠日储能电站",
    "盛德二登图储能电站",
])

# Listed stations with a self-declared rate ≠ 350 (独立新型储能电站名单, 元/kWh ×1000;
# Dipeng approved 2026-11-11). 巴能 effective 2025-12-11 — precedes every report date.
_PLANT_COMP_RATES: dict[str, float] = {
    "协鑫石拐储能电站": 335.0,  # #4 协鑫石拐区 10万kW/40万kWh, 0.335
    "巴能峰塔储能电站": 300.0,  # #14 乌拉特中旗德岭山 500kV 电网侧, 巴能, 0.30
}

# Assets joining the market after this date (and before 2027-01-01) get 280元/MWh.
# 2026-11-01: boundary set to 2026-01-01 per the 独立新型储能电站名单 rule —
# listed stations 350; COD after 2026-01-01 and unlisted → 280 by default
# (knowledge/mengxi/cap_payment_list.md).
_NEW_ASSET_COMP_CUTOFF = date(2026, 1, 1)
_NEW_ASSET_COMP_END    = date(2027, 1, 1)
_DEFAULT_COMP_RATE     = 350.0
_NEW_COMP_RATE         = 280.0

import pandas as pd
import psycopg2

logger = logging.getLogger(__name__)

# ── Ranking SQL ───────────────────────────────────────────────────────────────
# Scoped to the plant_names list supplied by caller (from 电站.xlsx).
# No station_master dependency — owner/mw are merged in Python afterwards.
# HAVING filter ensures only assets with both charge AND discharge are included.

_RANKING_SQL = """
WITH raw_data AS (
    SELECT
        e.plant_name,
        date_trunc('month', e.datetime)::date                                           AS month,
        SUM(CASE WHEN e.cleared_energy_mwh > 0
                 THEN e.cleared_energy_mwh * e.cleared_price ELSE 0 END) / 4           AS discharge_rev,
        SUM(CASE WHEN e.cleared_energy_mwh < 0
                 THEN -e.cleared_energy_mwh * e.cleared_price ELSE 0 END) / 4          AS charge_cost,
        SUM(CASE WHEN e.cleared_energy_mwh > 0
                 THEN e.cleared_energy_mwh ELSE 0 END) / 4                             AS discharge_mwh,
        COUNT(DISTINCT e.datetime::date)                                                AS days,
        MAX(e.cleared_energy_mwh)                                                       AS max_energy,
        MIN(e.cleared_energy_mwh)                                                       AS min_energy
    FROM marketdata.md_id_cleared_energy e
    WHERE e.data_date >= %(start)s
      AND e.data_date <  %(end_excl)s
      AND e.plant_name = ANY(%(plant_names)s)
    GROUP BY e.plant_name, date_trunc('month', e.datetime)::date
),
raw AS (
    SELECT
        plant_name,
        SUM(discharge_rev)  AS discharge_rev,
        SUM(charge_cost)    AS charge_cost,
        SUM(discharge_mwh)  AS discharge_mwh,
        SUM(days)           AS days,
        MAX(max_energy)     AS max_energy
    FROM raw_data
    GROUP BY plant_name
    HAVING MAX(max_energy) > 0
       AND MIN(min_energy) < 0
)
SELECT
    plant_name,
    discharge_rev,
    charge_cost,
    discharge_mwh,
    days::int  AS days,
    max_energy
FROM raw
"""


_BESS_EXCEL_PATH = "etrm/bess-platform/data/电站.xlsx"


def _read_bess_list_from_onedrive(onedrive_client) -> list[dict]:
    """Download 电站.xlsx from OneDrive and return list of {plant_name, owner, mw}.

    Expected columns (0-indexed):
      0: ID, 1: 储能电站名称 (plant_name), 3: 省份, 4: 位置,
      5: 业主 (owner), 6: 运营方, 7: 装机MW (mw), 8: 装机容量MWh
    """
    raw = onedrive_client.read_file_by_path(_BESS_EXCEL_PATH)

    wb = __import__("openpyxl").load_workbook(
        io.BytesIO(raw), read_only=True, data_only=True
    )
    ws = wb.active
    plants = []
    first_row = True
    for row in ws.iter_rows(values_only=True):
        if first_row:
            first_row = False
            continue  # skip header
        plant_name = row[1] if len(row) > 1 else None
        if not plant_name:
            continue
        owner = row[5] if len(row) > 5 and row[5] else "未知"
        mw_raw = row[7] if len(row) > 7 else None
        try:
            mw = float(mw_raw) if mw_raw is not None else 0.0
        except (TypeError, ValueError):
            mw = 0.0
        plants.append({"plant_name": str(plant_name).strip(), "owner": str(owner).strip(), "mw": mw})
    wb.close()
    logger.info("Loaded %d plants from 电站.xlsx", len(plants))
    return plants


def _read_station_master(pg_url: str) -> list[dict]:
    """Load plant metadata from marketdata.station_master (owner + MW pre-screened by Claude)."""
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=10000")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT plant_name, mw, owner FROM marketdata.station_master ORDER BY plant_name")
            return [{"plant_name": r[0], "mw": float(r[1]) if r[1] else 0.0, "owner": r[2] or "未知"}
                    for r in cur.fetchall()]
    finally:
        conn.close()


def _query(pg_url: str, start: date, end_excl: date, plant_names: list[str]) -> pd.DataFrame:
    # 10-minute timeout — YTD queries on a 7 GB table need headroom
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=600000")
    try:
        df = pd.read_sql_query(
            _RANKING_SQL,
            conn,
            params={"start": start, "end_excl": end_excl, "plant_names": plant_names},
        )
    finally:
        conn.close()
    return df


def _query_first_seen(pg_url: str, plant_names: list[str]) -> dict[str, date]:
    """Return {plant_name: first_data_date} for each plant."""
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=60000")
    try:
        df = pd.read_sql_query(
            "SELECT plant_name, MIN(data_date)::date AS first_seen "
            "FROM marketdata.md_id_cleared_energy "
            "WHERE plant_name = ANY(%(names)s) "
            "GROUP BY plant_name",
            conn,
            params={"names": plant_names},
        )
    finally:
        conn.close()
    return {row["plant_name"]: row["first_seen"] for _, row in df.iterrows()}


def _resolve_comp_rate(plant_name: str, first_seen: Optional[date], report_date: date) -> float:
    """Return the capacity compensation rate (元/MWh) for a plant."""
    if plant_name in _ZERO_COMP_PLANTS:
        return 0.0
    if plant_name in _PLANT_COMP_RATES:
        return _PLANT_COMP_RATES[plant_name]
    if plant_name in _280_COMP_PLANTS:
        return _NEW_COMP_RATE
    if (
        first_seen is not None
        and first_seen > _NEW_ASSET_COMP_CUTOFF
        and report_date < _NEW_ASSET_COMP_END
    ):
        return _NEW_COMP_RATE
    return _DEFAULT_COMP_RATE


def _apply_comp(df: pd.DataFrame, first_seen_map: dict[str, date], report_date: date) -> pd.DataFrame:
    """Add comp_yuan column to a raw query result DataFrame."""
    if df.empty:
        df["comp_yuan"] = 0.0
        return df
    rates = df["plant_name"].map(
        lambda name: _resolve_comp_rate(name, first_seen_map.get(name), report_date)
    )
    df = df.copy()
    df["comp_yuan"] = rates * df["discharge_mwh"]
    return df


# ── Nodal PF value computation ────────────────────────────────────────────────

_NODAL_PRICES_SQL = """
SELECT plant_name, datetime, cleared_price
FROM marketdata.md_id_cleared_energy
WHERE data_date >= %(start)s
  AND data_date <  %(end_excl)s
  AND plant_name = ANY(%(plant_names)s)
ORDER BY plant_name, datetime
"""


def _query_nodal_prices(
    pg_url: str, plant_names: list[str], start: date, end_excl: date
) -> pd.DataFrame:
    """Fetch 15-min cleared prices for the given plants and date window."""
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=600000")
    try:
        df = pd.read_sql_query(
            _NODAL_PRICES_SQL,
            conn,
            params={"start": start, "end_excl": end_excl, "plant_names": plant_names},
        )
        # psycopg2 returns NUMERIC columns as Python Decimal objects; cast to float64
        # so numpy operations inside the MILP engine work correctly.
        if "cleared_price" in df.columns:
            df["cleared_price"] = df["cleared_price"].astype(float)
        return df
    finally:
        conn.close()


def _compute_nodal_pf_ranks(
    prices_df: pd.DataFrame,
    rte: float = 0.85,
    overall_timeout_s: float = 300.0,
) -> dict[str, dict]:
    """
    Run perfect-foresight MILP for each plant in prices_df (both 2h and 4h durations).
    Returns {plant_name: {"score_2h", "score_4h", "rank_2h", "rank_4h", "n_days"}}.

    score_2h / score_4h = CNY / MWh_installed / day (normalised per MW, per duration).
    Parallelised across plants with ThreadPoolExecutor.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from services.bess_map.optimisation_engine import compute_dispatch_from_15min_prices

    if prices_df.empty:
        return {}

    def _compute_plant(plant_name: str, group: pd.DataFrame) -> tuple[str, float, float, int]:
        prices_s = group.set_index("datetime")["cleared_price"].sort_index()
        n_days = prices_s.index.normalize().nunique()
        try:
            _, profit_2h = compute_dispatch_from_15min_prices(
                prices_s, power_mw=1.0, duration_h=2.0, roundtrip_eff=rte,
                ramp_rate_pct_per_min=3.3,  # 蒙西 operator ramp limit (per user 2026-08-30)
                max_cycles_per_day=1.5,  # 蒙西 operator cycle cap (per user 2026-09-02)
            )
            _, profit_4h = compute_dispatch_from_15min_prices(
                prices_s, power_mw=1.0, duration_h=4.0, roundtrip_eff=rte,
                ramp_rate_pct_per_min=3.3,  # 蒙西 operator ramp limit (per user 2026-08-30)
                max_cycles_per_day=1.5,  # 蒙西 operator cycle cap (per user 2026-09-02)
            )
            score_2h = float(profit_2h.sum()) / (2.0 * max(n_days, 1))
            score_4h = float(profit_4h.sum()) / (4.0 * max(n_days, 1))
        except Exception as exc:
            logger.warning("Nodal PF compute failed for %s: %s", plant_name, exc)
            return plant_name, float("nan"), float("nan"), n_days
        return plant_name, score_2h, score_4h, n_days

    plant_groups = [(name, grp) for name, grp in prices_df.groupby("plant_name")]
    raw_scores: dict[str, tuple[float, float, int]] = {}

    import concurrent.futures as _cf
    # Use wait() + shutdown(wait=False) so that slow MILP threads don't block
    # the executor context-manager's implicit shutdown(wait=True).
    executor = ThreadPoolExecutor(max_workers=8)
    try:
        fut_map = {
            executor.submit(_compute_plant, name, grp): name
            for name, grp in plant_groups
        }
        done, not_done = _cf.wait(fut_map, timeout=overall_timeout_s)
        if not_done:
            logger.warning(
                "Nodal PF: %d/%d plants timed out after %.0fs — skipping",
                len(not_done), len(fut_map), overall_timeout_s,
            )
        for future in done:
            pname = fut_map[future]
            try:
                name, s2h, s4h, nd = future.result()
            except Exception as exc:
                logger.warning("Nodal PF failed for %s: %s", pname, exc)
                continue
            if not (pd.isna(s2h) or pd.isna(s4h)):
                raw_scores[name] = (s2h, s4h, nd)
    finally:
        executor.shutdown(wait=False)  # don't block — slow threads run in background

    if not raw_scores:
        return {}

    sorted_2h = sorted(raw_scores, key=lambda p: raw_scores[p][0], reverse=True)
    sorted_4h = sorted(raw_scores, key=lambda p: raw_scores[p][1], reverse=True)
    rank_2h = {p: i + 1 for i, p in enumerate(sorted_2h)}
    rank_4h = {p: i + 1 for i, p in enumerate(sorted_4h)}

    return {
        p: {
            "score_2h": raw_scores[p][0],
            "score_4h": raw_scores[p][1],
            "n_days":   raw_scores[p][2],
            "rank_2h":  rank_2h[p],
            "rank_4h":  rank_4h[p],
        }
        for p in raw_scores
    }


def _enrich_and_rank(
    raw_df: pd.DataFrame,
    plant_list: list[dict],
    nodal_ranks: Optional[dict[str, dict]] = None,
    annual_ranks_4h: Optional[dict[str, int]] = None,
    nodal_impact: Optional[dict[str, int]] = None,
) -> pd.DataFrame:
    """Merge DB result with plant metadata, compute rank, and attach nodal PF ranks."""
    if raw_df.empty:
        return raw_df

    plant_df = pd.DataFrame(plant_list)[["plant_name", "owner", "mw"]]
    df = raw_df.merge(plant_df, on="plant_name", how="left")
    df["owner"] = df["owner"].fillna("未知").replace("nan", "未知")
    df["mw"] = df["mw"].fillna(0.0)

    # For plants missing MW in 电站.xlsx, infer from max observed dispatch energy.
    # max_energy = MAX(cleared_energy_mwh per 15-min interval); MW ≈ max_energy * 4.
    mask_no_mw = df["mw"] == 0
    if mask_no_mw.any() and "max_energy" in df.columns:
        df.loc[mask_no_mw, "mw"] = (df.loc[mask_no_mw, "max_energy"] * 4).round().clip(lower=1)

    df = df[df["mw"] > 0].copy()
    if df.empty:
        return df

    df["profit_wan"] = (df["discharge_rev"] - df["charge_cost"] + df["comp_yuan"]) / 10000.0
    df["installed_mwh"] = df["mw"] * 4
    df["score"] = df.apply(
        lambda r: (r["profit_wan"] * 10000) / (r["installed_mwh"] * r["days"])
        if r["installed_mwh"] > 0 and r["days"] > 0 else None,
        axis=1,
    )
    df = df.sort_values("score", ascending=False, na_position="last").reset_index(drop=True)
    df.insert(0, "rank", range(1, len(df) + 1))
    df["mw"] = df["mw"].astype(int)
    df["profit_wan"] = df["profit_wan"].round(1)
    df["score"] = df["score"].round(4)

    # Attach nodal PF ranks (period-specific)
    if nodal_ranks:
        df["nodal_rank_2h"] = df["plant_name"].map(
            lambda n: nodal_ranks[n]["rank_2h"] if n in nodal_ranks else None
        )
        df["nodal_rank_4h"] = df["plant_name"].map(
            lambda n: nodal_ranks[n]["rank_4h"] if n in nodal_ranks else None
        )
    else:
        df["nodal_rank_2h"] = None
        df["nodal_rank_4h"] = None

    # Attach 2025 full-year 4h nodal rank (pre-computed, same for all periods)
    df["annual_rank_4h"] = df["plant_name"].map(
        lambda n: annual_ranks_4h.get(n) if annual_ranks_4h else None
    )

    # Attach nodal impact delta: 2026 YTD nodal rank − 2025 annual nodal rank
    # Positive = node degraded (rank number rose); negative = node improved
    df["nodal_impact"] = df["plant_name"].map(
        lambda n: nodal_impact.get(n) if nodal_impact else None
    )

    return df[["rank", "plant_name", "owner", "mw", "profit_wan", "score", "days",
               "nodal_rank_2h", "nodal_rank_4h", "annual_rank_4h", "nodal_impact"]]


# ── PDF generation ────────────────────────────────────────────────────────────

def _cap_str(df: pd.DataFrame) -> str:
    """Return ' / X.XX GW / X.XX GWh' capacity string from a ranked df, or ''."""
    if df.empty or "mw" not in df.columns:
        return ""
    mw = float(df["mw"].sum())
    if mw <= 0:
        return ""
    return f" / {mw/1000:.2f} GW / {mw*4/1000:.2f} GWh"


def _generate_pdf(
    yesterday_df: pd.DataFrame,
    month_df: pd.DataFrame,
    ytd_df: pd.DataFrame,
    report_date: date,
    total_mw: float = 0.0,
    nodal_monthly_df: Optional[pd.DataFrame] = None,
) -> bytes:
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.platypus import (
        SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, HRFlowable, PageBreak,
    )
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.cidfonts import UnicodeCIDFont

    pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
    F = "STSong-Light"

    ENVISION_BG   = colors.HexColor("#28a745")
    ENVISION_FG   = colors.white
    HEADER_BG     = colors.HexColor("#1f3b63")
    ALT_ROW       = colors.HexColor("#f0f4fa")
    GREEN_TEXT    = colors.HexColor("#1a7a1a")
    RED_TEXT      = colors.HexColor("#b30000")

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf, pagesize=A4,
        leftMargin=12*mm, rightMargin=12*mm,
        topMargin=12*mm, bottomMargin=12*mm,
    )

    def _ps(name, size, **kw):
        return ParagraphStyle(f"{name}_{id(buf)}", fontName=F, fontSize=size, **kw)

    title_s  = _ps("t",    16, alignment=1, spaceAfter=4)
    sub_s    = _ps("sub",   8, alignment=1, textColor=colors.grey, spaceAfter=2)
    legend_s = _ps("leg",   8, textColor=ENVISION_BG, spaceAfter=6)
    h2_s     = _ps("h2",   11, spaceBefore=8, spaceAfter=3,
                   textColor=colors.HexColor("#1f3b63"))
    note_s   = _ps("n",     7, textColor=colors.grey, spaceAfter=4)

    # 11 columns — fit A4 (186mm printable)
    # Total: 10+40+24+12+18+16+12+14+14+14+12 = 186mm
    COL_HDR = ["排名", "项目名称", "业主", "MW", "总收益(万元)", "收益/MWh/天", "天数",
               "2h节点排名", "4h节点排名", "2025年4h", "节点影响"]
    COL_W   = [10*mm, 40*mm, 24*mm, 12*mm, 18*mm, 16*mm, 12*mm, 14*mm, 14*mm, 14*mm, 12*mm]

    def _nodal_cell(val) -> str:
        """Format a nodal rank value.  Negative = proxy-inferred (shown as ~#N)."""
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return "—"
        iv = int(val)
        if iv < 0:
            return f"~#{-iv}"
        return f"#{iv}"

    def _impact_cell(val) -> str:
        """Format a nodal impact delta.  ↓N = degraded (red); ↑N = improved (green); = = unchanged."""
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return "—"
        iv = int(val)
        if iv > 0:
            return f"↓{iv}"
        if iv < 0:
            return f"↑{-iv}"
        return "="

    def _build_table(df: pd.DataFrame):
        sub = df.reset_index(drop=True)
        rows = [COL_HDR]
        for _, r in sub.iterrows():
            rows.append([
                str(r["rank"]),
                str(r["plant_name"]),
                str(r["owner"]),
                str(r["mw"]),
                f"{r['profit_wan']:.0f}",
                f"{r['score']:.0f}",
                str(r["days"]),
                _nodal_cell(r.get("nodal_rank_2h")),
                _nodal_cell(r.get("nodal_rank_4h")),
                _nodal_cell(r.get("annual_rank_4h")),
                _impact_cell(r.get("nodal_impact")),
            ])

        cmds = [
            ("FONTNAME",      (0, 0), (-1, -1), F),
            ("FONTSIZE",      (0, 0), (-1, -1), 7),
            ("BACKGROUND",    (0, 0), (-1,  0), HEADER_BG),
            ("TEXTCOLOR",     (0, 0), (-1,  0), colors.white),
            ("FONTSIZE",      (0, 0), (-1,  0), 7.5),
            ("ALIGN",         (0, 0), (-1, -1), "CENTER"),
            ("ALIGN",         (1, 1), (2, -1),  "LEFT"),
            ("GRID",          (0, 0), (-1, -1), 0.25, colors.lightgrey),
            ("TOPPADDING",    (0, 0), (-1, -1), 2),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ]
        for i in range(1, len(rows)):
            actual_rank_str = rows[i][0]
            actual_rank = int(actual_rank_str) if actual_rank_str.isdigit() else None
            is_envision = "远景" in rows[i][2]
            if i % 2 == 0:
                cmds.append(("BACKGROUND", (0, i), (-1, i), ALT_ROW))
            if is_envision:
                cmds += [
                    ("BACKGROUND", (0, i), (-1, i), ENVISION_BG),
                    ("TEXTCOLOR",  (0, i), (-1, i), ENVISION_FG),
                    ("FONTNAME",   (0, i), (-1, i), F),
                ]
            # Nodal rank colour coding cols 7+8 (period-specific: green=outperforms node)
            if not is_envision and actual_rank is not None:
                for col_idx in (7, 8):
                    cell_val = rows[i][col_idx]
                    if cell_val != "—":
                        try:
                            nodal_rank = int(cell_val.lstrip("#"))
                            if nodal_rank > actual_rank:
                                cmds.append(("TEXTCOLOR", (col_idx, i), (col_idx, i), GREEN_TEXT))
                            elif nodal_rank < actual_rank:
                                cmds.append(("TEXTCOLOR", (col_idx, i), (col_idx, i), RED_TEXT))
                        except ValueError:
                            pass
            # 节点影响 colour coding col 10: ↓ = degraded (red), ↑ = improved (green)
            if not is_envision:
                impact_val = rows[i][10]
                if impact_val.startswith("↓"):
                    cmds.append(("TEXTCOLOR", (10, i), (10, i), RED_TEXT))
                elif impact_val.startswith("↑"):
                    cmds.append(("TEXTCOLOR", (10, i), (10, i), GREEN_TEXT))

        t = Table(rows, colWidths=COL_W, repeatRows=1)
        t.setStyle(TableStyle(cmds))
        return t

    def _section(title: str, df: pd.DataFrame) -> list:
        elems = [Paragraph(title, h2_s)]
        if df.empty:
            elems.append(Paragraph("暂无数据（该时段无BESS充放电记录）", note_s))
        else:
            elems.append(_build_table(df))
        return elems

    def _section_nodal_monthly(ndf: pd.DataFrame) -> list:
        month_val = ndf["month"].iloc[0]
        if hasattr(month_val, "strftime"):
            month_str = month_val.strftime("%Y年%m月")
        else:
            month_str = str(month_val)[:7]

        elems = [
            Paragraph(f"蒙西BESS节点价值月度排名（{month_str}）", h2_s),
            Paragraph(
                "基于完美预见MILP套利模型　|　往返效率85%　|　每月5日更新",
                note_s,
            ),
        ]

        N_HDR = ["节点排名(2h)", "节点排名(4h)", "节点名称", "2h收益/MWh/天", "4h收益/MWh/天", "交易天数"]
        N_W   = [22*mm, 22*mm, 70*mm, 28*mm, 28*mm, 18*mm]
        n_rows = [N_HDR]
        for _, r in ndf.iterrows():
            n_rows.append([
                f"#{int(r['rank_2h'])}",
                f"#{int(r['rank_4h'])}",
                str(r["plant_name"]),
                f"{r['pf_score_2h']:.1f}",
                f"{r['pf_score_4h']:.1f}",
                str(int(r["n_days"])),
            ])

        n_cmds = [
            ("FONTNAME",      (0, 0), (-1, -1), F),
            ("FONTSIZE",      (0, 0), (-1, -1), 7),
            ("BACKGROUND",    (0, 0), (-1,  0), HEADER_BG),
            ("TEXTCOLOR",     (0, 0), (-1,  0), colors.white),
            ("ALIGN",         (0, 0), (-1, -1), "CENTER"),
            ("ALIGN",         (2, 1), (2, -1),  "LEFT"),
            ("GRID",          (0, 0), (-1, -1), 0.25, colors.lightgrey),
            ("TOPPADDING",    (0, 0), (-1, -1), 2),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ]
        for i in range(1, len(n_rows)):
            if i % 2 == 0:
                n_cmds.append(("BACKGROUND", (0, i), (-1, i), ALT_ROW))

        nt = Table(n_rows, colWidths=N_W, repeatRows=1)
        nt.setStyle(TableStyle(n_cmds))
        elems.append(nt)
        elems.append(Paragraph(
            "节点价值：完美预见MILP套利收益 ÷ (装机容量MWh × 天数)，单位CNY/MWh/天。"
            "2h = 0.5C电池；4h = 0.25C电池。数据来源：蒙西集中式现货市场出清数据。",
            note_s,
        ))
        return elems

    yesterday_str = report_date.strftime("%Y-%m-%d")
    month_start   = report_date.replace(day=1).strftime("%Y-%m-%d")
    ytd_start     = report_date.replace(month=1, day=1).strftime("%Y-%m-%d")
    latest_label  = f"最新（{yesterday_str}）"

    n_y  = len(yesterday_df)
    n_m  = len(month_df)
    n_y2 = len(ytd_df)

    capacity_str = ""
    if total_mw > 0:
        total_gw  = total_mw / 1000
        total_gwh = total_mw * 4 / 1000
        capacity_str = f"　　合计装机 {total_gw:.2f} GW / {total_gwh:.2f} GWh"

    story = [
        Paragraph("蒙西BESS市场排名日报", title_s),
        Paragraph(f"报告日期：{yesterday_str}　　共收录 {max(n_y, n_m, n_y2)} 个BESS项目{capacity_str}", sub_s),
        Paragraph("▲ 绿色行 = 远景能源（Envision Energy）旗下资产", legend_s),
        HRFlowable(width="100%", thickness=0.5, color=colors.HexColor("#aaaaaa")),
    ]

    story += _section(
        f"📅 {latest_label}排名　共 {n_y} 个 BESS{_cap_str(yesterday_df)}",
        yesterday_df,
    )

    story += [PageBreak()]
    story += _section(
        f"📆 本月排名（{month_start} ～ {yesterday_str}）　共 {n_m} 个 BESS{_cap_str(month_df)}",
        month_df,
    )

    story += [PageBreak()]
    story += _section(
        f"📊 年度排名（{ytd_start} ～ {yesterday_str}）　共 {n_y2} 个 BESS{_cap_str(ytd_df)}",
        ytd_df,
    )

    # Monthly nodal ranking page (static, refreshed on 5th of each month)
    if nodal_monthly_df is not None and not nodal_monthly_df.empty:
        story += [PageBreak()]
        story += _section_nodal_monthly(nodal_monthly_df)

    story += [
        Spacer(1, 4*mm),
        HRFlowable(width="100%", thickness=0.3, color=colors.lightgrey),
        Paragraph(
            "排名指标：收益/MWh/天 = (放电收入 − 充电成本 + 容量补偿) ÷ (装机容量MWh × 天数)，"
            "假设储能时长4小时。单位：万元/MWh/天。",
            note_s,
        ),
        Paragraph(
            "容量补偿标准：350元/MWh（独立新型储能电站名单内项目）；335元/MWh（协鑫石拐）、300元/MWh（巴能峰塔）（名单内自主申报标准）；"
            "280元/MWh（2026年1月1日后并网且不在名单的项目，及已确认适用280的电站）；"
            "0元/MWh（大航都林、大航额日和图——非独立储能；景通红丰——不享受补偿）。",
            note_s,
        ),
        Paragraph(
            "价格说明：放电收入采用15分钟节点内日出清电价；充电成本采用同节点小时均价。",
            note_s,
        ),
        Paragraph(
            "节点排名：2h/4h节点排名基于对应时段完美预见MILP套利，往返效率85%，仅限报告内储能互排。"
            "绿色 = 实际排名优于节点排名（超越地理优势）；红色 = 低于节点排名（未充分利用地理优势）。",
            note_s,
        ),
        Paragraph(
            "2025年4h：2025年全年4小时完美预见节点价值排名（预计算，每年1月1日更新）。",
            note_s,
        ),
        Paragraph(
            "节点影响：2026年累计4h节点排名 − 2025年4h节点排名。"
            "↓N（红色）= 节点因新建BESS竞争而退化N位；↑N（绿色）= 节点相对改善N位。",
            note_s,
        ),
    ]

    doc.build(story)
    return buf.getvalue()


# ── Monthly nodal PF job ──────────────────────────────────────────────────────

def _previous_calendar_month(today: date) -> tuple[date, date]:
    """Return (month_start, month_end_excl) for the calendar month before today."""
    if today.month == 1:
        start = date(today.year - 1, 12, 1)
        end_excl = date(today.year, 1, 1)
    else:
        start = date(today.year, today.month - 1, 1)
        end_excl = date(today.year, today.month, 1)
    return start, end_excl


def _query_nodal_monthly_df(pg_url: str) -> pd.DataFrame:
    """Read the latest available month from reports.nodal_pf_monthly.
    Returns empty DataFrame if the table does not exist or has no rows.
    """
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        return pd.read_sql_query(
            """
            SELECT month, plant_name, pf_score_2h, pf_score_4h, rank_2h, rank_4h, n_days
            FROM reports.nodal_pf_monthly
            WHERE month = (SELECT MAX(month) FROM reports.nodal_pf_monthly)
            ORDER BY rank_2h
            """,
            conn,
        )
    except Exception as exc:
        logger.warning("Could not read reports.nodal_pf_monthly: %s", exc)
        return pd.DataFrame()
    finally:
        conn.close()


def _query_nodal_annual_ranks(pg_url: str, year: int) -> dict[str, int]:
    """Return {plant_name: rank_4h} for the given year from reports.nodal_pf_annual.

    Proxy-based entries (proxy_plant_name IS NOT NULL) are returned with a negative
    rank value so callers can distinguish them: abs(rank) is the rank, sign < 0 means
    inferred via nodal peer.  Returns empty dict if the table does not exist.
    """
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT plant_name, rank_4h, proxy_plant_name "
                "FROM reports.nodal_pf_annual WHERE year = %s",
                (year,),
            )
            result = {}
            for plant_name, rank_4h, proxy in cur.fetchall():
                if rank_4h is None:
                    continue
                # Negative rank signals proxy-inferred value to the caller
                result[plant_name] = -rank_4h if proxy else rank_4h
            return result
    except Exception as exc:
        logger.warning("Could not read reports.nodal_pf_annual for %d: %s", year, exc)
        return {}
    finally:
        conn.close()


def _query_nodal_pf_daily_ranks(pg_url: str, start: "date", end_excl: "date") -> dict[str, dict]:
    """Read pre-computed daily PF scores from reports.nodal_pf_daily and return ranked dict.

    Aggregates daily score_2h / score_4h (average across the window), then ranks plants
    by descending score.  Returns {} if the table doesn't exist or has no rows for the period.
    Returns {plant_name: {score_2h, score_4h, rank_2h, rank_4h, n_days}}.
    """
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        df = pd.read_sql_query(
            """
            SELECT plant_name,
                   AVG(score_2h)  AS score_2h,
                   AVG(score_4h)  AS score_4h,
                   COUNT(*)       AS n_days
            FROM reports.nodal_pf_daily
            WHERE data_date >= %(start)s AND data_date < %(end_excl)s
              AND score_4h IS NOT NULL
            GROUP BY plant_name
            """,
            conn,
            params={"start": start, "end_excl": end_excl},
        )
    except Exception as exc:
        logger.debug("_query_nodal_pf_daily_ranks: table missing or error: %s", exc)
        return {}
    finally:
        conn.close()

    if df.empty:
        return {}

    df["rank_4h"] = df["score_4h"].rank(ascending=False, method="min").astype(int)
    df["rank_2h"] = df["score_2h"].rank(ascending=False, method="min").astype(int)
    return {
        row["plant_name"]: {
            "score_2h": float(row["score_2h"]),
            "score_4h": float(row["score_4h"]),
            "rank_2h":  int(row["rank_2h"]),
            "rank_4h":  int(row["rank_4h"]),
            "n_days":   int(row["n_days"]),
        }
        for _, row in df.iterrows()
    }


def compute_and_store_nodal_pf_daily(
    pg_url: str,
    data_date: "date",
    plant_names: list[str],
    rte: float = 0.85,
    milp_timeout_s: float = 120.0,
) -> int:
    """Compute perfect-foresight 2h/4h BESS scores for all plants on *data_date* and
    upsert into reports.nodal_pf_daily.

    Single-day MILP is very fast (~96 intervals), so 40 plants finish in seconds.
    Designed to be called nightly (22:30 UTC) before the 23:00 UTC ranking report.
    Returns number of plants stored.
    """
    from concurrent.futures import ThreadPoolExecutor, wait as _wait
    from services.bess_map.optimisation_engine import compute_dispatch_from_15min_prices

    prices_df = _query_nodal_prices(pg_url, plant_names, data_date, data_date + timedelta(days=1))
    if prices_df.empty:
        logger.warning("compute_nodal_pf_daily: no price data for %s", data_date)
        return 0

    def _compute_one(plant_name: str, group: pd.DataFrame):
        prices_s = group.set_index("datetime")["cleared_price"].sort_index()
        n_days = prices_s.index.normalize().nunique()
        try:
            _, p2h = compute_dispatch_from_15min_prices(
                prices_s, power_mw=1.0, duration_h=2.0, roundtrip_eff=rte,
                ramp_rate_pct_per_min=3.3,  # 蒙西 operator ramp limit (per user 2026-08-30)
                max_cycles_per_day=1.5,  # 蒙西 operator cycle cap (per user 2026-09-02)
            )
            _, p4h = compute_dispatch_from_15min_prices(
                prices_s, power_mw=1.0, duration_h=4.0, roundtrip_eff=rte,
                ramp_rate_pct_per_min=3.3,  # 蒙西 operator ramp limit (per user 2026-08-30)
                max_cycles_per_day=1.5,  # 蒙西 operator cycle cap (per user 2026-09-02)
            )
            score_2h = float(p2h.sum()) / (2.0 * max(n_days, 1))
            score_4h = float(p4h.sum()) / (4.0 * max(n_days, 1))
            return plant_name, score_2h, score_4h
        except Exception as exc:
            logger.warning("Daily PF compute failed for %s on %s: %s", plant_name, data_date, exc)
            return None

    executor = ThreadPoolExecutor(max_workers=8)
    try:
        fut_map = {
            executor.submit(_compute_one, name, grp): name
            for name, grp in prices_df.groupby("plant_name")
        }
        done, not_done = _wait(fut_map, timeout=milp_timeout_s)
        if not_done:
            logger.warning(
                "compute_nodal_pf_daily: %d plants timed out on %s", len(not_done), data_date
            )
    finally:
        executor.shutdown(wait=False)

    rows = [fut.result() for fut in done if fut.result() is not None]
    if not rows:
        return 0

    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS reports.nodal_pf_daily (
                    data_date   DATE        NOT NULL,
                    plant_name  TEXT        NOT NULL,
                    score_2h    FLOAT,
                    score_4h    FLOAT,
                    computed_at TIMESTAMPTZ DEFAULT NOW(),
                    PRIMARY KEY (data_date, plant_name)
                )
            """)
            for plant_name, score_2h, score_4h in rows:
                cur.execute(
                    """
                    INSERT INTO reports.nodal_pf_daily
                        (data_date, plant_name, score_2h, score_4h)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (data_date, plant_name) DO UPDATE SET
                        score_2h    = EXCLUDED.score_2h,
                        score_4h    = EXCLUDED.score_4h,
                        computed_at = NOW()
                    """,
                    (data_date, plant_name, score_2h, score_4h),
                )
        conn.commit()
    finally:
        conn.close()

    logger.info("Nodal PF daily: stored %d plants for %s", len(rows), data_date)
    return len(rows)


def _resolve_nodal_proxies(
    pg_url: str,
    missing_plants: list[str],
    year_start: "date",
    year_end_excl: "date",
) -> dict[str, str]:
    """
    For each plant in *missing_plants* that has no price data in the target year,
    find a nodal peer from marketdata.inner_mongolia_nodal_clusters that DOES have
    data and return a mapping {original_plant -> proxy_plant}.

    Uses the most recent cluster run (highest end_date) so the node assignments
    reflect the current market topology.
    """
    if not missing_plants:
        return {}
    # Use a long timeout — this is a background backfill task
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=120000")
    try:
        with conn.cursor() as cur:
            # Latest cluster run
            cur.execute("""
                SELECT start_date, end_date
                FROM marketdata.inner_mongolia_nodal_clusters
                ORDER BY end_date DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            if not row:
                logger.warning("Nodal proxy: inner_mongolia_nodal_clusters is empty")
                return {}
            clust_start, clust_end = row

            # Load cluster assignments for all plants in that run
            cur.execute("""
                SELECT plant_name, cluster_id
                FROM marketdata.inner_mongolia_nodal_clusters
                WHERE start_date = %s AND end_date = %s
            """, (clust_start, clust_end))
            plant_to_cluster: dict[str, int] = {r[0]: r[1] for r in cur.fetchall()}

        # Build cluster → [plants] index
        from collections import defaultdict
        cluster_to_plants: dict[int, list[str]] = defaultdict(list)
        for p, c in plant_to_cluster.items():
            cluster_to_plants[c].append(p)

        # Collect all candidate peers across all missing plants in one batch query
        all_peers: set[str] = set()
        missing_to_peers: dict[str, list[str]] = {}
        for plant in missing_plants:
            cid = plant_to_cluster.get(plant)
            if cid is None:
                logger.warning("Nodal proxy: %s not found in cluster table", plant)
                continue
            peers = [p for p in cluster_to_plants[cid] if p != plant]
            if not peers:
                logger.warning("Nodal proxy: %s has no peers in cluster %d", plant, cid)
                continue
            missing_to_peers[plant] = peers
            all_peers.update(peers)

        if not all_peers:
            return {}

        # Single query: which of all candidate peers have data in the target year?
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT plant_name
                FROM marketdata.md_id_cleared_energy
                WHERE data_date >= %s AND data_date < %s
                  AND plant_name = ANY(%s)
            """, (year_start, year_end_excl, list(all_peers)))
            peers_with_data: set[str] = {r[0] for r in cur.fetchall()}

        proxy_map: dict[str, str] = {}
        for plant, peers in missing_to_peers.items():
            cid = plant_to_cluster[plant]
            available = [p for p in peers if p in peers_with_data]
            if available:
                proxy_map[plant] = available[0]
                logger.info("Nodal proxy: %s → %s (cluster %d)", plant, available[0], cid)
            else:
                logger.warning(
                    "Nodal proxy: %s — no peer in cluster %d has %d data",
                    plant, cid, year_start.year,
                )
        return proxy_map
    finally:
        conn.close()


def compute_and_store_nodal_pf_annual(
    pg_url: str,
    year: int,
    plant_names: list[str],
    progress_cb=None,          # optional: callable(done: int, total: int, plant_name: str)
) -> None:
    """
    Compute 4h perfect-foresight BESS values for the given year for the supplied
    plant list (internal BESS assets only — ranked among themselves) and upsert
    results into reports.nodal_pf_annual.

    Plants that have no direct price data for *year* are resolved via nodal-cluster
    peers from marketdata.inner_mongolia_nodal_clusters.  The proxy plant's prices
    are used to compute the hypothetical score; proxy_plant_name is recorded so the
    PDF can distinguish direct from inferred values.

    Designed to be run once per year (auto-scheduled 1 Jan at 02:00 UTC for the
    prior year, or triggered manually via /backfill-annual Feishu command).
    """
    year_start    = date(year, 1, 1)
    year_end_excl = date(year + 1, 1, 1)
    logger.info("Nodal PF annual: computing %d for %d plants", year, len(plant_names))

    prices_df = _query_nodal_prices(pg_url, plant_names, year_start, year_end_excl)

    # Identify plants with no direct data and resolve proxies
    plants_with_data = set(prices_df["plant_name"].unique()) if not prices_df.empty else set()
    missing = [p for p in plant_names if p not in plants_with_data]
    proxy_map: dict[str, str] = {}  # original → proxy
    if missing:
        logger.info("Nodal PF annual: %d plants missing %d data — resolving via cluster peers",
                    len(missing), year)
        proxy_map = _resolve_nodal_proxies(pg_url, missing, year_start, year_end_excl)
        if proxy_map:
            proxy_plants = list(set(proxy_map.values()))
            proxy_prices = _query_nodal_prices(pg_url, proxy_plants, year_start, year_end_excl)
            # Re-label proxy prices as the original plant names
            proxy_rows = []
            for orig, proxy in proxy_map.items():
                chunk = proxy_prices[proxy_prices["plant_name"] == proxy].copy()
                if not chunk.empty:
                    chunk["plant_name"] = orig
                    proxy_rows.append(chunk)
            if proxy_rows:
                prices_df = pd.concat([prices_df] + proxy_rows, ignore_index=True)

    if prices_df.empty:
        logger.warning("Nodal PF annual: no price data for %d (direct or proxy)", year)
        return

    # 4h only — compute ranks among the supplied plant list
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from services.bess_map.optimisation_engine import compute_dispatch_from_15min_prices

    def _compute_plant_4h(plant_name: str, group: pd.DataFrame) -> tuple[str, float, int]:
        prices_s = group.set_index("datetime")["cleared_price"].sort_index().astype(float)
        n_days = prices_s.index.normalize().nunique()
        try:
            _, profit = compute_dispatch_from_15min_prices(
                prices_s, power_mw=1.0, duration_h=4.0, roundtrip_eff=0.85,
                ramp_rate_pct_per_min=3.3,  # 蒙西 operator ramp limit (per user 2026-08-30)
                max_cycles_per_day=1.5,  # 蒙西 operator cycle cap (per user 2026-09-02)
            )
            score = float(profit.sum()) / (4.0 * max(n_days, 1))
        except Exception as exc:
            logger.warning("Annual nodal PF failed for %s: %s", plant_name, exc)
            return plant_name, float("nan"), n_days
        return plant_name, score, n_days

    raw_scores: dict[str, tuple[float, int]] = {}
    plant_groups = [(name, grp) for name, grp in prices_df.groupby("plant_name")]
    # Use as_completed() + shutdown(wait=False) to prevent blocking indefinitely
    # on slow LP solves (365 days × 35,040 time steps per plant), while still
    # reporting per-plant progress via progress_cb.
    import concurrent.futures as _cf
    _annual_timeout = 300 * (len(plant_groups) / 8 + 1)  # 5 min/plant budget
    executor = ThreadPoolExecutor(max_workers=8)
    _done_count = 0
    try:
        futures = {executor.submit(_compute_plant_4h, n, g): n for n, g in plant_groups}
        try:
            for future in _cf.as_completed(futures, timeout=_annual_timeout):
                pname = futures[future]
                _done_count += 1
                try:
                    name, score, nd = future.result()
                    if not pd.isna(score):
                        raw_scores[name] = (score, nd)
                except Exception as exc:
                    logger.warning("Annual nodal PF failed for %s: %s", pname, exc)
                if progress_cb:
                    try:
                        progress_cb(_done_count, len(plant_groups), pname)
                    except Exception:
                        pass
        except _cf.TimeoutError:
            n_remaining = len(futures) - _done_count
            logger.warning(
                "Nodal PF annual: %d/%d plants timed out after %.0fs — skipping",
                n_remaining, len(futures), _annual_timeout,
            )
    finally:
        executor.shutdown(wait=False)

    if not raw_scores:
        logger.warning("Nodal PF annual: all plants failed for %d", year)
        return

    sorted_plants = sorted(raw_scores, key=lambda p: raw_scores[p][0], reverse=True)
    ranks = {p: i + 1 for i, p in enumerate(sorted_plants)}

    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS reports.nodal_pf_annual (
                    year             INTEGER NOT NULL,
                    plant_name       TEXT    NOT NULL,
                    pf_score_4h      FLOAT,
                    rank_4h          INTEGER,
                    n_days           INTEGER,
                    proxy_plant_name TEXT,
                    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (year, plant_name)
                )
            """)
            # Add proxy_plant_name column if upgrading from an older schema
            cur.execute("""
                ALTER TABLE reports.nodal_pf_annual
                ADD COLUMN IF NOT EXISTS proxy_plant_name TEXT
            """)
            conn.commit()
            for plant_name, (score, nd) in raw_scores.items():
                proxy = proxy_map.get(plant_name)
                cur.execute("""
                    INSERT INTO reports.nodal_pf_annual
                        (year, plant_name, pf_score_4h, rank_4h, n_days, proxy_plant_name, computed_at)
                    VALUES (%s, %s, %s, %s, %s, %s, now())
                    ON CONFLICT (year, plant_name) DO UPDATE SET
                        pf_score_4h      = EXCLUDED.pf_score_4h,
                        rank_4h          = EXCLUDED.rank_4h,
                        n_days           = EXCLUDED.n_days,
                        proxy_plant_name = EXCLUDED.proxy_plant_name,
                        computed_at      = now()
                """, (year, plant_name, score, ranks[plant_name], nd, proxy))
            conn.commit()
        n_direct = len(raw_scores) - len(proxy_map)
        n_proxy  = sum(1 for p in raw_scores if p in proxy_map)
        logger.info(
            "Nodal PF annual: upserted %d rows for %d (%d direct, %d via proxy)",
            len(raw_scores), year, n_direct, n_proxy,
        )
    finally:
        conn.close()


def compute_and_store_nodal_pf_monthly(pg_url: str) -> None:
    """
    Compute perfect-foresight BESS values for all Mengxi nodes for the previous
    calendar month and upsert results into reports.nodal_pf_monthly.

    Called by Hermes APScheduler on the 5th of each month at 01:00 UTC.
    """
    today = date.today()
    month_start, month_end_excl = _previous_calendar_month(today)
    logger.info("Nodal PF monthly: computing for %s → %s", month_start, month_end_excl)

    # ── Discover all plants with data in that month ───────────────────────────
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=120000")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT plant_name FROM marketdata.md_id_cleared_energy "
                "WHERE data_date >= %s AND data_date < %s",
                (month_start, month_end_excl),
            )
            plant_names = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()

    if not plant_names:
        logger.warning("Nodal PF monthly: no plants found for %s", month_start)
        return

    logger.info("Nodal PF monthly: %d plants found", len(plant_names))

    # ── Fetch prices in batches of 50 to avoid huge single queries ────────────
    BATCH = 50
    batches = [plant_names[i:i + BATCH] for i in range(0, len(plant_names), BATCH)]
    price_chunks: list[pd.DataFrame] = []
    for idx, batch in enumerate(batches):
        logger.info("Nodal PF monthly: fetching batch %d/%d (%d plants)",
                    idx + 1, len(batches), len(batch))
        chunk = _query_nodal_prices(pg_url, batch, month_start, month_end_excl)
        price_chunks.append(chunk)
    prices_df = pd.concat(price_chunks, ignore_index=True) if price_chunks else pd.DataFrame()
    logger.info("Nodal PF monthly: total price rows fetched: %d", len(prices_df))

    # ── Run MILP ─────────────────────────────────────────────────────────────
    pf = _compute_nodal_pf_ranks(prices_df)

    if not pf:
        logger.warning("Nodal PF monthly: no results for %s", month_start)
        return

    # ── Ensure table exists and upsert rows ───────────────────────────────────
    conn = psycopg2.connect(pg_url, options="-c statement_timeout=30000")
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS reports.nodal_pf_monthly (
                    month          DATE        NOT NULL,
                    plant_name     TEXT        NOT NULL,
                    pf_score_2h    FLOAT,
                    pf_score_4h    FLOAT,
                    rank_2h        INTEGER,
                    rank_4h        INTEGER,
                    n_days         INTEGER,
                    computed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (month, plant_name)
                )
            """)
            conn.commit()

            for plant_name, vals in pf.items():
                cur.execute("""
                    INSERT INTO reports.nodal_pf_monthly
                        (month, plant_name, pf_score_2h, pf_score_4h, rank_2h, rank_4h, n_days, computed_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, now())
                    ON CONFLICT (month, plant_name) DO UPDATE SET
                        pf_score_2h = EXCLUDED.pf_score_2h,
                        pf_score_4h = EXCLUDED.pf_score_4h,
                        rank_2h     = EXCLUDED.rank_2h,
                        rank_4h     = EXCLUDED.rank_4h,
                        n_days      = EXCLUDED.n_days,
                        computed_at = now()
                """, (
                    month_start,
                    plant_name,
                    vals["score_2h"],
                    vals["score_4h"],
                    vals["rank_2h"],
                    vals["rank_4h"],
                    vals["n_days"],
                ))
            conn.commit()
        logger.info("Nodal PF monthly: upserted %d rows for %s", len(pf), month_start)
    finally:
        conn.close()


# ── Orchestration ─────────────────────────────────────────────────────────────

def _latest_data_date(pg_url: str) -> Optional[date]:
    """Return the latest date with cleared_energy data, or None if table is empty.

    Queries md_id_cleared_energy (intraday cleared prices) only — the ranking is
    based entirely on this table. Using md_da_cleared_energy caused the date to jump
    ahead by one day (DA data for tomorrow arrives before today's ID data settles),
    producing empty "latest" and "month" sections.
    """
    import time as _time
    last_exc: Exception = RuntimeError("no attempts made")
    for attempt in range(3):
        if attempt:
            _time.sleep(10)
        try:
            conn = psycopg2.connect(pg_url, options="-c statement_timeout=120000")
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT MAX(data_date) FROM marketdata.md_id_cleared_energy
                        """
                    )
                    row = cur.fetchone()
                    return row[0] if row and row[0] else None
            finally:
                conn.close()
        except Exception as exc:
            last_exc = exc
            logger.warning("_latest_data_date attempt %d failed: %s", attempt + 1, exc)
    raise last_exc


def send_daily_ranking(
    feishu,
    owner_open_id: str,
    pg_url: str,
    onedrive_client=None,
    wecom_webhook_url: Optional[str] = None,
    wecom_client=None,
    wecom_direct_uid: Optional[str] = None,
) -> None:
    """Query rankings for latest-data-date / current month / YTD, generate PDF, send to Feishu and/or WeCom."""
    from datetime import datetime, timezone, timedelta

    # ── Load plant metadata: station_master (DB) primary, 电站.xlsx fallback ──
    # station_master has Claude-screened owner + MW for all known plants.
    # 电站.xlsx provides any additional plant names not yet in station_master.
    try:
        sm_list = _read_station_master(pg_url)
        sm_by_name = {p["plant_name"]: p for p in sm_list}
        logger.info("Loaded %d plants from station_master", len(sm_list))
    except Exception as exc:
        logger.warning("Could not load station_master: %s — falling back to Excel only", exc)
        sm_by_name = {}

    excel_list: list[dict] = []
    if onedrive_client:
        try:
            excel_list = _read_bess_list_from_onedrive(onedrive_client)
        except Exception as exc:
            logger.warning("Could not read 电站.xlsx: %s", exc)

    # Merge: station_master owner/mw takes priority; Excel adds any extra plant names
    plant_map: dict[str, dict] = {}
    for p in excel_list:
        plant_map[p["plant_name"]] = p  # Excel baseline
    for name, p in sm_by_name.items():
        plant_map[name] = p  # station_master overwrites with correct owner/mw

    plant_list = list(plant_map.values())
    if not plant_list:
        logger.error("Mengxi ranking report: no plants found in station_master or 电站.xlsx")
        if feishu and owner_open_id:
            feishu.send_text(owner_open_id, "⚠️ 蒙西BESS日报失败：无法加载电站列表。")
        return

    plant_names = [p["plant_name"] for p in plant_list]

    # ── Determine report date ──────────────────────────────────────────────────
    try:
        latest = _latest_data_date(pg_url)
    except Exception as exc:
        logger.error("Mengxi ranking report: _latest_data_date failed: %s", exc)
        if feishu and owner_open_id:
            feishu.send_text(owner_open_id, f"⚠️ 蒙西BESS日报失败（获取最新日期失败）：{exc}")
        return

    if latest is None:
        logger.error("Mengxi ranking report: no data found in md_id_cleared_energy")
        if feishu and owner_open_id:
            feishu.send_text(owner_open_id, "⚠️ 蒙西BESS日报失败：数据库中暂无出清数据。")
        return

    yesterday   = latest
    month_start = yesterday.replace(day=1)
    ytd_start   = yesterday.replace(month=1, day=1)
    end_excl    = yesterday + timedelta(days=1)

    logger.info("Mengxi ranking report: computing for %s (%d plants)", yesterday, len(plant_names))

    # ── Query ──────────────────────────────────────────────────────────────────
    try:
        yesterday_raw = _query(pg_url, yesterday,    end_excl, plant_names)
        month_raw     = _query(pg_url, month_start,  end_excl, plant_names)
        ytd_raw       = _query(pg_url, ytd_start,    end_excl, plant_names)
    except Exception as exc:
        logger.error("Mengxi ranking report DB error: %s", exc, exc_info=True)
        if feishu and owner_open_id:
            feishu.send_text(owner_open_id, f"⚠️ 蒙西BESS日报失败（DB查询错误）：{exc}")
        return

    # ── Resolve per-plant compensation rates ──────────────────────────────────
    try:
        first_seen_map = _query_first_seen(pg_url, plant_names)
    except Exception as exc:
        logger.warning("Could not query first_seen dates: %s — defaulting all to 350", exc)
        first_seen_map = {}

    yesterday_raw = _apply_comp(yesterday_raw, first_seen_map, yesterday)
    month_raw     = _apply_comp(month_raw,     first_seen_map, yesterday)
    ytd_raw       = _apply_comp(ytd_raw,       first_seen_map, yesterday)

    # ── Compute per-period nodal PF ranks in parallel ─────────────────────────
    # Each section (latest/month/YTD) gets its own MILP run over the matching
    # date window so the nodal rankings reflect the correct time period.
    from concurrent.futures import ThreadPoolExecutor as _RankTPE

    def _nodal_ranks_for(start: date, end: date, milp_timeout_s: float = 300.0) -> dict[str, dict]:
        # Try pre-computed daily cache first (fast DB read, no MILP)
        try:
            cached = _query_nodal_pf_daily_ranks(pg_url, start, end)
            if cached:
                logger.info("Nodal PF [%s→%s]: using pre-computed daily cache (%d plants)",
                            start, end, len(cached))
                return cached
        except Exception as exc:
            logger.warning("Nodal PF daily cache read failed [%s→%s]: %s", start, end, exc)
        # Fall back to live MILP (may timeout for long windows)
        try:
            prices = _query_nodal_prices(pg_url, plant_names, start, end)
            return _compute_nodal_pf_ranks(prices, overall_timeout_s=milp_timeout_s) if not prices.empty else {}
        except Exception as exc:
            logger.warning("Nodal PF live MILP failed [%s→%s]: %s", start, end, exc)
            return {}

    nodal_ranks_yesterday: dict[str, dict] = {}
    nodal_ranks_month:     dict[str, dict] = {}
    nodal_ranks_ytd:       dict[str, dict] = {}
    try:
        from concurrent.futures import TimeoutError as _FutureTimeout
        # MILP budgets scale with window size.  The inner _compute_nodal_pf_ranks
        # uses wait(timeout=milp_timeout_s) + shutdown(wait=False) so these outer
        # futures complete within milp_timeout_s regardless of LP solver speed.
        _yd_budget  = 240    # 4 min   — 1 day  × 40 plants
        _mo_budget  = 600    # 10 min  — ~30 days × 40 plants
        _ytd_budget = 1500   # 25 min  — 180+ days × 40 plants (LP grows with T)
        with _RankTPE(max_workers=3) as _ex:
            _f_yd  = _ex.submit(_nodal_ranks_for, yesterday,   end_excl, _yd_budget)
            _f_mo  = _ex.submit(_nodal_ranks_for, month_start, end_excl, _mo_budget)
            _f_ytd = _ex.submit(_nodal_ranks_for, ytd_start,   end_excl, _ytd_budget)
            # Outer timeouts add a safety margin on top of the inner budget.
            try:
                nodal_ranks_yesterday = _f_yd.result(timeout=_yd_budget + 60)
            except _FutureTimeout:
                logger.warning("Nodal PF yesterday timed out — skipping")
            try:
                nodal_ranks_month = _f_mo.result(timeout=_mo_budget + 60)
            except _FutureTimeout:
                logger.warning("Nodal PF month timed out — skipping")
            try:
                nodal_ranks_ytd = _f_ytd.result(timeout=_ytd_budget + 60)
            except _FutureTimeout:
                logger.warning("Nodal PF YTD timed out — skipping")
        logger.info("Nodal PF ranks: yd=%d mo=%d ytd=%d plants",
                    len(nodal_ranks_yesterday), len(nodal_ranks_month), len(nodal_ranks_ytd))
    except Exception as exc:
        logger.warning("Nodal PF parallel compute failed: %s", exc)

    # ── Read pre-computed 2025 annual 4h nodal ranks ───────────────────────────
    annual_ranks_4h: dict[str, int] = {}
    try:
        annual_ranks_4h = _query_nodal_annual_ranks(pg_url, 2025)
        logger.info("2025 annual nodal ranks loaded: %d plants", len(annual_ranks_4h))
    except Exception as exc:
        logger.warning("Could not load 2025 annual nodal ranks: %s", exc)

    # ── Compute nodal impact delta: 2026 YTD 4h rank − 2025 annual 4h rank ────
    # annual_ranks_4h uses negative values for proxy-inferred plants; use abs() for delta.
    nodal_impact: dict[str, int] = {}
    for plant, ytd_val in nodal_ranks_ytd.items():
        annual_rank = annual_ranks_4h.get(plant)
        if annual_rank is not None:
            nodal_impact[plant] = ytd_val["rank_4h"] - abs(annual_rank)
    logger.info("Nodal impact delta computed: %d plants", len(nodal_impact))

    # ── Read monthly nodal ranking page (pre-computed on 5th of each month) ───
    nodal_monthly_df = pd.DataFrame()
    try:
        nodal_monthly_df = _query_nodal_monthly_df(pg_url)
    except Exception as exc:
        logger.warning("Could not read nodal_pf_monthly: %s — monthly page omitted", exc)

    # ── Enrich with owner/mw, compute rank, attach period-specific nodal ranks ──
    yesterday_df = _enrich_and_rank(yesterday_raw, plant_list,
                                    nodal_ranks=nodal_ranks_yesterday,
                                    annual_ranks_4h=annual_ranks_4h,
                                    nodal_impact=nodal_impact)
    month_df     = _enrich_and_rank(month_raw,     plant_list,
                                    nodal_ranks=nodal_ranks_month,
                                    annual_ranks_4h=annual_ranks_4h,
                                    nodal_impact=nodal_impact)
    ytd_df       = _enrich_and_rank(ytd_raw,       plant_list,
                                    nodal_ranks=nodal_ranks_ytd,
                                    annual_ranks_4h=annual_ranks_4h,
                                    nodal_impact=nodal_impact)

    # ── Generate PDF ───────────────────────────────────────────────────────────
    total_mw = float(ytd_df["mw"].sum()) if not ytd_df.empty else 0.0
    try:
        pdf_bytes = _generate_pdf(
            yesterday_df, month_df, ytd_df, yesterday,
            total_mw=total_mw,
            nodal_monthly_df=nodal_monthly_df if not nodal_monthly_df.empty else None,
        )
    except Exception as exc:
        logger.error("Mengxi ranking report PDF error: %s", exc, exc_info=True)
        if feishu and owner_open_id:
            feishu.send_text(owner_open_id, f"⚠️ 蒙西BESS日报失败（PDF生成错误）：{exc}")
        return

    filename = f"蒙西BESS排名日报_{yesterday.strftime('%Y%m%d')}.pdf"

    # ── Send via Feishu ────────────────────────────────────────────────────────
    if feishu and owner_open_id:
        try:
            file_key = feishu.upload_file(pdf_bytes, filename, file_type="pdf")
            feishu.send_file(owner_open_id, file_key)
            logger.info("Mengxi ranking report sent via Feishu: %s (%d bytes)", filename, len(pdf_bytes))
        except Exception as exc:
            logger.error("Mengxi ranking report Feishu send failed: %s", exc, exc_info=True)
            try:
                feishu.send_text(owner_open_id, f"⚠️ 蒙西BESS日报PDF发送失败：{exc}")
            except Exception:
                pass
    else:
        logger.warning("Mengxi ranking report: no Feishu target configured, skipping Feishu send")

    # ── Send via WeCom webhook (group bot) ────────────────────────────────────
    if wecom_webhook_url:
        from services.hermes.wecom_client import send_pdf_via_wecom_webhook
        try:
            send_pdf_via_wecom_webhook(wecom_webhook_url, pdf_bytes, filename)
            logger.info("Mengxi ranking report sent via WeCom webhook: %s", filename)
        except Exception as exc:
            logger.error("Mengxi ranking report WeCom webhook send failed: %s", exc, exc_info=True)

    # ── Send directly to triggering WeCom user (corp app API) ─────────────────
    if wecom_client and wecom_direct_uid:
        try:
            wecom_client.send_file(wecom_direct_uid, pdf_bytes, filename)
            logger.info("Mengxi ranking report sent directly to WeCom user: %s", wecom_direct_uid)
        except Exception as exc:
            logger.error("Mengxi ranking report WeCom direct send failed: %s", exc, exc_info=True)
