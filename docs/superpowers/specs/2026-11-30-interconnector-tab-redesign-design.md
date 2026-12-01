# 跨区通道 (Interconnector) tab redesign — design

Date: 2026-11-30 · Pillar 1 (Strategist, `apps/spot-market`) · Status: draft for owner approval

## Intent

The owner (head of power markets) finds the tab unreadable: 5 sections ordered by data source,
~14 tables and ~8 charts, uploads and assumption editors inline with the analysis, the same
quantity (channel volume) in four tables and price signals spread over four sections.

What the owner wants from the tab, in their words, for each province:

1. where power can come from and where it can go;
2. what power sources it consists of;
3. what price it has traded at, and forecast prices for next month, balance of year and next year;
4. how much capacity remains, based on historical trades.

Success = opening the tab answers those four questions for any province within one screen,
with the detail one click away, and nothing the current tab shows is lost.

## Goals

- One screen organised around the four questions, per selected province.
- A national overview to pick the province from.
- Receiving- AND sending-province price forecasts (next month / balance of year / next year), the
  corridor landed price derived from the receiving side, and the **corridor spread**
  (receiving − sending − channel fee) as the headline economic signal — spread is what triggers trade
  (owner, 2026-12-01).
- Monthly price distributions (P10/P50/P90) for the spread and landed price.
- Add the new national grid/capacity snapshot (`data/nodal/网架图/中国网架装机离线页面_可分享/`)
  as reference data.

## Non-goals

- New trade data sources (2026 trades still cover only 江苏/上海/浙江/福建 receivers).
- Changing the Market Maker's curve code or its refresh schedule.
- Changing the 跨省绿电 tool (`libs/interconnector_pricing`).
- Hourly / intraday corridor modelling.
- PriceFM+ (business-proposal research model): next-day hourly, not monthly; own 4-province test
  (2026-11-30) said "暂不进入平台"; research-only licence. Possible later use: a multi-province
  joint model for a next-day 省间现货 spread signal — a separate project.

## Anti-goals (a failure even if it works)

- Showing a forecast number for a corridor or province that has no basis in data. Missing → say so
  (`无预测` / `无基差`), never interpolate or invent.
- Losing any table or input the current tab has (they move, they don't disappear).
- A second, diverging forward-price model: receiving-province prices come from the same
  curve the Market Maker uses.
- Treating the grid snapshot as authoritative: it is a third-party snapshot of unknown provenance.

## Constraints

- Streamlit app, existing `streamlit_echarts` + plotly stack; local run against the replica
  (`scripts/local_apps.sh up spot-market`) and ECS deploy per protocol.
- Data volumes are small (thousands of trade rows; monthly curve rows) — compute on page load
  with `st.cache_data`.
- Price history comes from `spot_daily` (small, daily) — no new scans of `spot_prices_hourly`.

## Approaches considered

1. **Restructure the tab in place** — reuse `services/interconnector` (data/model/topology) and
   `libs/curves`; move uploads/editors to a sub-tab, old tables into expanders. **Chosen** by the
   owner: one code path, nothing lost.
2. Build a v2 tab beside the old one and retire the old later — safer switch-over but the
   editors (agreements, MLT %, mechanism share) would exist twice.
3. Precompute forecasts in a nightly job with a thin UI — unnecessary at this data size; one
   more scheduled job to fail.

Price-forecast approach (owner decision): **forecast the receiving province's price, derive the
corridor landed price from the corridor's historical basis** (owner first picked corridor-history
forecasting, then switched to this).

## Design

### Layout (owner picked a mix of "province cockpit" + "national matrix")

```
[ 总览 | 数据与假设 ]                                   ← two sub-tabs
总览:
  National matrix  送端 × 受端  (colour: volume | landed price | 价差)
     click a row (sender) or column (receiver) → selects the province below
  Province cockpit   省份 ▾   视角 ● 送出 ○ 受入
     KPI strip: volume YTD · VWAP price · remaining capacity BoY · next-month spread forecast (P50, P10–P90)
     [Q1+Q2 flow diagram]          [Q3 price chart: receiving · sending · spread, history → P10/P50/P90]
     [Q4 channel headroom bars]    [map: this province's channels, highlighted]
     ▸ expanders: trade browser · balance-of-year · benchmark 2025/2026 · maintenance windows ·
       A5 省间现货 daily trend · A4 structure / YoY / green premium · A2 obligations ·
       spread backtest · next-month volume stack (old S5)
数据与假设:
  uploads (华东汇总, 跨区组织 snapshot, maintenance) · reseed channels ·
  government-agreement editor · MLT % and mechanism-share inputs (one table editor, not 2 inputs/province) ·
  grid/capacity reference snapshot (load + view, with source and vintage)
```

### Q1 — where power comes from / goes

- Flow diagram (echarts Sankey) for the selected province and direction.
  Send view: named sources (trade `send_raw`: bases / companion plants) → province → channels →
  receiving provinces. Receive view mirrored. *(Builder call: traded data only — the capacity mix is
  NOT split onto the links; it sits beside the diagram as Q2.)*
- Link width = traded GWh (2026 YTD from `staging.interconnector_trades`).
- Physical channels with no trade (registry + grid-snapshot ledger) are listed under the diagram as
  "connected, not traded" so "where *can* it go" is answered for every province, not only the four
  华东 receivers.
- National matrix: traded pairs coloured; physically connected but untraded pairs grey; neither = blank.

### Q2 — what sources

- Sending side: installed-capacity mix by generation type from the grid snapshot's province
  summaries, labelled **装机结构 (capacity mix), not traded-energy mix**, with its vintage
  (wind/solar 2026-02, coal/hydro 2026-07, gas/nuclear 2026-09).
- *(Builder call)* Trade anchors stay as their own rows/selector entries (锡盟, 蒙东, 蒙西, 西藏, 重庆 …);
  锡盟 prices use 蒙西 (owner).
  The snapshot has only 内蒙古: 蒙西/蒙东/锡盟 show the 内蒙古 mix explicitly labelled
  "内蒙古全区装机 (未分区)" — never presented as the sub-region's own mix.
- Where trades carry a green-power tag (2025 snapshot 市场化绿电 rows), show the green share of
  traded volume alongside.

### Q3 — prices and forecast

- History: monthly VWAP of landed price (and send price) per corridor from trades; receiving-province
  monthly **real-time** average from `public.spot_daily.rt_avg` (national spot-report PDFs ingested by
  hermes; ~30 provinces incl. 上海 2024-08→, 江苏/浙江/福建 ~2 years). One source and one price type
  (RT) for every province — not `spot_prices_hourly` (no 上海, 浙江 only 6 months) and not its DA column.
  Monthly contract price from `staging.exchange_monthly_metrics` is shown as a reference line only.
- Receiving-province forecast, assembled with `libs/curves.reference_curve` (priority manual > traded >
  seasonal — the Market Maker's rule; its stored curve and refresh are not touched):
  - *manual* = 景融 MtM curve (`marketdata.rm_forward_curves`, product `spot_base`, monthly mean of the
    hourly rows; range from `spot_m10`/`spot_p10`). Covers 2026 only and was entered 2026-04-19, so it is
    drawn as its own line labelled with its curve date, and used for next month / balance of year only.
  - *seasonal* = same calendar month over the prior two years from `spot_daily` RT monthly averages (the
    monthly analogue of `spot_seasonal`, which needs hourly rows); a month needs ≥ 10 reported days.
    Next year always comes from this layer.
- Corridor landed forecast = receiving-province forecast + corridor basis, where
  basis = mean over overlap months of (corridor landed VWAP − receiving-province monthly RT average).
  Show the number of overlap months. No overlap → receiving-province forecast only, labelled `无基差`.
  No province price → `无预测`.
- **Sending-province prices** (owner, 2026-12-01): history = monthly RT average from `spot_daily`, or from
  LingFeng `spot_prices_hourly` where that province's hourly coverage is fuller (source shown per
  province); MLT contract price from `staging.exchange_monthly_metrics.contract_avg_price_yuan_mwh` as a
  second line. Forecast = same assembly as the receiving side (景融 MtM where present, else seasonal).
  Trade anchors that are not price zones map to their grid region's price with the mapping labelled:
  **锡盟 → 蒙西 price** (锡盟 is in the 蒙西 grid, not 蒙东 — owner, 2026-12-01); any other anchor
  without a mapping → `无数据`.
- **Corridor spread** = receiving forecast − sending forecast − channel fee (fee = corridor's traded
  average). Headline in the KPI strip (next month) and a third colour mode of the national matrix
  (volume | landed price | 价差).
- **Distributions** — empirical, not model-based: for each province and calendar month, the historical
  deviation of the monthly average from its seasonal expectation (`spot_daily`, ~2 years), combined with the
  corridor basis variation → P10/P50/P90 bands for landed price and spread, with the number of observations
  shown. Bands will be wide (≈2 years of history) and the chart says so. PriceFM+ is not used (next-day
  horizon; see non-goals).
- Horizons: next month (one curve month); balance of year (remaining months of the current year);
  next year (12 months of next year). *(Builder call: equal-weighted month averages; no seasonality
  weighting — 2026 monthly volumes are partly forward contracts and the 2025 snapshot is annual.)*
- *(Builder call)* Multi-month and annual trades (54 rows) are spread evenly over their delivery
  months (`month_start`..`month_end`) for every monthly series (VWAP, basis, utilisation).
- Chart: solid history lines (landed, send, receiving spot), dashed forecast with shaded range,
  vertical line at today.

### Q4 — remaining capacity

- Per channel, forward-looking *(builder call — "remaining" means the rest of the year)*:
  capability = capacity GW × hours in the remaining months × best historical monthly utilisation
  (traded GWh ÷ monthly capability, max over 2026 delivered months);
  remaining = capability − volume already contracted for those remaining months − maintenance derate.
  Delivered YTD is shown separately. A trade routed over several channels (channel_1/2/3) counts in full
  on each channel it passes through (it physically occupies each).
- Horizontal stacked bars: traded YTD · remaining · derate, with utilisation %.
- Caption keeps the current caveat: traded volume is a trade proxy, not physical flow; physical
  capacity ≠ ATC.

### Grid snapshot ingest

- Two staging tables, loaded from `grid_data.json` / `grid_data_flat.csv` via the 数据与假设 sub-tab
  (in-app upload pattern, no S3):
  - `staging.grid_projects`: name, alias, category (UHV DC / UHV AC / ±500 kV DC / BTB), voltage,
    capacity_mw (null when unknown), length_km, start/end province + station, status, source, snapshot date.
  - `staging.grid_province_capacity`: province, generation type, capacity_mw, project_count, source,
    vintage per type.
- Plant-level points (2,624; sum 4,600 GW looks double-counted; 75% lack a province) and SVG
  coordinates are **not** ingested.
- Channel registry cross-check: list grid-snapshot projects not in `interconnector_channels` and
  capacity mismatches, in 数据与假设 — no automatic overwrite of the registry.

### Code shape

- `services/interconnector/forecast.py` (new, pure): basis, receiving-province forecast assembly,
  horizon aggregation, range.
- `services/interconnector/views.py` (new, pure): Sankey / matrix / headroom option builders.
- `services/interconnector/grid_snapshot.py` (new): parse + load the snapshot.
- `apps/spot-market/interconnector_tab.py`: rewritten render into the two sub-tabs; existing section
  code moves into expander functions largely unchanged.
- Tests for the pure modules (basis math, horizon aggregation, missing-data labels, snapshot parsing).

## Left to the builder

- Exact Sankey layout for provinces with many partners (cap at top-N + "其他").
- Colour scales and number formats.
- Whether the matrix toggles volume vs price via radio or tabs.
