# Node zone classifier — design

Date: 2026-12-06 · Umbrella: Investment product (investor agent / Deal Structurer + weekly brief) · Status: approved direction (owner "go ahead with the classifier design", solar point 2026-12-06, "continue to build" 2026-12-07)

## Intent

The owner wants the investor agent to judge how grid topology and node position affect BESS
investment, following the logic of two articles and a 宁夏 video breakdown
(`knowledge/zones/宁夏-电网分区.md`):

1. Exporting nodes behind congested channels restrict charging and discharging → avoid.
2. Importing nodes (load centres, grid ends) get dispatched first → preferred.
3. Each zone supports a different revenue stack: load centre → spot arbitrage / peak; pure-wind area →
   frequency regulation only (cost-minimised, high K, 100/400-type configuration); thermal-export zone
   with exchange limits → most dangerous; good nodes get crowded ("扎着堆").
4. Ask "你想拿的钱是什么钱" first, then whether the grid supports it; planned lines set the window.

Success: for any node in a covered province, the agent can say which zone type it is, what revenue it
supports, what configuration fits, how crowded it is — each claim labelled **measured**, **from owner
zone notes**, or **inferred** — and the weekly brief lists the best and worst nodes per province.

## What exists (verified 2026-12-06)

- Node prices: 蒙西 `marketdata.md_mengxi_nodal_price_96_filled` (CST clock) + `marketdata.md_rt_nodal_price`
  (node price split into `energy_price` + `congestion_price`, ~1,700 nodes); 山东 / 山西 / 陕西 / 甘肃 and 13
  other provinces in `marketdata.md_shanxi_nodal_price_96` filtered by `market_name` (timestamptz).
  Node names encode substation and voltage (`甘肃.庄华变/330kV.330kVⅡ母`).
- Per-node BESS value: `reports.nodal_pf_node_daily` (100 MW / 2 h / 85 % RTE perfect foresight, daily):
  蒙西 1,714 nodes from 2025-05, 山东 1,597 from 2026-03, 山西 1,187, 陕西 505, 甘肃 483 from 2026-01.
- 蒙西 only: red/yellow restriction windows (`services/mengxi_nodal/zones*`), 5 registry substations with
  N-1 firm MVA (`marketdata.nodal_node_registry`), BESS node registry (`knowledge/mengxi/bess_node_registry.md`).
- Grid geometry: OpenInfraMap substations/lines (name, voltage, location); offline grid package (2,624 plants
  with MW, no node link). No measured power flow, no available-connection-capacity data, no 备案 queue.
- Provincial FR value tables exist; FR is not node-specific.
- Owner zone knowledge: `knowledge/zones/<省>-电网分区.md` (宁夏 draft, not a covered nodal province).

## Goals

1. A per-node profile with measured signals and a rule-based zone type, revenue play and grade.
2. Monthly-stable, weekly-refreshed; reproducible rules, not LLM judgement.
3. Investor agent tool: `get_node_fundamentals` for deal review.
4. Weekly brief section 节点 (best / worst / changed grade per province).
5. Vault notes per province so the owner can read and correct.

## Non-goals

- Power-flow modelling or PyPSA network studies.
- Connection-capacity or 备案-queue data (not available; flagged as unknown in every profile).
- Plant-to-node attribution from the offline grid package (later, as an approximate join).
- Provinces without nodal prices (宁夏 stays notes-only).

## Anti-goals

- A zone label presented as fact when it is inferred from prices — every label carries its basis.
- Model-knowledge geography ("this node is near a load centre") — only data or owner notes.
- Hiding thin data: nodes with < 60 days of prices are not graded.

## Approaches considered

1. **Price-signature classifier + owner zone notes (chosen).** Infer each node's position from how its price
   behaves relative to the province (discount, midday depth, evening premium, separation frequency; in 蒙西 the
   congestion component directly), combine with per-node PF value, and let owner/analyst zone notes override or
   add what prices cannot see (crowding, planned lines, rule access). Uses only data we hold; runs weekly.
2. Topology-first: map plants and load to substations from the offline package and OpenInfraMap, then classify
   by supply/demand balance. Closer to the video's method, but the joins are approximate (SVG coordinates, 642 of
   2,624 plants with a province) and load per substation is unknown — weeks of matching before any output.
3. LLM reads province grid maps and writes zone notes. Fast, but numbers and borders would be model guesses —
   violates the anti-goals.

## Design

### Signals per node (trailing 90 days, CST)

Province reference = per-interval median of all node prices in the province.

| Signal | Definition |
|---|---|
| `price_gap` | mean(node − province median), ¥/MWh |
| `midday_gap` | mean gap over 10:00–16:00 |
| `evening_gap` | mean gap over 17:00–22:00 |
| `night_gap` | mean gap over 00:00–06:00 |
| `solar_beta` | slope of the node's hourly gap on provincial `solar_mw` (from `spot_fundamentals_hourly`, CST clock via `AT TIME ZONE 'UTC'`), daylight hours; negative = discount deepens with solar output |
| `node_spread` | mean daily (max − min) node price vs the province's mean daily spread, ¥/MWh |
| `separation_freq` | share of intervals with \|gap\| > 15 ¥/MWh |
| `two_sided_freq` | min(share gap < −15, share gap > +15) — separation in both directions |
| `congestion_mean`, `congestion_neg_share` | 蒙西 only, from `congestion_price` |
| `pf_rev_per_mw` | annualised PF revenue per MW (from `nodal_pf_node_daily`), and its daily P10 |
| `pf_rank_pct` | percentile of `pf_rev_per_mw` within the province (蒙西 and where PF rows exist) |
| `spread_2h_yuan_mwh`, `value_rank_pct` | see Revision 2026-12-07 — the grade input for every province |
| `restricted_hours` | 蒙西 only: red/yellow hours per day for the node's zone |
| `days_covered` | days with ≥ 90 % of intervals |

### Zone type (fixed rules, thresholds in an owner-editable note)

- **送出受限 / 电源区**: discount at all hours — `night_gap ≤ −10` and `evening_gap ≤ −10` (and `midday_gap ≤ −20`); in 蒙西 also `congestion_neg_share ≥ 0.6`.
- **光伏富集**: discount concentrated in daylight — `midday_gap ≤ −20`, `solar_beta < 0`, and `night_gap > −10` and `evening_gap > −10` (owner point 2026-12-06: a midday trough may simply mean lots of solar, not export congestion).
- **负荷中心 / 受入**: `evening_gap ≥ +15` and `price_gap ≥ +5`; in 蒙西 also `congestion_mean > 0`.
- **分区受限**: `two_sided_freq ≥ 0.10` (prices split both ways — exchange limit binds in both directions).
- **平衡**: none of the above.
- **数据不足**: `days_covered < 60`.

### Revenue play and grade

| Zone type | Play | Grade rule |
|---|---|---|
| 负荷中心 | 现货套利 + 顶峰 (2 h baseline; 4 h if owner note says so) | A if `value_rank_pct ≥ 75`, else B |
| 光伏富集 | 午间低价充电、晚峰放电 (wide intraday spread); check curtailment and whether evening price holds | A if `value_rank_pct ≥ 75` and `node_spread` > province, B otherwise; drops to C if also flagged 分区受限 |
| 平衡 | 现货套利 | A if `value_rank_pct ≥ 75`, B if ≥ 40, else C |
| 分区受限 | 套利，注意调度/限电风险 | B if `value_rank_pct ≥ 75`, else C |
| 送出受限 | 回避套利；若省内调频价值高 → 调频候选 (压成本、提 K、容量补偿型配置) | C (调频候选 noted separately) |

Owner zone notes can override a node's type, play or grade, and add fields the data cannot see:
`crowding`, `planned_line`, `window`, `rule_access`. Overrides are shown as **owner note**, never as measured.

### Thresholds and zone notes

- `knowledge/zones/_分区规则.md` (vault, frontmatter): all thresholds above with these defaults; Hermes mirrors it
  (same pattern as 投资假设) into `hermes_settings.zone_rules`.
- `knowledge/zones/<省>-电网分区.md`: owner/analyst zones; a machine-readable block lists overrides as
  `- <node or substation substring>: type=… play=… grade=… crowding=… note=…`. Hermes mirrors the parsed
  overrides into `hermes_settings.zone_overrides:<省>`; free text stays in the note for the agent to quote.

### Storage and schedule

- New table `marketdata.node_zone_profile` (`province, node_name, asof_date, window_days, signals JSONB,
  zone_type, play, grade, basis JSONB, override JSONB`, PK `(province, node_name, asof_date)`).
- New stage `zones` in the Sunday weekly-brief task (`run_weekly_brief.py`), after `snapshot`: SQL aggregates
  per province (the 90-day interval data never leaves the DB), Python rules, upsert. Provinces: 蒙西, 山东, 山西
  first; 陕西, 甘肃 enabled by a config list once validated.

### Consumers

- **Investor agent tool** `get_node_fundamentals(province, query)` in the Deal Structurer: `query` matches node
  or substation substring; returns the latest profile, the four nearest-ranked peers, and the zone note excerpt.
  Answers label each field measured / owner note / inferred, and always state "接入容量与备案排队：无数据".
- **Weekly brief** section 节点: per province top 5 by grade then `pf_rank_pct`, bottom 5 (送出受限 with highest
  restricted hours / deepest midday gap), and nodes whose grade changed week on week.
- **Vault**: Hermes writes `knowledge/nodes/<省>-节点分区.md` weekly (summary counts per zone type, top/bottom
  lists, links to `[[zones/<省>-电网分区]]` and `[[provinces/<省>]]`), `review_status: draft`.

### Validation before go-live

- 蒙西: compare zone types with the red/yellow zone map and the 9 registry assets; report agreement.
- 山东 / 山西: owner spot-checks 10 nodes per province in the first vault note; thresholds adjusted in the note.
- Sensitivity: report how many nodes change type when each threshold moves ±25 %.

## Schema changes (owner confirmation at deploy)

- New table `marketdata.node_zone_profile`.
- New `hermes_settings` keys `zone_rules`, `zone_overrides:<省>`.

## Risks

- Price signature ≠ physical flow; a node can price low for reasons other than export congestion (losses,
  local solar or wind pattern — midday discounts are split by `solar_beta` and night/evening gaps, but a node with
  both heavy solar and export congestion shows both signatures and is classed 送出受限). Hence the basis labels and owner overrides.
- Provincial median is dominated by the many low-voltage nodes; nodes are compared within voltage class if the
  name parse allows (builder call).
- 山东 history starts 2026-03, so the 90-day window has no winter/summer contrast yet.

## Left to the builder

- Interval-level SQL shape and indexes; voltage-class parsing from node names.
- Exact wording of agent answers and vault notes.

## Revision 2026-12-07 — coverage and value metric

- **Coverage**: Fengxing audit 2026-12-06 (hermes td:227+) — 19 markets now scraped daily and backfilled:
  蒙西 山西 山东 陕西 湖南 云南 贵州 广东 广西 海南 甘肃 安徽 辽宁 河北南网 湖北 黑龙江 江西 吉林 青海.
  The classifier runs for every province with ≥ 60 covered days in its 90-day window (all 19 today).
- **Value metric**: the per-node PF LP batch (`reports.nodal_pf_node_daily`) is scheduled for 蒙西 only.
  Running it daily for 19 provinces is a separate, cross-pillar compute change (not in this project). The
  classifier therefore ranks node value with `spread_2h_yuan_mwh` = mean over days of (mean of the 8
  highest 15-min prices − mean of the 8 lowest), computed in SQL from the node prices for every province;
  `pf_rev_per_mw` is reported alongside where it exists. `value_rank_pct` (the grade input) is the
  percentile of `spread_2h_yuan_mwh` within the province. RTE losses are ignored in this proxy (same for all
  nodes of a province, so ranks are unaffected).
- **Granularity**: node prices are 15-min; hour-of-day windows use the CST clock (蒙西 filled table: naive
  CST; other provinces: `metric_time AT TIME ZONE 'Asia/Shanghai'`, metric_time is a true timestamptz there).
