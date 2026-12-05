# Weekly market & opportunity brief — design

Date: 2026-12-04 · Umbrella: Investment product (Deal Structurer + Hermes) · Status: approved (approach A); open questions answered 2026-12-05

## Intent

Owner's north star: an AI-driven generative investment and operations model that scans market data,
policies and trading rules and surfaces high-value opportunities by itself, fed by the knowledge
routes already running (Hermes upload, scrapers, Feishu ingest).

This project is the first product of that: a **weekly brief** that goes
*data/news/policy arrives → identified → analytics & modelling → financial return → advice*
(owner's words), covering **both** investment opportunities (e.g. solar-co-located BESS in 山东 with a
high IRR; a region whose capacity subsidy makes BESS attractive) **and** trading opportunities
(e.g. 山东 spot very low last week; wind generation strongest this year and above last year).

Success: every Monday morning the owner receives one brief that (1) says what changed last week,
(2) ranks trading and investment opportunities with their numbers, a recommendation and evidence,
(3) shows which numbers rest on unreviewed policy readings — without anyone running anything by hand.

## What exists (verified 2026-12-04)

- `services/option_engine/scout/`: deterministic scans → `claude-sonnet-4-6` thesis grounded on the
  evidence → validator → `marketdata.option_opportunity_cards` (kinds permit/mna/trading; statuses
  new/approved/rejected/snoozed/promoted/carried) → review queue in `apps/deal_structurer/screen_tab.py`.
  Signature dedup + 5 % evidence tolerance (`needs_draft`) avoids re-drafting unchanged cards.
- Scans: trading (`da_rt_basis`, `nodal_pf_outliers`, `interconnector_windows`); investment
  (`permit_hunt` over `marketdata.option_value_snapshot`, `underperformance`).
- Snapshot batch `services/option_engine/run_option_batch.py --screen`: province × (bess 2h, bess 4h,
  wind, solar) via PCA Monte Carlo + `compute_value_stack`; policy via `readers.read_policy_levers`
  → `PolicyLevers` from `province_cap_comp`, `province_capacity_price`, `public.province_sysopfee_monthly`,
  FR tables. `build_option.value_permit` already takes `PolicyScenario`s.
- **Nothing is scheduled.** Last scout run 2026-10-27 (7 trading cards, 0 investment cards); snapshot
  is ~5 weeks old and covers 6 provinces.
- Policy does not drive anything automatically: `staging.kp_policy_timeline` is empty; wind/solar levers
  (`mechanism_premium`, `green_cert`) have no source and are always 0; 136号 data lives only in markdown;
  23 of 60 confirmed `province_cap_comp` rows came from an LLM search that can fall back to model
  training knowledge.
- No co-located solar+BESS model (`wind_bess` is an additive sum).
- Signal data: `public.spot_daily` (30 provinces, 2024-08→, ¥/kWh), `marketdata.spot_fundamentals_hourly`
  (27 provinces, 2025-01→, `wind_mw`, `solar_mw`, `load_mw`), `staging.exchange_monthly_metrics`.
- Realised haircuts: `marketdata.bess_capture_daily` (33 provinces), `marketdata.strategy_experiments`,
  `reports.bess_asset_daily_attribution` (蒙西: restriction loss, execution loss).
- Hermes: APScheduler jobs in `services/hermes/app.py::create_app` (UTC), Feishu via
  `feishu_client.send_card`; pattern `data_patrol.run_patrol`.

## Goals

- A scheduled weekly pipeline: refresh snapshot → scans (signals, trading, investment) → cards →
  brief → Feishu.
- Market-signal scans (percentile and year-on-year) that are reproducible rules, not LLM judgement.
- Trading advice only where a book can act on the signal; investment advice with IRR, range, drivers.
- A thin **rule-parameter store** so a newly ingested policy becomes a flagged parameter change that
  flows into the next run, with source and review status.
- Solar + BESS co-located economics.
- Investment returns that include realised-operations haircuts.
- A feedback score for past advice.

## Non-goals

- Daily book performance (BESS / wind / retail P&L by revenue and cost source plus gap to optimum) —
  separate project, designed next.
- Bid generation or submission (Operations product).
- Migrating the existing lever tables into one schema, or a complete rule store for every policy type.
- Consolidating apps.
- PriceFM+ (research-only licence; not needed for weekly horizons).

## Anti-goals

- A number in the brief that came from model training knowledge. Every parameter carries a source
  document and quote, or a data table reference; otherwise it is not used.
- An LLM deciding what counts as a signal or computing a return. LLMs extract (with quotes) and explain.
- A stale brief presented as fresh: every section states its data-as-of date; a failed stage is shown as
  failed, never silently skipped.
- Unreviewed parameters looking the same as confirmed ones.

## Constraints

- Deploys and schema changes need the owner's explicit confirmation (CLAUDE.md). New tables and the
  `kind` CHECK change are listed under "Schema changes".
- LLM calls run on ECS (Anthropic is geo-blocked from the Mac); client via `shared.anthropic_client`.
- Bulk compute stays off the Hermes container (0.5 vCPU class): heavy work runs as a one-shot ECS task.
- Agent design rule: no web search, no external sources beyond this project's DB and knowledge pool.

## Approaches considered

1. **Extend the existing scout** — add signal scans, co-located model, thin rule store, schedule,
   Hermes delivery. **Chosen by the owner**: numbers from the engines, first brief early, rule store
   grows with use.
2. LLM-led weekly report over this week's documents and data summaries — fastest, but numbers not
   reproducible and no financial model behind the returns. Rejected for investment advice.
3. Complete rule store first, scanner second — cleanest foundation, no visible output for weeks.

Policy-driven parameter changes (owner did not object to the proposed default): **applied
automatically, flagged 待审核** until a reviewer confirms or corrects.

## Design

### Pipeline and schedule

```
Sun 20:00 UTC  ECS one-shot task (deal-structurer image)  services/option_engine/run_weekly_brief.py
               (EventBridge rule, same pattern as the nodal writer)
   1 extract   new knowledge docs since last run → proposed rule params (LLM, quoted)
   2 snapshot  run_option_batch --screen (all provinces with ≥ 12 months of prices), levers incl. overlay
   3 scans     signals → trading → investment (existing + new), cards saved via scout
   4 score     evaluate predictions of earlier trading cards
   5 brief     assemble → reports.weekly_brief (one row per ISO week, JSON + stage statuses)
Mon 00:20 UTC  Hermes job  reads reports.weekly_brief → Feishu card (08:20 CST) + link to review queue
```

Each stage records `ok | failed(reason) | skipped(reason)` and its data-as-of date in the brief row; a
failed stage never stops later stages (same rule as `run_sweep`). The Hermes job only reads and sends —
no option-engine code in the Hermes image. If no brief row exists for the week, Hermes sends
"周报未生成" with the reason.

### Stage delivery (each ships on its own)

- **Stage 1 — brief v1:** schedule + weekly snapshot refresh + signal scans + existing trading and
  investment scans + brief assembly + Hermes delivery + review queue shows the new kinds.
- **Stage 2 — policy → parameters:** rule-parameter store, extraction from new documents, lever overlay,
  待审核 flags in the brief, review UI.
- **Stage 3 — returns that mean something:** solar+BESS co-located model, haircuts from realised
  operations, IRR range and drivers on investment cards.
- **Stage 4 — feedback:** predictions on trading cards, hit-rate in the brief.

### Market signals (Stage 1) — `services/option_engine/scout/scans_signals.py`

Deterministic, per province. *(Builder call)* The brief week is **Saturday → Friday** (CST), because
`spot_daily` lags 2–3 days: by Monday morning that window is complete. A province-week needs ≥ 6 of 7
days of prices, else the signal is skipped with a reason.

| Signal | Rule | Source |
|---|---|---|
| price level | weekly mean RT and DA vs the trailing 52 weekly means; fire at ≤ P10 or ≥ P90 | `spot_daily` (¥/kWh ×1000) |
| intraday spread | weekly mean of (daily max − min) RT; same percentile rule | `spot_daily` |
| DA–RT basis | existing `da_rt_basis` | existing |
| wind / solar output | (a) week total vs every earlier week of the year → "strongest this year" when rank 1; (b) YTD total vs same period last year, fire at ≥ +10 % or ≤ −10 % | `spot_fundamentals_hourly.wind_mw / solar_mw` (province needs ≥ 90 % hourly coverage in both periods) |
| load | YTD vs last year, same rule | `load_mw` |

Each signal is a card of new kind `signal` with evidence = the numbers, the percentile/rank, the
window and the coverage. Signals with too little history are skipped with a reason in the stage status,
not guessed.

### Signal → trading opportunity (Stage 1)

A trading card is produced only when a book can act:

- **Retail books** (provinces with a 景融 retail book in `marketdata.rm_books`): low price-level signal +
  spot below the book's own volume-weighted contract price (`marketdata.rm_customer_contracts` /
  `rm_forward_curves`; exchange monthly contract prices are null for 浙江/冀南 and months stale
  elsewhere) → "raise spot share / lock contracts" card with the gap in ¥/MWh. No usable contract
  price → the card is not produced and the reason is recorded. *(Builder call.)*
- **BESS books** (provinces with registry stations): spread signal at ≥ P90 or ≤ P10 → card with the
  spread change and the fleet's capacity there.
- **Interprovincial:** existing `interconnector_windows`.
- No book → the signal stays in the signals section only.
- Province names are normalised between sources (e.g. 冀南 ↔ 河北南网) in one mapping.

Advice label per card: 执行 / 观察 / 放弃 from fixed thresholds recorded in `scan_params`.

### Investment ranking (Stage 1) — new scan `irr_rank`

`permit_hunt` only fires when the static stack does NOT clear capex but optionality does, so a plainly
attractive case never reaches the brief (the last run produced 0 investment cards). The owner asked
for "high IRR" opportunities, so a new scan ranks **every** snapshot cell:

- IRR per cell (existing `implied_irr`) vs the hurdle; card when IRR ≥ hurdle, advice 跟进 / 观察 by
  margin over hurdle;
- week-on-week IRR change and rank change; cells that fell below the hurdle this week are listed as
  "本周跌出";
- `permit_hunt` and `underperformance` keep running and appear as their own card kinds.

Capex, opex, hurdle and life are **sourced assumptions, not code constants** (see the store below).

### Rule-parameter store (Stage 2)

New table `marketdata.market_rule_params`: `id, province, asset_scope (bess|solar|wind|solar_bess|all),
param_key, value_num, unit, effective_date, expires_date, source_doc_id (→ spot_knowledge_docs),
source_quote, source_page, status (proposed|confirmed|rejected|superseded), extracted_by, reviewed_by,
reviewed_at, review_note, created_at`.

- `param_key` is a closed vocabulary that maps onto `PolicyLevers` fields plus the co-location rules:
  `capacity_price_yuan_kw_yr, cap_comp_yuan_kw_yr, discharge_comp_yuan_kwh, sysopfee_yuan_kwh,
  mechanism_premium_yuan_mwh, green_cert_yuan_mwh, fr_yuan_kw_yr, colocated_storage_ratio_pct,
  colocated_storage_duration_h, colocated_grid_charging_allowed (0/1), mlt_min_pct,
  cap_comp_base_hours` (documents quote 元/kW·年 on an N-hour base; the reader converts per duration
  as it does today), and the investment assumptions `capex_yuan_kwh_bess, capex_yuan_kw_solar,
  capex_yuan_kw_wind, opex_pct_of_capex, hurdle_rate_pct, asset_life_years` (province `全国` = default).
  In Stage 1, before the store exists, these assumptions live in one reviewed config file and are
  printed in every brief.
- **Extraction scope and cost** *(builder call)*: only docs with category `policy_doc` or
  `market_rules` created since the previous run; **no backfill** — the first run starts from its own
  date; a cheap `claude-haiku-4-5` relevance pre-filter on title + summary; hard cap of 300 documents
  and a token budget per run, with the overflow count shown in the brief. Docs categorised `other`
  are not scanned (supersedes the note under Risks).
- **Extraction:** for each such doc, one `claude-sonnet-4-6` call with a forced tool schema returns zero or more
  `{province, asset_scope, param_key, value_num, unit, effective_date, source_quote, source_page}`.
  A row is saved only when `source_quote` is found verbatim in the document's stored text; otherwise
  it is dropped and counted. Saved as `proposed`.
- **Document standing** (owner decision pending — see open questions): each param records whether its
  source is an official document (发改委 / 能源局 / 交易中心 notice, decided by the extractor from the
  issuing body and document number in the text) or an internal/third-party analysis.
- **Overlay:** `readers.read_policy_levers` keeps reading the existing tables, then applies the latest
  effective `confirmed` param per key; a `proposed` param applies only when it comes from an official
  document and its effective date is later than the value it replaces. The brief always shows the old
  and the new value side by side. Conflicting proposals for one province/key are not applied; they are
  listed for review. Levers built from a
  `proposed` param are listed in `PolicyLevers.notes` as 待审核, which the snapshot stores in
  `policy_json`, so cards and the brief can show the flag.
- **Review:** a "规则参数" section in the Deal Structurer screen tab lists proposed params with the
  quote and a link to the document; actions confirm / correct (edits value, sets confirmed) / reject.
  A rejected param stops applying at the next run.
- The existing lever tables are not migrated. The 23 LLM-searched `province_cap_comp` rows are shown as
  low-confidence in the brief until someone confirms them against a document (flag only; no deletion).

### Co-located solar + BESS (Stage 3) — `libs/option_value/colocated.py`

- Inputs: solar capacity, BESS power/duration (from `colocated_storage_ratio_pct` /
  `colocated_storage_duration_h` when present, else explicit), grid-connection limit (default = solar
  capacity), `colocated_grid_charging_allowed`, RTE, the province price paths and solar CF paths the
  batch already simulates.
- Behaviour: export is capped at the grid limit; solar above the cap can only charge the battery or is
  lost; the battery charges from solar (opportunity cost = the price it would have earned) and, when
  allowed, from the grid; discharge competes with solar for the grid limit.
- Output: same shape as the other asset models (revenue and volume per path), so `compute_value_stack`,
  policy levers and `permit_hunt` work unchanged. Snapshot `asset_type='solar_bess'`.
- Value of co-location is reported as (solar_bess) − (solar) − (bess stand-alone) so the card can say
  what the shared connection and clipped energy add or cost.

### Returns with realised haircuts (Stage 3)

- Capture: already applied for BESS (`capture_adj`), from `bess_capture_daily`.
- Restriction and execution: province-level factors from `reports.bess_asset_daily_attribution`
  (`grid_restriction_loss / pf_unrestricted_pnl`, `execution_clearing_loss / nominated_pnl`, trailing
  90 days) where the province has owned stations — today 蒙西 only. Other provinces: no haircut,
  labelled "无本省实测折减".
- Investment cards carry IRR (existing `implied_irr`), a P10–P90 range from the Monte Carlo paths, and
  the top three drivers (largest value-stack components and policy levers, with 待审核 marks).

### Feedback (Stage 4)

- Each trading card stores a checkable prediction in `evidence_json.prediction`:
  `{metric, province, direction, horizon_weeks, baseline}` (e.g. spot stays below the monthly contract
  price for the next 2 weeks).
- The score stage evaluates matured predictions from the same tables the scans use and writes
  `validation_detail.outcome` (hit | miss | not_evaluable). The brief shows the trailing 12-week hit
  rate per scan.

### The brief

`reports.weekly_brief`: `iso_week PK, generated_at, stages JSONB, content JSONB, sent_at`.
Content sections, in order: 本周信号 · 交易机会 · 投资机会 (with week-on-week change and "本周跌出") ·
待审核规则参数 · 投资假设 (capex / opex / hurdle / life in force) · 数据截至 and failed stages.
Recipient: the owner's Feishu DM (`FEISHU_OWNER_OPEN_ID`, as the data patrol). The Deal Structurer is
stopped overnight, so the card carries the service start command next to the review-queue link. Movers first. Feishu card built from `content`; card text
is assembled from card fields, the per-card thesis is the scout's existing LLM thesis.

## Schema changes (need owner confirmation at deploy)

- `marketdata.option_opportunity_cards.kind` CHECK: add `signal`.
- New tables: `marketdata.market_rule_params`, `reports.weekly_brief`.
- New snapshot `asset_type` value `solar_bess` (no DDL change).

## Risks

- Province tagging of documents is thin (province filled on ~22 % of docs, 64 % categorised "other"):
  extraction takes the province from the document text itself. Volume: ~1,400 policy/rule docs arrived
  in one bulk-ingest week — hence the cutoff, pre-filter and cap above.
- Short history: wind/solar comparisons start 2025-01; price percentiles start 2024-08.
- Provenance for the venture: every param and card links to its source document or table.

## Left to the builder

- Card layout and wording of the Feishu brief; Chinese labels.
- The algorithm inside the co-located model (must reuse the batch's simulated paths and the SOC-grid
  dispatch approach).
- Exact thresholds for 执行/观察/放弃, recorded in `scan_params`.

## Open questions for the owner

1. **Investment assumptions.** Today's code uses 600 ¥/kWh for BESS, 5,500 ¥/kW for wind and solar
   alike, 8 % hurdle, 15 years, no opex. Which values should the brief start from (per asset type, and
   any province differences)?
2. **Which documents may change a number without review.** Proposed rule: official documents apply
   immediately (flagged 待审核); internal or third-party analyses only propose and wait for confirmation.

## Owner decisions (2026-12-05)

Owner: "don't worry too much about input parameters, which I could amend in obsidian".

1. **Investment assumptions** live in the vault note `knowledge/investment/投资假设.md` (frontmatter
   per asset type, optional per-province overrides), seeded with today's code values (BESS 600 ¥/kWh,
   wind and solar 5,500 ¥/kW, opex 0 %, hurdle 8 %, life 15 years) and labelled "沿用代码现值，待主人修订"
   — no new numbers from model knowledge. Hermes mirrors the parsed note into `hermes_settings`
   (`investment_assumptions`) before the Sunday run; the brief task reads the DB copy (the deal-structurer
   task has no OneDrive access) and prints the assumptions in force plus the note's as-of time. This
   replaces the Stage 1 "reviewed config file"; Stage 2's `market_rule_params` keeps the per-province
   policy parameters.
2. **Document standing:** the proposed rule is adopted — official documents (发改委 / 能源局 / 交易中心)
   apply at the next run flagged 待审核; internal or third-party analyses only propose and wait for
   confirmation.
