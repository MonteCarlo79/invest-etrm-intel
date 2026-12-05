# Weekly Market & Opportunity Brief — Stage 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every Monday 08:20 CST the owner gets one Feishu card (and the same brief as a vault note) listing last week's market signals, actionable trading opportunities and IRR-ranked investment cells, computed by a scheduled Sunday ECS task from the existing option engine.

**Architecture:** A one-shot ECS task on the deal-structurer image (`services/option_engine/run_weekly_brief.py`, EventBridge Sun 20:00 UTC, nodal-writer pattern) refreshes the snapshot, runs new deterministic signal scans plus the existing scout sweeps, ranks every snapshot cell by IRR against owner assumptions, and writes one row to `reports.weekly_brief`. Hermes (Mon 00:20 UTC) only reads that row, sends the card and writes `knowledge/briefs/<week>-市场与机会周报.md`. Investment assumptions live in the vault note `knowledge/investment/投资假设.md`; Hermes mirrors it into `hermes_settings` so the task (no OneDrive access) reads it from the DB.

**Tech Stack:** Python 3.11, SQLAlchemy engine (option_engine) / psycopg2 (Hermes), pandas/numpy, APScheduler, Terraform (ECS task + EventBridge), pytest with synthetic frames and SQL stubs (no DB).

**Spec:** `docs/superpowers/specs/2026-12-04-weekly-market-opportunity-brief-design.md` — Stage 1 only ("Pipeline and schedule", "Market signals", "Signal → trading opportunity", "Investment ranking", "The brief", "Owner decisions (2026-12-05)").

## Global Constraints

- Anti-goals (verbatim): "A number in the brief that came from model training knowledge." "An LLM deciding what counts as a signal or computing a return. LLMs extract (with quotes) and explain." "A stale brief presented as fresh: every section states its data-as-of date; a failed stage is shown as failed, never silently skipped."
- Brief week = Saturday → Friday CST, the latest complete one before the run date; ISO week id of that Friday (`2026-W49`). A province-week needs ≥ 6 of 7 days of prices, else skipped with a reason.
- Every stage records `{"status": "ok"|"failed"|"skipped", "reason": str|None, "asof": str|None}`; a failed stage never stops later stages.
- Investment assumption keys (frontmatter of `investment/投资假设.md`, defaults = today's code values): `capex_yuan_kwh_bess: 600`, `capex_yuan_kw_solar: 5500`, `capex_yuan_kw_wind: 5500`, `opex_pct_of_capex: 0`, `hurdle_rate_pct: 8`, `asset_life_years: 15`. Province overrides as body lines `- <省>.<key>: <number>`. Seed note label: `沿用代码现值，待主人修订`. Mirror key in `hermes_settings`: `investment_assumptions` (JSON `{"defaults": {...}, "overrides": {"<省>": {...}}, "note_asof": iso, "source": "vault"|"default"}`).
- Opex enters returns as `annual_value − opex_pct_of_capex/100 × capex_per_kw` before annuitising / IRR.
- New card kind `signal` (asset_type `market`); trading cards stay kind `trading`. Province names normalised with `scans_trading.map_province` (extend it, one mapping).
- Schema changes need owner yes at deploy: `option_opportunity_cards.kind` CHECK adds `signal` (DROP/ADD constraint `option_opportunity_cards_kind_check`, precedent `db/ddl/marketdata/market_maker_migration.sql:11-13`); new table `reports.weekly_brief(iso_week TEXT PK, generated_at TIMESTAMPTZ, week_start DATE, week_end DATE, stages JSONB, content JSONB, sent_at TIMESTAMPTZ)`.
- Option-engine code never enters the Hermes image; Feishu code never enters the deal-structurer image.
- Tests: plain pytest, no DB — pure `compute_*` cores on synthetic frames, SQL via recording stubs, `monkeypatch` for readers (patterns in `tests/option_engine/test_scout.py`, `test_scout_store.py`). Commands: option engine `~/.venvs/bess-platform/bin/python -m pytest -q tests/option_engine tests/deal_structurer libs/option_value/tests`; Hermes `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_library_wiring.py tests/hermes/test_library_stage2.py tests/hermes/test_weekly_brief_delivery.py tests/knowledge_pool` (skip files not yet created).
- Commit with explicit paths (`git commit -m "..." -- <paths>`), message ends `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; never `git add -A`, never stage `infra/terraform/terraform.tfvars`.

## Review Focus

1. A province whose `spot_daily` week has 5 of 7 days, or whose fundamentals coverage is < 90 % → no signal, a skip reason in the stage status (Task 2 `test_partial_week_skipped_with_reason`, `test_low_coverage_skipped`).
2. 冀南 vs 河北南网 and 内蒙古（蒙西）vs 蒙西 across `spot_daily`, `spot_fundamentals_hourly`, retail books and snapshots → one normalised name per card (Task 3 `test_retail_card_uses_spot_name`).
3. Assumptions mirror missing or malformed → the brief still runs on the code defaults and the card says `假设来源：默认值（未读取到笔记）` (Task 1 `test_parse_bad_values_fall_back`, Task 4 `test_irr_rank_uses_defaults_when_no_setting`).
4. The snapshot stage fails (timeout / OOM) → signals and trading still run, investment section says failed with the reason, Hermes still sends a card (Task 5 `test_failed_stage_does_not_stop_later_stages`, Task 6 `test_card_shows_failed_stage`).
5. Unchanged evidence carries cards instead of saving them → the brief still lists them (Task 5 `test_brief_includes_carried_cards`).

---

### Task 1: Investment assumptions note → hermes_settings mirror

**Files:**
- Create: `shared/investment_assumptions.py`
- Modify: `services/hermes/app.py` (daily job `_mirror_investment_assumptions` at 18:50 UTC, after the librarian; `max_instances=1`, `misfire_grace_time=3600`, usage tag `investment_assumptions`)
- Test: `tests/shared/test_investment_assumptions.py`, extend `tests/hermes/test_library_stage2.py` only if a wiring test needs the app fixture

**Interfaces:**
- Produces (in `shared/investment_assumptions.py`): `NOTE_PATH = "investment/投资假设.md"`; `SETTING_KEY = "investment_assumptions"`; `DEFAULTS: dict[str, float]` (Global Constraints values); `parse_note(text: str) -> dict` returning `{"defaults": {...}, "overrides": {...}}` (bad/missing values → default; unknown keys ignored; province keys normalised with a local `{"冀南": "河北南网"}` alias); `seed_text() -> str` (frontmatter with all keys, `label: 沿用代码现值，待主人修订`, body explaining the override line format with one commented example); `for_cell(assumptions: dict, province: str, key: str) -> float` (override → default → DEFAULTS); `load_from_db(eng_or_conn) -> dict` (reads `hermes_settings.value` for `SETTING_KEY`; returns `{"defaults": DEFAULTS, "overrides": {}, "note_asof": None, "source": "default"}` on missing/invalid; works with a SQLAlchemy engine — use `sqlalchemy.text` — and rolls back/closes).
- Produces (Hermes): `_mirror_investment_assumptions(pg_url)` — read the vault note via `vault_writer._client().read_file_by_path(f"{VAULT_ROOT}/{NOTE_PATH}")`; on 404 seed it with `vault_writer._upload_item("investment", "投资假设.md", seed_text(), conflict_behavior="fail")` and mirror the defaults; store JSON via `vault_ledger.set_setting(conn, SETTING_KEY, json)` with `source: "vault"` and `note_asof` = now UTC iso. A read error other than 404 leaves the previous mirror untouched.

- [ ] **Step 1: Write failing tests** — `test_parse_defaults_and_overrides` (frontmatter `hurdle_rate_pct: 9` + body `- 山东.capex_yuan_kwh_bess: 550` → defaults hurdle 9, overrides `{"山东": {"capex_yuan_kwh_bess": 550.0}}`); `test_parse_bad_values_fall_back` (`capex_yuan_kwh_bess: abc`, garbage frontmatter → DEFAULTS); `test_for_cell_precedence`; `test_seed_text_round_trips` (`parse_note(seed_text())["defaults"] == DEFAULTS` and the label line present); `test_load_from_db_missing_and_invalid` (stub engine returning no row / bad JSON → source `default`); `test_mirror_seeds_when_absent_and_keeps_mirror_on_error` (Hermes function with fakes: 404 → seed upload with `conflict_behavior="fail"` + setting written; 500 → setting untouched).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/shared/test_investment_assumptions.py` → FAIL.
- [ ] **Step 3: Implement** per Interfaces. Frontmatter parsing by simple `key: value` lines (same approach as `services/knowledge_pool/librarian_rules.parse_rules`).
- [ ] **Step 4: Run** the focused file and the Hermes command → PASS.
- [ ] **Step 5: Commit** `Add investment assumptions note mirrored to hermes_settings`

### Task 2: Deterministic market-signal scans

**Files:**
- Create: `services/option_engine/scout/scans_signals.py`
- Modify: `services/option_engine/scout/scout.py` (public `process_candidates`)
- Modify: `services/option_engine/scout/scans_trading.py` (`_PROVINCE_NAME_MAP` gains any alias the signal sources need; keep one mapping)
- Test: `tests/option_engine/test_scans_signals.py`, extend `tests/option_engine/test_scout.py`

**Interfaces:**
- Produces: `brief_week(run_date: date) -> tuple[date, date, str]` (Saturday, Friday, ISO week of Friday; latest Sat–Fri ending strictly before `run_date`); `compute_price_signals(daily: pd.DataFrame, week_start, week_end, pct_lo=10, pct_hi=90) -> tuple[list[dict], list[dict]]` — `daily` columns `province, report_date, da_avg, rt_avg, rt_max, rt_min` in ¥/kWh; emits candidates for `price_level_rt`, `price_level_da`, `intraday_spread` (weekly mean of `rt_max − rt_min`) when the week's mean is ≤ P10 or ≥ P90 of the trailing 52 weekly means (needs ≥ 26 prior weeks, else skip); values in evidence converted to ¥/MWh (×1000); `compute_output_signals(hourly: pd.DataFrame, week_start, week_end) -> tuple[list[dict], list[dict]]` — columns `province, ts_cst, wind_mw, solar_mw, load_mw`; for wind and solar: `strongest_week_ytd` when the week's total ranks 1 among this year's complete weeks; for wind, solar, load: `yoy_ytd` when YTD total vs same period last year ≥ +10 % or ≤ −10 %; requires ≥ 90 % hourly coverage in both periods, else skip. Skips are `{"province", "scan_key", "reason"}`. Candidates: `{"kind": "signal", "province", "asset_type": "market", "scan_key", "evidence": {...numbers, "percentile"|"rank", "window", "coverage"...}}`. Thin readers: `read_spot_daily(eng, since: date) -> pd.DataFrame` (from `public.spot_daily`, `province_cn` mapped through `map_province`), `read_fundamentals(eng, since: date) -> pd.DataFrame` (from `marketdata.spot_fundamentals_hourly`, day bucketing in CST). `scan_signals(eng, run_date) -> tuple[list[dict], list[dict]]` = readers + both computes.
- Produces (scout): `process_candidates(eng, sweep: str, scan: str, candidates: list[dict], kwargs: dict, client=None, scan_date=None) -> dict` — the existing `_process` loop exposed for callers that compute candidates themselves; same return counts as `run_sweep` plus `"card_ids": [...]` (saved ids) and `"carried_ids": [...]`. `run_sweep` refactored to use it (behaviour unchanged).

- [ ] **Step 1: Write failing tests** — `test_brief_week_sat_to_fri` (run 2026-12-07 Mon → 2026-11-28..2026-12-04, `2026-W49`; run on a Saturday → the previous Sat–Fri); `test_price_level_fires_at_p90` (52 synthetic weeks + a high week → `price_level_rt` with percentile ≥ 90 and ¥/MWh values); `test_partial_week_skipped_with_reason` (5 of 7 days → skip reason contains `5/7`); `test_short_history_skipped`; `test_wind_strongest_week_and_yoy`; `test_low_coverage_skipped`; `test_process_candidates_returns_ids` (monkeypatched store like `test_scout.py`).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/option_engine/test_scans_signals.py tests/option_engine/test_scout.py` → FAIL.
- [ ] **Step 3: Implement.** No LLM. Percentile = share of the trailing weekly means ≤ the week's value ×100.
- [ ] **Step 4: Run** → PASS; option-engine command → PASS.
- [ ] **Step 5: Commit** `Option engine: deterministic weekly market-signal scans`

### Task 3: Signal → trading opportunities (books that can act)

**Files:**
- Modify: `services/option_engine/scout/scans_signals.py` (action layer)
- Test: extend `tests/option_engine/test_scans_signals.py`

**Interfaces:**
- Consumes: Task 2 candidates and `brief_week`.
- Produces: `RETAIL_PROVINCES` = `services.retail_risk.schemas.LOAD_BOOK_PROVINCES` mapped to spot names; `read_retail_contract_price(eng, week_end) -> dict[str, float]` (¥/MWh, volume-weighted `price_cny_mwh` × `annual_forecast_mwh` over `rm_customer_contracts` with `contract_type='fixed'`, `contract_status='active'`, window covering `week_end`, joined to `rm_customers.province`); `read_bess_fleet(eng) -> dict[str, float]` (MW by province from `marketdata.rm_assets` where `asset_type='bess' AND status='active'`, plus `marketdata.asset_registry` where `status='operating'`, de-duplicated by name, provinces normalised); `compute_trading_actions(signals: list[dict], weekly_rt: dict[str, float], contract_price: dict[str, float], fleet_mw: dict[str, float], thresholds: dict) -> tuple[list[dict], list[dict]]` — retail: a `price_level_rt` low signal (≤ P10) in a retail province with contract price → kind `trading`, asset_type `retail`, scan_key `retail_spot_share`, evidence `{week_rt_yuan_mwh, contract_yuan_mwh, gap_yuan_mwh, percentile, advice}`; no contract price → skip `无可用合同价`; BESS: `intraday_spread` signal at ≥ P90 or ≤ P10 in a province with fleet MW → kind `trading`, asset_type `bess`, scan_key `bess_spread_regime`, evidence `{spread_yuan_mwh, percentile, fleet_mw, advice}`; advice from `thresholds` (defaults recorded in `scan_params`: retail gap ≥ 30 ¥/MWh → 执行, ≥ 10 → 观察, else 放弃; BESS spread ≥ P90 → 执行 (charge/discharge harder), ≤ P10 → 观察).
- Each action card's evidence carries `"signal_ref": <signal scan_key>`.

- [ ] **Step 1: Write failing tests** — `test_retail_card_uses_spot_name` (冀南 book + 河北南网 signal → one card province 河北南网); `test_retail_no_contract_price_skipped`; `test_retail_advice_thresholds` (gap 35 → 执行, 15 → 观察, 5 → 放弃); `test_bess_spread_card_needs_fleet`; `test_no_book_no_trading_card`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS; option-engine command → PASS.
- [ ] **Step 5: Commit** `Option engine: turn weekly signals into retail and BESS trading cards`

### Task 4: IRR ranking with owner assumptions (and permit_hunt on the same assumptions)

**Files:**
- Modify: `services/option_engine/scout/scans_investment.py` (new `irr_rank`; `scan_permit_hunt` reads assumptions)
- Modify: `services/option_engine/scout/scout.py` (`_scan_plan` investment sweep: `permit_hunt` kwargs from assumptions; add `irr_rank`)
- Test: extend `tests/option_engine/test_scans_investment.py`

**Interfaces:**
- Consumes: `shared.investment_assumptions.load_from_db`, `for_cell`; `apps.deal_structurer.screen_tab.read_latest_cells` / `implied_irr` (read them; reuse the IRR routine, do not duplicate it).
- Produces: `read_cells_two_asof(eng, min_gap_days: int = 5) -> tuple[list[dict], list[dict]]` (latest row per cell, and per cell the latest row at least `min_gap_days` older; `[]` when none); `cell_irr(row: dict, assumptions: dict) -> float | None` (capex per kW: BESS `capex_yuan_kwh_bess × duration_h`, solar/wind per-kW key; annual value = `capture_adj_yuan_kw` if present else `total_yuan_kw`, minus opex; life from assumptions; None when not computable); `compute_irr_rank(latest, previous, assumptions) -> dict` returning `{"ranked": [...all cells sorted by IRR desc with irr, irr_prev, irr_change_pp, rank, rank_prev, asof...], "candidates": [kind `permit`, scan_key `irr_rank`, for cells with irr ≥ hurdle, evidence includes irr, hurdle, margin_pp, irr_change_pp, rank_change, advice 跟进 (margin ≥ 3 pp) | 观察], "dropped": [cells with irr_prev ≥ hurdle > irr]}`; `scan_irr_rank(eng) -> list[dict]` (candidates only, for the scout plan) and the runner uses `compute_irr_rank` directly for the ranked table.

- [ ] **Step 1: Write failing tests** — `test_cell_irr_applies_opex_and_overrides` (山东 override capex lowers capex → higher IRR than default; opex 2 % lowers IRR); `test_irr_rank_orders_and_flags_dropped`; `test_irr_rank_advice_margin`; `test_irr_rank_uses_defaults_when_no_setting`; `test_permit_hunt_kwargs_from_assumptions` (scout `_scan_plan` uses the loaded values, not literals).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS; option-engine command → PASS.
- [ ] **Step 5: Commit** `Option engine: IRR ranking of every snapshot cell on owner assumptions`

### Task 5: Weekly runner, brief row, schema and image wiring

**Files:**
- Create: `services/option_engine/run_weekly_brief.py`
- Create: `db/ddl/reports/weekly_brief.sql`
- Modify: `db/ddl/marketdata/option_opportunity_cards.sql` (append the DROP/ADD kind constraint migration)
- Modify: `apps/deal_structurer/Dockerfile` (COPY `db/ddl/marketdata/option_opportunity_cards.sql` and `db/ddl/reports/weekly_brief.sql`)
- Create: `infra/terraform/weekly_brief.tf` (task family `${var.name}-weekly-brief`, image `replace(var.image_deal_structurer, "/:[^:/]+$/", ":latest")`, `command = ["python", "-m", "services.option_engine.run_weekly_brief"]`, cpu 1024, memory 4096, env `PGURL` (same construction as `nodal_writer.tf`), `ANTHROPIC_API_KEY`, `BEDROCK_REGION=us-east-1`, awslogs prefix `weekly-brief`; EventBridge rule `cron(0 20 ? * SUN *)`, target with family ARN (no revision), scheduler role with `ecs:RunTask` + `iam:PassRole`, network exactly as `nodal_writer.tf`)
- Test: `tests/option_engine/test_run_weekly_brief.py`

**Interfaces:**
- Consumes: Tasks 1–4 (`brief_week`, `scan_signals`, `compute_trading_actions` + its readers, `process_candidates`, `run_sweep`, `compute_irr_rank`, `read_cells_two_asof`, `load_from_db`), `batch.run_screen`.
- Produces: `run(eng, run_date: date | None = None, client=None, stages=("snapshot", "signals", "trading", "investment")) -> dict` (the brief row as written) and `main(argv=None) -> int` (exit 1 when the brief row could not be written). Stages in order: `extract` (always `skipped`, reason `Stage 2`), `snapshot` (`batch.run_screen(eng, n_paths=200)`; asof = run date; counts ok/skipped cells), `signals`, `trading` (action cards + existing `run_sweep(eng, "trading")`), `investment` (`run_sweep(eng, "investment")` incl. irr_rank + ranked table), `score` (always `skipped`, reason `Stage 4`), `brief`. `content` JSON: `{"week": {"iso", "start", "end"}, "signals": [...], "trading": [...], "investment": {"top": first 10 ranked with irr ≥ hurdle, "movers": cells with |irr_change_pp| ≥ 1, "dropped": [...]}, "assumptions": {in force + source + note_asof}, "asof": {"prices": max spot_daily date, "fundamentals": ..., "snapshot": ...}, "skips": [...first 50], "cards": {"saved": n, "carried": n}}` — signals/trading entries include card id, province, scan_key, key evidence numbers, advice and the thesis when present (saved and carried cards both included: carried ids resolve to the prior card). Upsert into `reports.weekly_brief` by `iso_week` (ensure table from the DDL file on first use, as `store.ensure_table` does).
- DDL `db/ddl/reports/weekly_brief.sql`: `CREATE SCHEMA IF NOT EXISTS reports; CREATE TABLE IF NOT EXISTS reports.weekly_brief (...)` per Global Constraints.

- [ ] **Step 1: Write failing tests** — `test_failed_stage_does_not_stop_later_stages` (snapshot raises → `stages.snapshot.status == "failed"` with reason, signals/trading still `ok`, row written); `test_brief_includes_carried_cards`; `test_extract_and_score_marked_skipped`; `test_content_has_asof_and_assumptions`; `test_main_exit_1_when_row_not_written`; `test_kind_migration_sql_present` (the DDL file contains `DROP CONSTRAINT IF EXISTS option_opportunity_cards_kind_check` and `'signal'`); `test_dockerfile_copies_ddl` (Dockerfile text contains both COPY lines).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/option_engine/test_run_weekly_brief.py` → FAIL.
- [ ] **Step 3: Implement.** `terraform fmt` the new file if terraform is on PATH; do not run plan/apply.
- [ ] **Step 4: Run** → PASS; option-engine command → PASS.
- [ ] **Step 5: Commit** `Weekly brief runner, reports.weekly_brief, signal kind migration, EventBridge task`

### Task 6: Hermes delivery, vault brief note, review-queue handling of signals

**Files:**
- Create: `services/hermes/weekly_brief.py`
- Modify: `services/hermes/app.py` (job Mon 00:20 UTC `day_of_week="mon", hour=0, minute=20`, `max_instances=1`, `misfire_grace_time=3600`, usage tag `weekly_brief`)
- Modify: `apps/deal_structurer/screen_tab.py` (`_KIND_BADGES["signal"] = "🟪 信号"`; the review queue excludes kind `signal` and a separate expander `本周市场信号` lists recent signal cards read-only — no approve/promote buttons)
- Test: `tests/hermes/test_weekly_brief_delivery.py`, extend `tests/deal_structurer/test_review_queue.py`

**Interfaces:**
- Produces: `latest_brief(conn) -> dict | None` (newest `reports.weekly_brief` row with `week_end >= today_cst − 10 days`); `build_card(row: dict) -> dict` (Feishu card dict like `data_patrol.build_summary_card`: header `📊 市场与机会周报 <iso_week>（<start>–<end>）`; sections in order 本周信号 · 交易机会 · 投资机会（含周环比、本周跌出）· 投资假设 · 数据截至/失败阶段; each list capped at 8 lines with "另 N 条见笔记"; failed stages shown as `⚠️ <stage>：<reason>`; footer: review-queue link `https://www.pjh-etrm.ai/deal-structurer/` and the start command `svc.sh start deal-structurer`); `render_note(row: dict) -> str` (markdown, frontmatter `note_type: weekly_brief, week, review_status: draft`, full lists, links `[[provinces/<省>]]`); `send_weekly_brief(pg_url, feishu, owner_open_id) -> str` — no row → send text `⚠️ 本周市场与机会周报未生成（<reason>）` where reason = the newest row's failed stages or `无记录`; else write `briefs/<iso_week>-市场与机会周报.md` via `vault_writer._upload_item`, send the card (fallback to text on exception), set `sent_at`. Connections roll back/close; never raises.

- [ ] **Step 1: Write failing tests** — `test_card_sections_and_caps`; `test_card_shows_failed_stage`; `test_card_shows_default_assumption_source` (source `default` → `假设来源：默认值（未读取到笔记）`); `test_missing_brief_sends_notice`; `test_note_written_and_sent_at_set`; `test_review_queue_excludes_signal_kind`.
- [ ] **Step 2: Run** Hermes and deal-structurer focused files → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS; both full commands → PASS.
- [ ] **Step 5: Commit** `Hermes: Monday weekly brief card and vault note; review queue shows signals separately`

### Task 7: Deploy (controller; owner yes required)

- [ ] Owner yes for: kind CHECK migration + `reports.weekly_brief` (one-off task applying both DDL files), deal-structurer image (with `:latest`), terraform targeted apply of `weekly_brief.tf`, Hermes image.
- [ ] Deal-structurer delta image FROM the live digest + changed files; push numbered tag and `:latest`; service td jq-swapped from its CURRENT tdArn (the app also gets the screen-tab change).
- [ ] Hermes delta image FROM the live digest; td from the CURRENT tdArn.
- [ ] One manual `run-task` of `bess-platform-weekly-brief` (NAT/public network as the nodal writer) → row in `reports.weekly_brief`; trigger the Hermes send once → card + `knowledge/briefs/…` note.
- [ ] Update CLAUDE.md, LATEST-IMAGES, memory.
