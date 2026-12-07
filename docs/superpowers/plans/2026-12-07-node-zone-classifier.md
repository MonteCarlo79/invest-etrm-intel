# Node Zone Classifier Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every week, each node in the 19 Fengxing provinces gets measured price signals, a rule-based zone type (负荷中心 / 光伏富集 / 送出受限 / 分区受限 / 平衡 / 数据不足), a storage play and an A/B/C grade; the investor agent can query it in deal review, the weekly brief lists best/worst/changed nodes, and a vault note per province shows it to the owner.

**Architecture:** A new package `services/node_zones/` holds the SQL signal reader, the pure classifier and the store. It runs as a new `zones` stage of the Sunday weekly-brief task (deal-structurer image) and writes `marketdata.node_zone_profile`. Thresholds and owner overrides live in vault notes that Hermes mirrors into `hermes_settings` (same pattern as 投资假设). Consumers: a Deal Structurer agent tool, a 节点 section of the weekly brief card, and a Hermes-written vault note.

**Tech Stack:** Python 3.11/3.13, SQLAlchemy (option-engine side) / psycopg2 (Hermes), pandas, Postgres aggregates, pytest with SQL stubs (no DB).

**Spec:** `docs/superpowers/specs/2026-12-06-node-zone-classifier-design.md` (including "Revision 2026-12-07").

## Global Constraints

- Provinces: every market in `marketdata.md_shanxi_nodal_price_96.market_name` with ≥ 60 covered days in the 90-day window, plus 蒙西 from `marketdata.md_mengxi_nodal_price_96_filled` (naive CST clock) and `marketdata.md_rt_nodal_price` (`congestion_price`). Other provinces: `metric_time` is timestamptz → hour-of-day via `metric_time AT TIME ZONE 'Asia/Shanghai'`. Provincial `solar_mw` from `marketdata.spot_fundamentals_hourly` with `datetime AT TIME ZONE 'UTC'` (stored-clock convention — never 'Asia/Shanghai' there).
- Window: trailing 90 days ending at the latest date with data for that province; `days_covered` = days with ≥ 90 % of the 96 intervals.
- Signals (exact names, ¥/MWh): `price_gap`, `midday_gap` (10:00–16:00), `evening_gap` (17:00–22:00), `night_gap` (00:00–06:00), `separation_freq` (share of intervals with |gap| > 15), `two_sided_freq` (min of share gap < −15, share gap > +15), `solar_beta` (OLS slope of hourly mean gap on provincial solar_mw, daylight 08:00–18:00, ¥/MWh per GW), `node_spread` (mean daily max−min of node price) and `province_spread` (same for the province median), `spread_2h_yuan_mwh` (mean over days of mean top-8 15-min prices − mean bottom-8), `value_rank_pct` (percentile of spread_2h within province, 0–100), `pf_rev_per_mw` / `pf_rank_pct` (only where `reports.nodal_pf_node_daily` rows exist), `congestion_mean`, `congestion_neg_share` (蒙西 only), `days_covered`. Gap = node price − per-interval province median of all node prices.
- Default thresholds (owner-editable, key: default): `separation_abs: 15`, `export_night_gap: -10`, `export_evening_gap: -10`, `export_midday_gap: -20`, `congestion_neg_share: 0.6`, `solar_midday_gap: -20`, `load_evening_gap: 15`, `load_price_gap: 5`, `two_sided_freq: 0.10`, `min_days: 60`, `grade_a_rank: 75`, `grade_b_rank: 40`, `window_days: 90`.
- Rule order (first match wins): 数据不足 (`days_covered < min_days`) → 送出受限 → 光伏富集 → 负荷中心 → 分区受限 → 平衡. Conditions verbatim from the spec (send-out needs night AND evening AND midday gaps below thresholds, and in 蒙西 also congestion_neg_share ≥ 0.6; solar needs midday ≤ −20, solar_beta < 0, night and evening > −10; load needs evening ≥ 15 and price_gap ≥ 5, and in 蒙西 congestion_mean > 0; 分区受限 needs two_sided_freq ≥ 0.10). A node that also meets 分区受限 when typed 光伏富集 carries `flags: ["分区受限"]` and its grade drops to C.
- Plays and grades exactly as the spec table (strings verbatim): 负荷中心 "现货套利 + 顶峰"; 光伏富集 "午间低价充电、晚峰放电"; 平衡 "现货套利"; 分区受限 "套利，注意调度/限电风险"; 送出受限 "回避套利"; 数据不足 "数据不足，暂不评级" (grade null).
- Every profile carries `basis` = per-field label `measured` / `owner_note` / `inferred`, and `unknowns: ["接入容量", "备案排队"]`.
- Vault notes: thresholds `knowledge/zones/_分区规则.md` (frontmatter `key: value`); overrides block in `knowledge/zones/<省>-电网分区.md` lines `- <substring>: type=… play=… grade=… crowding=… note=…`. Hermes mirrors to `hermes_settings` keys `zone_rules` and `zone_overrides:<省>`.
- Schema change (owner yes at deploy): `marketdata.node_zone_profile(province TEXT, node_name TEXT, asof_date DATE, window_days INT, zone_type TEXT, play TEXT, grade TEXT, signals JSONB, basis JSONB, override JSONB, flags JSONB, PRIMARY KEY (province, node_name, asof_date))`, DDL `db/ddl/marketdata/node_zone_profile.sql`.
- Option-engine code never enters the Hermes image; Hermes reads the table/row JSON only.
- Tests: plain pytest, no DB. Commands: option side `~/.venvs/bess-platform/bin/python -m pytest -q tests/node_zones tests/option_engine tests/deal_structurer tests/deal_models --deselect tests/option_engine/test_batch.py::test_run_one_skips_missing_calendar_months`; Hermes side `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_node_zone_hermes.py tests/hermes/test_weekly_brief_delivery.py tests/shared`.
- Commit with explicit paths, message ends `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A province whose node names change mid-window (nodes added/removed) → nodes with < min_days are 数据不足, not ranked; ranks use only graded nodes (Task 2 `test_new_node_is_insufficient_not_ranked`).
2. A node with both deep all-day discount and daylight solar sensitivity → 送出受限 wins (Task 2 `test_export_beats_solar`).
3. Province with no `spot_fundamentals_hourly` solar data → `solar_beta` None → 光伏富集 cannot fire; node falls through to later rules, basis notes missing solar (Task 2 `test_no_solar_data`).
4. Owner override substring matching several nodes → applied to all matches, recorded in `override`; a malformed override line is ignored and reported, never crashes (Task 1 `test_override_parse_bad_line`, Task 3 `test_override_applies_to_all_matches`).
5. Zones stage fails (DB timeout) → weekly brief still sent, stage shows failed (Task 4 `test_zones_failure_isolated`).

---

### Task 1: Thresholds and overrides — parsing + Hermes mirror

**Files:** Create `shared/zone_rules.py`, `services/hermes/zone_rules_job.py`; modify `services/hermes/app.py` (daily 18:55 UTC job, `max_instances=1`, `misfire_grace_time=3600`, usage tag `zone_rules`). Test `tests/shared/test_zone_rules.py`, `tests/hermes/test_node_zone_hermes.py`.

**Interfaces:**
- `shared/zone_rules.py` (no `services.*` imports): `RULES_NOTE = "zones/_分区规则.md"`; `DEFAULTS: dict[str, float]` (Global Constraints); `parse_rules(text) -> dict` (bad/unknown → default, BOM-safe); `parse_overrides(text) -> tuple[list[dict], list[str]]` (each `{"match": str, "type"?, "play"?, "grade"?, "crowding"?, "note"?}`; `type` must be one of the six zone types and `grade` one of A/B/C else the line is rejected with a reason); `load_rules(eng) -> dict` and `load_overrides(eng, province) -> list[dict]` from `hermes_settings` (`zone_rules`, `zone_overrides:<省>`), defaults / `[]` on any error; `seed_rules_text() -> str`.
- `services/hermes/zone_rules_job.py`: `mirror_zone_notes(pg_url) -> dict` — read `_分区规则.md` (seed with `conflict_behavior="fail"` on 404), list `knowledge/zones/` and parse every `<省>-电网分区.md`; write settings; read back to confirm (same pattern as `investment_assumptions_job`); returns `{"status", "provinces": [...], "rejected": [...]}`.

- [ ] Tests: `test_rules_defaults_and_overrides`, `test_rules_bad_values_fall_back`, `test_override_parse_ok` (`- 银川: type=负荷中心 grade=A crowding=高 note=…`), `test_override_parse_bad_line` (unknown type → rejected with reason), `test_load_missing_settings_defaults`, `test_mirror_seeds_and_writes_per_province` (fake Graph listing two zone notes).
- [ ] RED → implement → GREEN; Hermes command green. Commit `Node zones: owner-editable thresholds and overrides mirrored by Hermes`.

### Task 2: Signals and classifier (pure core + SQL reader)

**Files:** Create `services/node_zones/__init__.py`, `services/node_zones/signals.py`, `services/node_zones/classify.py`. Test `tests/node_zones/test_classify.py`, `tests/node_zones/test_signals.py`.

**Interfaces:**
- `signals.compute_signals(prices: pd.DataFrame, solar: pd.DataFrame | None, congestion: pd.DataFrame | None, pf: pd.DataFrame | None, rules: dict) -> pd.DataFrame` — pure; `prices` columns `node_name, ts_cst (naive CST, 15-min), price`; `solar` columns `ts_cst (hourly), solar_mw`; `congestion` columns `node_name, ts_cst, congestion_price`; `pf` columns `node_name, data_date, revenue_cny`; returns one row per node with every signal in Global Constraints (`None` where not computable).
- `signals.read_province(eng, province: str, end: date | None, window_days: int) -> dict[str, pd.DataFrame | None]` — thin SQL readers (prices, solar, congestion for 蒙西, pf where present); province median per interval computed in pandas from the returned prices; statement_timeout 600 s; `end` default = latest date with data for the province.
- `signals.list_provinces(eng, min_days: int) -> list[str]`.
- `classify.classify(row: dict, rules: dict, is_mengxi: bool) -> dict` → `{"zone_type", "play", "grade", "flags", "basis"}`; `classify.classify_province(sig: pd.DataFrame, rules, is_mengxi, overrides: list[dict]) -> list[dict]` (adds `override` and applies it; graded ranks only over non-数据不足 nodes).

- [ ] Tests (synthetic frames): `test_gap_and_windows` (a node +30 in 17–22h, 0 elsewhere → evening_gap 30, night_gap 0); `test_spread_2h_top8_bottom8`; `test_solar_beta_negative_for_solar_node`; `test_load_centre`; `test_solar_rich`; `test_export_beats_solar`; `test_two_sided_is_partition`; `test_solar_with_partition_flag_grade_c`; `test_mengxi_congestion_required_for_export`; `test_new_node_is_insufficient_not_ranked`; `test_no_solar_data`; `test_grade_thresholds` (rank 80 → A, 50 → B, 20 → C for 平衡); `test_override_applies_to_all_matches`.
- [ ] RED → implement → GREEN; option command green. Commit `Node zones: price signals and rule-based zone classifier`.

### Task 3: Store and weekly-brief stage

**Files:** Create `db/ddl/marketdata/node_zone_profile.sql`, `services/node_zones/store.py`; modify `services/option_engine/run_weekly_brief.py` (stage `zones` after `snapshot`, before `signals`; `content["nodes"]`), `apps/deal_structurer/Dockerfile` + `.dockerignore` (COPY `services/node_zones/` and the DDL). Test `tests/node_zones/test_store.py`, extend `tests/option_engine/test_run_weekly_brief.py`.

**Interfaces:**
- `store.upsert_profiles(eng, province, asof: date, rows: list[dict]) -> int`; `store.latest(eng, province: str | None = None) -> list[dict]`; `store.previous_grades(eng, province, before: date) -> dict[str, str]`.
- Runner: `_stage_zones(eng, ctx)` loops `list_provinces`, per province read → classify → upsert; a province that raises is recorded in `ctx["skips"]` and the stage continues; `content["nodes"] = {"<省>": {"counts": {type: n}, "top": [5 best by grade then value_rank_pct], "bottom": [5 送出受限 with lowest night_gap], "changed": [nodes whose grade changed vs previous asof]}}`, each entry `{node_name, zone_type, play, grade, value_rank_pct, spread_2h_yuan_mwh, midday_gap, evening_gap, night_gap}`.

- [ ] Tests: `test_upsert_sql_and_params` (recording stub), `test_zones_stage_content_shape`, `test_zones_failure_isolated` (reader raises for one province → others written, stage ok with reason; all raise → stage failed, brief still written), `test_dockerfile_copies_node_zones`.
- [ ] RED → implement → GREEN; option command green. Commit `Node zones: profile table and weekly-brief stage`.

### Task 4: Investor-agent tool

**Files:** Modify `libs/deal_models/adapters/agent_tools.py` (tool `get_node_fundamentals` in `AGENT_TOOLS` + dispatch). Test extend `tests/deal_models/` (find the agent_tools test file; create `tests/deal_models/test_node_fundamentals_tool.py` if none).

**Interfaces:** `get_node_fundamentals(province: str, query: str)` — node or substation substring; returns JSON `{"matches": [profile + "peers": 4 nearest by value_rank_pct], "zone_note_excerpt": str | null, "unknowns": [...], "labels": "每个字段注明 measured / owner_note / inferred"}`; zone note excerpt from `hermes_settings` key `zone_note:<省>` (first 1,500 chars, mirrored in Task 1 — add that key to the mirror); no match → `{"matches": [], "hint": "可用的变电站名示例: …"}` with up to 10 substation names from the province.

- [ ] Tests: `test_tool_registered`, `test_tool_substring_match_and_peers`, `test_tool_no_match_hint`, `test_tool_labels_and_unknowns`.
- [ ] RED → implement → GREEN; option command green. Commit `Investor agent: get_node_fundamentals tool`.

### Task 5: Hermes — brief 节点 section and vault note

**Files:** Modify `services/hermes/weekly_brief.py` (card section 节点 after 投资机会; note lists everything); create `services/hermes/node_zone_notes.py` (writes `knowledge/nodes/<省>-节点分区.md` from the brief row, called from `send_weekly_brief` after the note write). Test `tests/hermes/test_node_zone_hermes.py`, extend `tests/hermes/test_weekly_brief_delivery.py`.

**Interfaces:** card section title `节点（<n> 省）`; per province one line `<省>：A <a> · B <b> · C <c> · 送出受限 <x> · 光伏富集 <y>` (cap 8 provinces, "另 N 省见笔记"), plus up to 5 `变动：<节点> <旧>→<新>` lines; stage failed/skipped → `⚠️`/`⏭` line as other sections. Vault note per province: frontmatter `note_type: node_zones, province, asof, review_status: draft`; counts table; top/bottom/changed tables; links `[[zones/<省>-电网分区]]` and `[[provinces/<省>]]`; footer "接入容量与备案排队：无数据".

- [ ] Tests: `test_card_nodes_section`, `test_card_nodes_failed_stage`, `test_vault_note_render`, `test_vault_note_written_per_province`.
- [ ] RED → implement → GREEN; Hermes command green. Commit `Weekly brief: 节点 section and per-province node zone notes`.

### Task 6: Validation and deploy (controller; owner yes)

- [ ] One-off run of the zones stage on 蒙西, 山东, 山西; report zone counts, sensitivity (±25 % on each threshold → nodes changing type), and 蒙西 agreement with red/yellow zones and the 9 registry assets.
- [ ] Owner yes: `node_zone_profile` DDL (one-off task), deal-structurer image (+:latest), Hermes image (delta FROM v20261207-full).
- [ ] Update CLAUDE.md, LATEST-IMAGES, memory.
