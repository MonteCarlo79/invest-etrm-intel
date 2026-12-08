# Task 3 report

Status: DONE. Commit: "Node zones: profile table and weekly-brief stage".
Tests: tests/node_zones + option_engine + deal_structurer + deal_models: 195 passed, 2 skipped, 1 deselected.

## Files
- db/ddl/marketdata/node_zone_profile.sql (CREATE TABLE IF NOT EXISTS, columns per constraints)
- services/node_zones/store.py: ensure_table, upsert_profiles(eng, province, asof, rows, window_days=90), latest(eng, province=None), previous_grades(eng, province, before)
- services/option_engine/run_weekly_brief.py: `_stage_zones`, DEFAULT_STAGES/STAGE_ORDER with `zones` after `snapshot`, `content["nodes"]`
- apps/deal_structurer/Dockerfile, .dockerignore: services/node_zones/ + DDL
- tests: tests/node_zones/test_store.py; extended test_run_weekly_brief.py (fixture stubs `_stage_zones`)

## content["nodes"] shape (Task 5 reads this)
```
content["nodes"] = {
  "<省>": {
    "counts": {"<zone_type>": int, ...},      # all nodes incl. 数据不足
    "top":     [entry x<=5],                   # grade A<B<C<None, then value_rank_pct desc
    "bottom":  [entry x<=5],                   # zone_type == 送出受限, night_gap asc
    "changed": [entry x<=10]                   # grade != previous asof's grade (nodes present in previous only)
  }, ...
}
entry = {node_name, zone_type, play, grade, value_rank_pct, spread_2h_yuan_mwh,
         midday_gap, evening_gap, night_gap}   # numbers rounded to 1 dp, None if missing
```
Failed provinces are absent from the dict; stage asof = max province window end; failure reasons in content["skips"] as {"province", "scan_key": "zones", "reason"}.
Empty dict when the stage failed or was not requested.

## Notes
- Stage: one province failing -> skip + stage ok with reason "N province(s) failed"; all failing -> StageFailed "all N province(s) failed"; no covered provinces -> StageFailed. Brief row still written.
- No `unknowns` column in the DDL, so `unknowns` is stored inside the `basis` JSONB under key "unknowns".
- `changed` ignores nodes absent from the previous asof (new nodes) and previous null grades.
- Deploy still needs owner yes for the schema change (table is created on first use by the stage).

## Fix round 1
- I-1: runtime DDL removed (`store.ensure_table` deleted; upsert no longer creates the table). `store.table_exists(eng)` uses `to_regclass('marketdata.node_zone_profile')`, checked once at stage start; missing -> StageFailed "node_zone_profile table missing — apply db/ddl/marketdata/node_zone_profile.sql". Deploy applies the DDL explicitly (owner yes).
- I-2: `zones` now runs AFTER `investment` (STAGE_ORDER: extract, snapshot, signals, trading, investment, zones, score, brief; DEFAULT_STAGES ends with "zones"). `ZONES_BUDGET_S = 3600` (time.monotonic from stage start, checked before each province); remaining provinces are skipped with reason "budget exceeded" in content["skips"]; stage ok with "N province(s) failed" if at least one province written.
- Minor 1: `test_run_with_real_zones_stage` runs `run()` with the real stage.
- Minor 4: `content["nodes"][prov]["top"]` lists only graded nodes (grade not None). Rest of the content shape unchanged; counts still include all nodes.
- Tests: 199 passed, 2 skipped, 1 deselected.
