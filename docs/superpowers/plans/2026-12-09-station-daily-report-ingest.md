# 场站日报 Ingest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Parse the daily 电价日报 and 运营统计 station reports into two tables, then show meter volumes, station-reported revenue, faults and an early 估算 row in the Obsidian notes.

**Architecture:** A pure parser module sits in `services/wecom_nominations/`. The collector's `run_daily.main` calls it on each station's `client-reports/` folder and on the Feishu folder, then ships the results via S3 to an ECS writer. Hermes `mengxi_pnl_notes` reads the new tables.

**Tech Stack:** Python 3.13, openpyxl, xlrd (.xls already used by the nomination parser), pandas, pytest with real fixture files.

**Spec:** `docs/superpowers/specs/2026-12-09-station-daily-report-ingest-design.md`

## Global Constraints

- Name → code: 景蓝乌尔图 suyou, 悦杭独贵 hangjinqi, 景通四益堂 siziwangqi, 裕昭沙子坝 gushanliang, 景怡查干哈达 bameng, 远景乌拉特 wulate, 旭纯哈乐 wuchuan, 景敖乌珠日 alashan.
- Energy: 万kWh × 10 → MWh. Conversion is stored as a % (a fraction ≤ 1.5 is multiplied by 100).
- A curve block is only stored when it has exactly 96 time rows. Slot 1 = 00:00.
- Station or date cannot be identified → skip the sheet and log it. Never guess.
- Tables: `marketdata.bess_station_daily_report`, PK (asset_code, report_date); `marketdata.bess_station_96`, PK (asset_code, report_date, slot).

## Review Focus

- A multi-sheet 运营统计 workbook: every station sheet is parsed and each gets its own row (Task 1 test).
- A header with blank names before 节点电价 (裕昭沙子坝 template): nominated and actual come out in template order (Task 1 test).
- 武川 / 阿拉善 multi-unit columns are summed (Task 1 test).
- A management-summary sheet: it is skipped and nothing raises (Task 1 test).
- The same station and day parsed from two file versions: one row after dedupe (Task 2 test).

---

### Task 1: Parser

**Files:**
- Create: `services/wecom_nominations/station_report.py`, `tests/wecom_nominations/test_station_report.py`, `tests/fixtures/station_reports/` (5 real files: 景怡 电价日报 12-04, 武川 电价日报 12-06, 阿拉善 电价日报 12-07, 裕昭 运营统计 10-01 (multi-sheet), 远景乌拉特 summary-format 电价日报 11-30)

**Interfaces:**
- Produces: `parse_station_report(path) -> list[dict]`. Each dict has `asset_code, report_date (date), charge_mwh, discharge_mwh, aux_mwh, conversion_pct, cycles_text, spread_revenue_yuan, faults (list[str]), source_file, points (list[{slot, nominated_mw, actual_mw, node_price}])`.

- [ ] **Step 1: Failing tests**
  - `test_bameng_1204`: one row; bameng, 2026-12-04; discharge_mwh == 6672.31, charge_mwh == 4217.42 (±0.01); spread_revenue_yuan ≈ 3446559.5; 96 points; slot 1 actual == -171.73 and price == 61.5; Σ actual·price·0.25 + Σ max(actual,0)·0.25·350 rounds to 3206373.
  - `test_wuchuan_units_summed`: slot 1 nominated == 188 (0 + 188) and actual == 61.06 (31.17 + 29.89).
  - `test_alashan_rizhi_qianchuqing`: slot 1 nominated == 399.7 (119.9 + 279.8), actual == 394.52, price == 400.
  - `test_multi_sheet_operations_workbook`: the 裕昭 运营统计 file yields rows for several codes, including gushanliang. The gushanliang slot 2 nominated == 239 and actual == 150.01 (template order).
  - `test_summary_format_skipped`: the 远景乌拉特 summary file returns [] without raising.
- [ ] **Step 2:** Run `~/.venvs/bess-platform/bin/python -m pytest -q tests/wecom_nominations/test_station_report.py`. Expect FAIL.
- [ ] **Step 3:** Implement with openpyxl (data_only, read_only). Use xlrd for .xls if present. Labels are matched by regex on the cell text.
- [ ] **Step 4:** Run the same command. Expect PASS. Then run the parser over every local `client-reports` and Feishu file, and print counts per code plus skip reasons.
- [ ] **Step 5:** Commit `Station daily report parser (电价日报/运营统计)`.

### Task 2: DDL, ship, collector wiring, backfill

**Files:**
- Create: `db/ddl/marketdata/bess_station_report.sql`
- Modify: `services/wecom_nominations/run_daily.py` (add `ship_station_reports(rows, tag)` and the parse loop over `client-reports/` and the Feishu month folders)
- Test: `tests/wecom_nominations/test_station_report.py`

**Interfaces:**
- Produces:
  - `dedupe_reports(rows) -> list[dict]`: the latest `source_file` mtime wins per (asset_code, report_date).
  - `to_db_rows(reports) -> (daily_rows, point_rows)`.
- [ ] **Step 1: Failing tests:** `test_dedupe_latest_wins`, and `test_to_db_rows_shapes` (daily keys equal the table columns, 96 point rows per report with points, faults JSON-encoded).
- [ ] **Step 2:** RED, then implement, then GREEN. The writer follows the `ship_actuals` pattern: DDL from the sql file, then upsert in batches of 5000.
- [ ] **Step 3:** Commit `Ship station daily reports to RDS from the nomination collector`.
- [ ] **Step 4:** Backfill. Run a one-off local ship over all files (owner-approved DDL), then verify by RDS count per code and month, and check bameng 2026-12-04 discharge_mwh == 6672.31.

### Task 3: Obsidian notes

**Files:**
- Modify: `services/hermes/mengxi_pnl_notes.py`, `tests/hermes/test_mengxi_pnl_notes.py`

**Interfaces:**
- Consumes: the two tables.
- Produces:
  - `load_station(pg_url, days) -> DataFrame` with columns `trade_date, asset_code, meter_discharge_mwh, station_revenue_yuan, faults, estimate_pnl`.
  - `estimate_pnl` = Σ actual·price·0.25 + Σ max(actual,0)·0.25·comp_rate.
- [ ] **Step 1: Failing tests:**
  - `test_columns_meter_and_station_revenue` (① has 「站端计量放电」 and 「场站自报收益」);
  - `test_estimate_rows_after_asof` (a station date newer than the attribution asof renders an extra block titled `估算（场站日报）<date>` with the estimate values, and the ⚠️ stale line still reflects the attribution asof);
  - `test_fault_line`.
- [ ] **Step 2:** RED, then implement, then GREEN. `load_station` failures are isolated: the notes still render, with "—".
- [ ] **Step 3:** Smoke-render against RDS through a one-off ECS task, then commit `P&L notes: station meter, station-reported revenue, faults, early estimate`.
- [ ] **Step 4 (owner yes):** Hermes delta from the current live image. Rewrite the notes once.
