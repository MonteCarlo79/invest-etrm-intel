# 蒙西储能 Daily P&L Notes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Hermes writes a daily 蒙西储能 P&L dashboard note and per-day notes to the Obsidian vault from the trading book's attribution table.

**Architecture:** There is one new module, `services/hermes/mengxi_pnl_notes.py`. It reads one table into a DataFrame, uses pure render functions to build the markdown, and uploads through `services.knowledge_pool.vault_writer._upload_item`. A cron job in `services/hermes/app.py` runs it at 01:00 UTC.

**Tech Stack:** Python 3.13, pandas, psycopg2 (Hermes pattern), pytest without a DB.

**Spec:** `docs/superpowers/specs/2026-12-08-mengxi-pnl-obsidian-design.md`

## Global Constraints

- Stations and capacity in MW: `{"suyou":100,"hangjinqi":100,"siziwangqi":100,"wulate":100,"gushanliang":500,"bameng":1000,"wuchuan":1000,"alashan":1000}`.
- Rungs, in this order: `pf_unrestricted_pnl, pf_grid_feasible_pnl, tt_forecast_optimal_pnl, tt_strategy_pnl, nominated_pnl, cleared_actual_pnl`. Headers: `PF | 电网可行PF | 预测最优 | 策略 | 申报 | 出清`.
- Losses, in this order: `grid_restriction_loss, forecast_error_loss, strategy_error_loss, nomination_loss, execution_clearing_loss`. Headers: `电网限制 | 预测误差 | 策略 | 申报 | 出清执行`.
- Values are ¥ in the DB and are shown in 万元 to 1 decimal place. Percentages are integers. Missing values show as "—".
- Vault area `trading/蒙西储能`: `看板.md` is rewritten daily, and `日报/<data_date>.md` is written for each data date.
- Data date = latest `trade_date` with a non-null `cleared_actual_pnl`. A ⚠️ line appears if it is more than 3 days before Beijing today.
- Station display names come from `marketdata.rm_assets` (asset_code → name). If a code is missing there, show the code.
- The job never raises. Hermes cron runs at hour=1, minute=0 UTC with `misfire_grace_time=3600`.

## Review Focus

- A station with no row on the data date: listed with "—", not dropped (test in Task 1).
- A 7-day mean of 0 or with no history: the vs-7d column is "—" and the station is never a mover (Task 1).
- A data date in a new month: MTD covers only that month (Task 1).
- The DB read fails: the job returns `{"ok": False, ...}` and writes nothing (Task 2).
- The day note already exists: it is re-uploaded with replace, which is idempotent (Task 2).

---

### Task 1: Render functions

**Files:**
- Create: `services/hermes/mengxi_pnl_notes.py`
- Test: `tests/hermes/test_mengxi_pnl_notes.py`

**Interfaces:**
- Produces:
  - `STATIONS: dict[str, int]`
  - `data_date(df) -> date | None`
  - `render_dashboard(df, names: dict[str,str], asof: date, today: date) -> str`
  - `render_day(df, names, day: date) -> str`
  - `movers(df, asof: date) -> list[dict]`, each item `{"asset_code", "cleared", "mean7", "pct", "term"}`
- `df` columns: `trade_date` (date), `asset_code` and every rung and loss column (float or NaN).

- [ ] **Step 1: Failing tests** (fixture: 8 days × 3 stations, suyou cleared 100k ¥ per day except the last day at 200k):
  - `test_data_date_latest_cleared`: the latest date with non-null cleared is returned, and a trailing day with all-NaN cleared is ignored.
  - `test_dashboard_sections_and_units`: the output contains `数据截至 <asof>`, the headings `① 当日盈亏`, `② 价值阶梯`, `③ 损失拆解`, `④ 30日走势`, `⑤ 异动`, the row `| 景蓝乌尔图 | 20.0 |`, and `元/MW` = 200000/100 = `2000`.
  - `test_missing_station_dash`: a station in STATIONS with no data-date row appears with "—".
  - `test_stale_warning`: when `today - asof > 3 days`, the output contains "⚠️"; otherwise it does not.
  - `test_movers_threshold_and_zero_mean`: suyou at +100 % vs its 7-day mean is a mover, with `term` = the loss column whose change vs its 7-day mean is largest in absolute value. A station whose 7-day mean is 0 or missing is not a mover.
  - `test_mtd_month_boundary`: with an asof on the 1st, MTD equals that day only.
  - `test_day_note`: `render_day` has frontmatter `note_type: trading_pnl`, `date: <day>`, plus sections ①–③ only.
- [ ] **Step 2:** Run `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_mengxi_pnl_notes.py`. Expect FAIL (module missing).
- [ ] **Step 3:** Implement with pandas only and no I/O. The 30-day trend table has one row per date (newest first) and one column per station plus 合计.
- [ ] **Step 4:** Run the same command. Expect PASS.
- [ ] **Step 5:** Commit `Hermes: 蒙西储能 P&L note renderers`.

### Task 2: Loader, vault write, schedule

**Files:**
- Modify: `services/hermes/mengxi_pnl_notes.py`, `services/hermes/app.py` (next to the `zone_rules_mirror` job)
- Test: `tests/hermes/test_mengxi_pnl_notes.py`

**Interfaces:**
- Consumes: Task 1 functions.
- Produces:
  - `load_frame(pg_url, days=40) -> pd.DataFrame`, which reads `reports.bess_asset_daily_attribution` for STATIONS over the last 40 days.
  - `load_names(pg_url) -> dict`
  - `write_mengxi_pnl_notes(pg_url, today=None) -> dict`, which returns `{"ok", "asof", "written": [paths], "error"}`.

- [ ] **Step 1: Failing tests** (monkeypatch `load_frame`/`load_names` and a fake `vault_writer._upload_item` that records `(area, filename)`):
  - `test_write_uploads_dashboard_and_day`: uploads `("trading/蒙西储能","看板.md")` and `("trading/蒙西储能/日报", "<asof>.md")`, and `ok` is True.
  - `test_write_db_failure_writes_nothing`: `load_frame` raises, so the result has `ok` False, nothing is uploaded and nothing raises.
  - `test_write_no_data`: an empty frame gives `ok` False with error `"no cleared data"` and no uploads.
  - `test_job_registered`: `services/hermes/app.py` source contains `id="mengxi_pnl_notes"`, `hour=1, minute=0`.
- [ ] **Step 2:** Run the tests. Expect FAIL.
- [ ] **Step 3:** Implement. Use psycopg2 the way `zone_rules_job._connect` does, with `pd.read_sql`. Register the job with `_with_usage_tag("mengxi_pnl")`, `kwargs={"pg_url": _mengxi_pg_url}`, `max_instances=1` and `misfire_grace_time=3600`.
- [ ] **Step 4:** Run `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_mengxi_pnl_notes.py tests/shared`. Expect PASS.
- [ ] **Step 5:** Smoke-render against the local replica (`postgresql://postgres:local@localhost:5433/marketdata`) by calling `load_frame` + `render_dashboard` and printing. Check that the numbers match a direct SQL sum for one station.
- [ ] **Step 6:** Commit `Hermes: write 蒙西储能 P&L notes daily (01:00 UTC)`.
- [ ] **Step 7 (owner yes):** Hermes delta FROM the CURRENT live image (adding `mengxi_pnl_notes.py` and `app.py` with the baseline sha asserted), register from the current tdArn, run once on deploy, and add the `[[trading/蒙西储能/看板]]` link to the vault Home.md.
