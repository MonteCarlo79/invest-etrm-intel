# Lane data feeds — Plan 1: feed registry, 滨州 views, 魏桥 feed

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the capture-upload job into a feed registry, show the 滨州 data already in RDS in asset-risk (book 16) and the Trader app, and add the 魏桥 thermal feed (book 31) from Codex's run folder to an asset-risk page.

**Architecture:** `services/capture_upload/run.py` gets a `Feed` registry; every feed keeps the existing archive → load → confirm-writers → clean-up path, and a feed may report rejected days, whose runs then move to `rejected/`. 魏桥 parsing and validation live in `services/thermal_agency/payload.py`, in the 滨州 payload pattern (parse on the Mac, compact writer script on a one-off ECS task). Both apps share `libs/feed_views` (SQL in `queries.py`, Streamlit in `pages.py`).

**Tech Stack:** Python 3.13, pandas (openpyxl/xlrd), SQLAlchemy, Streamlit, pytest (SQLite for query tests), AWS CLI (S3, ECS run-task).

**Spec:** `docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md`. Plan 2 (零碳46 + retail feeds) and Plan 3 (09 digest) follow separately.

## Global Constraints

- RDS writes go JSON → S3 → one-off ECS writer through `services/wecom_nominations/run_daily._s3_put` and `_launch_writer` (task family `bess-platform-mengxi-dashboard`). A writer script, base64-encoded, must stay under 7,000 characters (RunTask overrides limit 8,192).
- Never write a day that fails validation; never fill a gap with zeros. Rejected days go to `LAST_RESULT.json` under `rejected` with reasons; after archiving, a run with rejected days moves to `<feed>/rejected/<run_id>/`.
- `weiqiao` dates: within the current year ± 1 and within 14 days of `posted_at`, unless the manifest line has `backfill: true` (the year rule still applies). `mengxi` and `binzhou` keep their loaders' own date rules.
- 魏桥 rule values: units `#4`, `#5`, `#6`, 额定 660 MW, 最小技术 198 MW; price sanity bounds [−100, 1500] ¥/MWh; clearing has 96 slots labelled 00:15 … 24:00; MW = 0 ⇒ MWh = 0, otherwise 0.90 ≤ MWh ÷ (MW × 0.25) ≤ 1.00; the highest bid version per (unit, run_day) wins; only bid rows with `ocr_agree = 1` load; a rejection is per dataset (bids or clearing), never both.
- No lane content and no personal names in code, tests, fixtures, docs or commit messages; fixtures are synthetic (plant name `测试电厂`).
- `docs/business_views.md` changes in the same commit as the tables it lists.
- The first creation of the thermal tables and every image deploy need the owner's explicit yes in session. Deploys follow `LATEST-IMAGES.md` and build with `--platform linux/amd64`.
- Commit from `~/bess-platform-local` only, with `git commit -- <paths>`; never stage `infra/terraform/terraform.tfvars`.
- Interpreter: `~/.venvs/bess-platform/bin/python`; tests: `~/.venvs/bess-platform/bin/python -m pytest`.

## Review Focus

1. Thermal or 滨州 tables not created yet (the days after deploy) → the pages show 暂无数据 instead of raising. Tests: Task 2 `test_binzhou_queries_survive_missing_tables`, Task 5 `test_weiqiao_queries_survive_missing_tables`.
2. Bids rejected for a unit-day whose clearing is fine → the clearing still loads. Test: Task 3 `test_clearing_loads_when_that_days_bids_are_rejected`.
3. Codex resubmits a corrected run for a unit-day already in RDS → the writer deletes that unit-day before inserting, so the old values vanish. Tests: Task 3 `test_later_run_wins_per_unit_day`, `test_writer_script_replaces_each_unit_day`.
4. A run whose every day is rejected → status `shipped`, `db_writes == {}`, run moved to `rejected/`; never retried, never deleted. Test: Task 4 `test_an_all_rejected_weiqiao_run_ships_nothing_and_moves_to_rejected`.
5. A clearing file named `12.31…` posted on 2027-01-01 → trading day 2026-12-31. Test: Task 3 `test_clearing_day_from_file_name`.

---

### Task 1: Feed registry in the upload job

**Files:**
- Modify: `services/capture_upload/run.py` (module docstring; `GROUPS` → `Feed` + `FEEDS`; `process`; `main`)
- Test: `tests/capture_upload/test_run.py`

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) class Feed` with fields `name: str`, `load: Callable[[list[Path], Path, dict, dict], str]`, `cleanup: Callable[[Path, dict], dict]` (default returns `{}`), `busy: Callable[[], str | None]` (default returns `None`), `may_write_nothing: bool = False`. `load(runs, feed_dir, state, res)` returns the loader output (which carries the `ECS writer launched: …` lines) and may set `res["rejected"] = {run_id: {key: reason}}`.
  - `FEEDS: dict[str, Feed]`, processing order = insertion order: `"mengxi"`, `"binzhou"` (Task 4 appends `"weiqiao"`).
  - `process(feed: Feed) -> str | None` (replaces `process(group: str)`).
  - `LAST_RESULT.json` gains `moved_to_rejected: list[str]` (run ids, sorted).

- [ ] **Step 1: Write the failing tests** (append to `tests/capture_upload/test_run.py`)

```python
def test_feeds_are_registered_in_order():
    assert list(run.FEEDS) == ["mengxi", "binzhou"]


def test_a_run_with_rejected_days_moves_to_rejected_after_the_load(env, monkeypatch):
    root, calls = env
    bad, good = make_run(root, "fake", "20261216-0700"), make_run(root, "fake", "20261216-1400")

    def load(runs, feed_dir, state, res):
        res["rejected"] = {"20261216-0700": {"bids #6 2026-12-13": "OCR 两次识别不一致"}}
        return "ECS writer launched: x/" + "a" * 32

    monkeypatch.setitem(run.FEEDS, "fake", run.Feed("fake", load=load))
    run.main()
    assert (root / "fake" / "rejected" / "20261216-0700" / "READY").exists()
    assert not bad.exists() and not good.exists()
    res = last(root, "fake")
    assert res["status"] == "shipped" and res["moved_to_rejected"] == ["20261216-0700"]
    assert res["deleted"]["run_folders"] == 1


def test_a_feed_that_wrote_nothing_ships_without_waiting_for_writers(env, monkeypatch):
    root, calls = env
    make_run(root, "fake", "20261216-0700")
    monkeypatch.setattr(run, "confirm_writers", lambda out: pytest.fail("no writer to wait for"))
    monkeypatch.setitem(run.FEEDS, "fake", run.Feed("fake", load=lambda *a: "nothing to load",
                                                    may_write_nothing=True))
    run.main()
    assert last(root, "fake")["status"] == "shipped" and last(root, "fake")["db_writes"] == {}
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/capture_upload/test_run.py -q`
Expected: 3 failed (`AttributeError: module 'services.capture_upload.run' has no attribute 'FEEDS'`), 11 passed.

- [ ] **Step 3: Implement `Feed`, `FEEDS`, `process(feed)` and `main` in `services/capture_upload/run.py`**

The mengxi and binzhou feeds call the module's existing functions through small wrappers (`_load_mengxi`, `_load_binzhou`, `_cleanup_mengxi`, `_cleanup_binzhou`, `_mengxi_busy`) that look names up at call time, so the existing tests' monkeypatches of `load_binzhou`, `stage_mengxi`, `_nomination_job_running` and friends keep working. `process` calls `confirm_writers(out)` unless `feed.may_write_nothing and not WRITER_RE.search(out)`, in which case `db_writes = {}`. On success it moves each run named in `res.get("rejected", {})` to `feed_dir / "rejected" / run.name` (`shutil.move`) and deletes the others; `deleted = {"run_folders": <deleted>, **feed.cleanup(feed_dir, state)}`. `main` loops over `FEEDS.values()`. The docstring describes the registry and the `rejected/` rule.

- [ ] **Step 4: Run the file**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/capture_upload/test_run.py -q`
Expected: 14 passed.

- [ ] **Step 5: Commit**

```bash
git add tests/capture_upload/test_run.py
git commit -m "capture_upload: feed registry; runs with rejected days move to rejected/" -- services/capture_upload/run.py tests/capture_upload/test_run.py
```

---

### Task 2: 滨州 queries and page

**Files:**
- Create: `libs/feed_views/__init__.py` (empty), `libs/feed_views/queries.py`, `libs/feed_views/pages.py`
- Test: `tests/feed_views/__init__.py` (empty), `tests/feed_views/test_binzhou.py`

**Interfaces:**
- Produces (`queries.py`):
  - `BINZHOU = "binzhou"`
  - `binzhou_coverage(engine, start: date, end: date) -> pd.DataFrame`: one row per calendar day in [start, end]; columns `trading_day` (date) and `bid`, `da`, `id_plan`, `fm` (bool: that table has a row for `asset_code = 'binzhou'` on that day).
  - `binzhou_day(engine, day: date) -> dict`: `{"bid": dict | None, "da": DataFrame[component, slot, time_label, mw, mwh, price], "id_plan": DataFrame[minute_of_day, time_label, plan_mw], "fm": DataFrame[market, component, hour, won, price]}`.
  - `latest_day(coverage: pd.DataFrame) -> date | None`: the last `trading_day` on which any boolean column is True (works for the 滨州 and 魏桥 coverage frames); `None` when there is none.
  - `missing_days(coverage: pd.DataFrame, cols: list[str]) -> list[date]`: days where any listed column is False.
  - `bid_summary(bid: dict | None) -> str`, exact copy:
    - `None` → `"未申报"`
    - `mode == "energy"` with charge and discharge → `f"电能量：充电 {charge:g} / 放电 {discharge:g} ¥/MWh"`, plus `f"，效率 {efficiency:g}%"` when efficiency is not None
    - `mode == "energy"` with charge or discharge None → `"电能量：仅截图申报，无价格"`
    - `mode == "fm"` → `f"调频：报价 {freq_price:g}"`, or `"调频：仅截图申报，无价格"` when freq_price is None
    - `mode is None` → `"已申报（未识别模式）"`
- Produces (`pages.py`): `render_binzhou(engine) -> None`.
- SQL rules for every query in this module (Task 5 too): bound parameters only; dates bound with `sqlalchemy.bindparam(name, type_=sqlalchemy.Date)`; `trading_day` normalised with `pd.to_datetime(...).dt.date`; a `sqlalchemy.exc.DBAPIError` (table missing) yields an empty result (`None` for `bid`).

- [ ] **Step 1: Write the failing tests** in `tests/feed_views/test_binzhou.py`

Fixture `eng`: `create_engine("sqlite://", poolclass=StaticPool)`, then `ATTACH DATABASE ':memory:' AS marketdata` (as in `tests/trading_book/test_asset_book.py`); helper `tables(eng)` creates the four `shandong_storage_*` tables with the columns listed above plus `asset_code`, `trading_day`.

```python
def test_coverage_marks_each_dataset_per_day(eng):
    tables(eng)
    insert_da(eng, "2026-12-13"); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="energy")
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert list(cov["trading_day"]) == [date(2026, 12, 12), date(2026, 12, 13), date(2026, 12, 14)]
    assert list(cov["da"]) == [False, True, True] and list(cov["bid"]) == [False, False, True]
    assert latest_day(cov) == date(2026, 12, 14)


def test_missing_days_lists_gaps_not_zeros(eng):
    tables(eng); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="energy")
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert missing_days(cov, ["da", "bid"]) == [date(2026, 12, 12), date(2026, 12, 13)]


def test_binzhou_day_returns_the_days_frames(eng):
    tables(eng); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="fm", freq_price=12.0)
    d = binzhou_day(eng, date(2026, 12, 14))
    assert len(d["da"]) == 96 and d["bid"]["mode"] == "fm" and d["id_plan"].empty


def test_bid_summary_copy():
    assert bid_summary(None) == "未申报"
    assert bid_summary({"mode": "energy", "charge": -80.0, "discharge": 60.0, "efficiency": 94.0}) == \
        "电能量：充电 -80 / 放电 60 ¥/MWh，效率 94%"
    assert bid_summary({"mode": "energy", "charge": None, "discharge": None, "efficiency": None}) == \
        "电能量：仅截图申报，无价格"
    assert bid_summary({"mode": "fm", "freq_price": 12.0}) == "调频：报价 12"
    assert bid_summary({"mode": None}) == "已申报（未识别模式）"


def test_binzhou_queries_survive_missing_tables(eng):
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert len(cov) == 3 and not cov[["bid", "da", "id_plan", "fm"]].any().any()
    d = binzhou_day(eng, date(2026, 12, 14))
    assert d["bid"] is None and d["da"].empty and d["fm"].empty
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/feed_views/test_binzhou.py -q`
Expected: collection error `ModuleNotFoundError: No module named 'libs.feed_views'`.

- [ ] **Step 3: Implement `queries.py` (signatures above) and `render_binzhou` in `pages.py`**

Page layout: date picker defaulting to `latest_day` over the last 30 days; caption `最新数据 {day}（{n} 天前）`; `st.warning("缺数日期：…")` with `missing_days(cov, ["bid", "da"])` over the last 14 days when non-empty; the bid line via `bid_summary`; DA net MW line chart by slot plus table (gen/load in an expander); intraday plan chart; 调频 hourly table. No data → `st.info("暂无数据")`.

- [ ] **Step 4: Run the tests**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/feed_views/test_binzhou.py -q`
Expected: 5 passed.

- [ ] **Step 5: Commit**

```bash
git add libs/feed_views tests/feed_views
git commit -m "feed_views: 滨州 coverage, day data and bid summary for the apps" -- libs/feed_views tests/feed_views
```

---

### Task 3: 魏桥 payload — parse, validate, ship

**Files:**
- Create: `services/thermal_agency/__init__.py` (empty), `services/thermal_agency/payload.py`
- Modify: `docs/business_views.md` (one row for the two tables)
- Test: `tests/thermal_agency/__init__.py` (empty), `tests/thermal_agency/test_payload.py`

**Interfaces:**
- Produces:
  - `PLANT = "weiqiao"`, `RATINGS = {"#4": (198.0, 660.0), "#5": (198.0, 660.0), "#6": (198.0, 660.0)}` (min, rated), `PRICE_BOUNDS = (-100.0, 1500.0)`, `WINDOW_DAYS = 14`, `TABLES = {"bids": "thermal_bid_daily", "clear": "thermal_clear_96"}`.
  - `DDL` (both `CREATE TABLE IF NOT EXISTS`):
    - `marketdata.thermal_bid_daily(plant_code TEXT, unit TEXT, run_day DATE, segment SMALLINT, version SMALLINT, mw DOUBLE PRECISION, price DOUBLE PRECISION, rated_mw DOUBLE PRECISION, min_mw DOUBLE PRECISION, start_hot DOUBLE PRECISION, start_warm DOUBLE PRECISION, start_cold DOUBLE PRECISION, source_file TEXT, run_id TEXT, PRIMARY KEY (plant_code, unit, run_day, segment))`; NOT NULL on every key, `version`, `mw`, `price`, `source_file`, `run_id`.
    - `marketdata.thermal_clear_96(plant_code TEXT, unit TEXT, trading_day DATE, slot SMALLINT, time_label TEXT, mw DOUBLE PRECISION, mwh DOUBLE PRECISION, price DOUBLE PRECISION, label TEXT, on_off TEXT, source_file TEXT, run_id TEXT, PRIMARY KEY (plant_code, unit, trading_day, slot))`; NOT NULL on every column except `label`, `on_off`.
  - `clearing_day(file_name: str, posted: date) -> date | None`: pattern `^(\d{1,2})\.(\d{1,2})可靠性机组组合出清结果\.xlsx?$`; year = `posted.year`, minus 1 when that date falls more than 31 days after `posted`.
  - `parse_bids(path: Path, run_id: str) -> list[dict]`: Codex's `bids.csv` (utf-8-sig; columns 运行日, 机组, 版本, 段, 出力MW, 报价元/MWh, 热态启动, 温态启动, 冷态启动, file, 额定MW, 最小技术MW, ocr_agree) → keys `unit, run_day (date), version, segment, mw, price, rated_mw, min_mw, start_hot, start_warm, start_cold, source_file, ocr_agree, run_id`. Missing 额定MW/最小技术MW fall back to `RATINGS`.
  - `parse_clearing(path: Path, day: date, run_id: str) -> list[dict]`: sheet `直调火电`, columns 机组名称, 时刻, 出力, 电量, 电价, 标签, 开停; unit = `#N` from `#(\d+)机组`; slot = 1-based position of 时刻 in 00:15 … 24:00 → keys `unit, trading_day, slot, time_label, mw, mwh, price, label, on_off, source_file, run_id`. Read with `pd.read_excel` (works for `.xls` and `.xlsx`).
  - `validate_bids(rows: list[dict], posted: date, backfill: bool, today: date) -> tuple[list[dict], dict[str, str]]` and `validate_clearing(...)` with the same signature. Rejected keys: `f"bids {unit} {run_day}"`, `f"clear {unit} {trading_day}"`. Reason strings, exact: `"OCR 两次识别不一致"`, `"出力未严格递增"`, `"报价下降"`, `"报价超出 [-100, 1500]"`, `"出力超出 [198, 660]"` (bounds from that unit's ratings), `"日期超出窗口"`, `f"点数 {n} ≠ 96"`, `"电量与出力不符"`, `"电价超出 [-100, 1500]"`.
  - `build(runs: list[Path], today: date | None = None) -> dict`: `{"bids": [...], "clear": [...], "rejected": {run_id: {key: reason}}, "stats": {"bid_unit_days": int, "clear_unit_days": int}}`. Reads each run's `manifest.jsonl` (`kind` ∈ {"bids", "clearing", "image"}, `posted_at`, optional `backfill`); runs are taken in run-id order, and a later run replaces earlier rows for the same (dataset, unit, day).
  - `writer_script(bucket: str, key: str) -> str`: runs the DDL; per table, for each distinct (unit, day) in its rows, `DELETE FROM marketdata.<table> WHERE plant_code = :p AND unit = :u AND <run_day|trading_day> = CAST(:d AS DATE)`, then inserts in batches of 5000; one transaction; prints `<table> <n> rows` per table and `DONE`.
  - `ship(p: dict, tag: str) -> str | None`: `None` when both lists are empty; otherwise `run_daily._s3_put` to `zones/thermal_agency_<tag>.json`, then `run_daily._launch_writer(writer_script(run_daily.BUCKET, key))`; returns the key.
  - CLI `python -m services.thermal_agency.payload [--ship] [--result PATH] RUN_DIR ...`: prints per-dataset unit-day counts and the rejected keys; `--result` writes `{"rejected": …, "stats": …, "shipped": bool}`; prints `nothing to load` when nothing ships.

- [ ] **Step 1: Write the failing tests** in `tests/thermal_agency/test_payload.py`

Fixture helpers: `bids_csv(tmp, rows)` writes a `bids.csv` with the columns above; `clearing_xlsx(tmp, name, units, mw=202.08, mwh=47.539, price=-5.7, slots=96)` writes sheet `直调火电` with `测试电厂#N机组`; `make_run(tmp, run_id, files, posted, backfill=False)` writes `manifest.jsonl` and `READY`. Ten 198→660 MW segments with prices −80…1300 make a valid bid day.

```python
def test_clearing_day_from_file_name():
    assert clearing_day("12.13可靠性机组组合出清结果.xls", date(2026, 12, 14)) == date(2026, 12, 13)
    assert clearing_day("12.31可靠性机组组合出清结果.xls", date(2027, 1, 1)) == date(2026, 12, 31)
    assert clearing_day("出清结果.xls", date(2026, 12, 14)) is None


def test_parse_clearing_reads_96_slots_per_unit(tmp_path):
    rows = parse_clearing(clearing_xlsx(tmp_path, "12.13可靠性机组组合出清结果.xlsx", ["#4", "#5"]),
                          date(2026, 12, 13), "r1")
    assert len(rows) == 192 and {r["unit"] for r in rows} == {"#4", "#5"}
    assert (rows[0]["slot"], rows[0]["time_label"]) == (1, "00:15")
    assert (rows[95]["slot"], rows[95]["time_label"]) == (96, "24:00")


def test_bids_keep_the_highest_version(): ...       # versions 1 and 2 for (#6, 2026-12-13) → only the 10 version-2 rows
def test_bids_with_an_ocr_disagreement_reject_the_unit_day(): ...
    # one segment ocr_agree 0 → rejected == {"bids #6 2026-12-13": "OCR 两次识别不一致"}, no (#6, 12-13) rows
def test_bid_checks(): ...
    # MW 198, 222, 222 … → "出力未严格递增"; a price of 7800 → "报价超出 [-100, 1500]"; a last segment of 700 MW → "出力超出 [198, 660]"
def test_clearing_checks(): ...
    # 95 slots → "点数 95 ≠ 96"; mw 202.08 / mwh 47.539 passes; mwh 60.0 → "电量与出力不符";
    # mw 0 / mwh 1.0 → "电量与出力不符"; price 1600 → "电价超出 [-100, 1500]"
def test_dates_outside_the_window(): ...
    # run_day 2026-11-01 posted 2026-12-14 → "日期超出窗口"; same with backfill → kept; 2029-12-13 with backfill → rejected
def test_clearing_loads_when_that_days_bids_are_rejected(tmp_path): ...
    # one run: bids for (#6, 12-13) with an OCR disagreement + valid clearing for #6 on 12-13 →
    # build: no bids rows, 96 clear rows for #6, rejected only "bids #6 2026-12-13"
def test_later_run_wins_per_unit_day(tmp_path): ...
    # runs "20261214-0630" and "20261214-1400", both with #5 clearing for 12-13, mw 202.08 vs 300.0 →
    # build()["clear"] holds 96 rows for (#5, 12-13), all mw == 300.0, run_id "20261214-1400"


def test_writer_script_replaces_each_unit_day():
    s = writer_script("bucket", "zones/thermal_agency_x.json")
    assert "DELETE FROM marketdata.thermal_clear_96 WHERE plant_code" in s
    assert "DELETE FROM marketdata.thermal_bid_daily WHERE plant_code" in s
    assert len(base64.b64encode(s.encode())) < 7000


def test_ship_returns_none_when_nothing_to_load():
    assert ship({"bids": [], "clear": [], "rejected": {}, "stats": {}}, "x") is None
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/thermal_agency -q`
Expected: collection error `ModuleNotFoundError: No module named 'services.thermal_agency'`.

- [ ] **Step 3: Implement `services/thermal_agency/payload.py` (interfaces above) and add the `docs/business_views.md` row**

Row text: `marketdata.thermal_bid_daily`, `thermal_clear_96` | 魏桥 代理 thermal units (book 31; `plant_code` `weiqiao`, units `#4`/`#5`/`#6`): daily bid curves (10 segments, highest version per run day) OCR'd from screenshots; DA clearing 96 per unit from the exchange file | Bids are OCR-derived: only segments two reads agreed on load. Days that failed checks are missing, never zero. 电量 is net (≈ 0.941 × 出力 × 0.25). Fresh only as of Codex's last 魏桥 capture.

- [ ] **Step 4: Run the tests**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/thermal_agency -q`
Expected: 11 passed.

- [ ] **Step 5: Commit**

```bash
git add services/thermal_agency tests/thermal_agency
git commit -m "thermal_agency: parse, validate and ship the 魏桥 bids and clearing" -- services/thermal_agency tests/thermal_agency docs/business_views.md
```

---

### Task 4: Register the 魏桥 feed

**Files:**
- Modify: `services/capture_upload/run.py` (`load_weiqiao`, `_load_weiqiao`, `FEEDS["weiqiao"]`, docstring contract for weiqiao runs)
- Test: `tests/capture_upload/test_run.py`

**Interfaces:**
- Consumes: Task 1 `Feed`, `FEEDS`, `process`; Task 3 CLI and its `--result` JSON.
- Produces:
  - `load_weiqiao(runs: list[Path], result: Path) -> str`: `_run([sys.executable, "-m", "services.thermal_agency.payload", "--ship", "--result", str(result), *map(str, runs)], REPO)`.
  - `_load_weiqiao(runs, feed_dir, state, res) -> str`: calls `load_weiqiao(runs, feed_dir / ".last_build.json")`, copies `rejected` and `stats` from that file into `res`.
  - `FEEDS["weiqiao"] = Feed("weiqiao", load=_load_weiqiao, may_write_nothing=True)`.

- [ ] **Step 1: Write the failing tests**

Update `test_feeds_are_registered_in_order` to `["mengxi", "binzhou", "weiqiao"]`, and add:

```python
def test_weiqiao_runs_load_and_a_rejected_run_moves(env, monkeypatch):
    root, calls = env
    make_run(root, "weiqiao", "20261216-0630"); ok = make_run(root, "weiqiao", "20261216-1400")

    def fake(runs, result):
        result.write_text(json.dumps({"rejected": {"20261216-0630": {"bids #6 2026-12-13": "OCR 两次识别不一致"}},
                                      "stats": {"bid_unit_days": 2, "clear_unit_days": 3}, "shipped": True}))
        return "ECS writer launched: x/" + "b" * 32

    monkeypatch.setattr(run, "load_weiqiao", fake)
    run.main()
    res = last(root, "weiqiao")
    assert res["status"] == "shipped" and res["moved_to_rejected"] == ["20261216-0630"]
    assert res["stats"]["clear_unit_days"] == 3 and not ok.exists()


def test_an_all_rejected_weiqiao_run_ships_nothing_and_moves_to_rejected(env, monkeypatch):
    root, calls = env
    make_run(root, "weiqiao", "20261216-0630")

    def fake(runs, result):
        result.write_text(json.dumps({"rejected": {"20261216-0630": {"clear #4 2026-12-13": "点数 95 ≠ 96"}},
                                      "stats": {"bid_unit_days": 0, "clear_unit_days": 0}, "shipped": False}))
        return "nothing to load"

    monkeypatch.setattr(run, "load_weiqiao", fake)
    monkeypatch.setattr(run, "confirm_writers", lambda out: pytest.fail("nothing was written"))
    run.main()
    res = last(root, "weiqiao")
    assert res["status"] == "shipped" and res["db_writes"] == {}
    assert (root / "weiqiao" / "rejected" / "20261216-0630").is_dir()
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/capture_upload/test_run.py -q`
Expected: 3 failed (order test, the two weiqiao tests), 13 passed.

- [ ] **Step 3: Implement `load_weiqiao`, `_load_weiqiao` and the `FEEDS` entry; document the weiqiao run folder in the docstring** (manifest kinds `bids`/`clearing`/`image`, `posted_at`, `backfill`; `files/bids.csv` with `ocr_agree` and ratings; the exchange `.xls` originals; `images/`).

- [ ] **Step 4: Run the file**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/capture_upload/test_run.py -q`
Expected: 16 passed.

- [ ] **Step 5: Commit**

```bash
git commit -m "capture_upload: register the 魏桥 feed" -- services/capture_upload/run.py tests/capture_upload/test_run.py
```

---

### Task 5: 魏桥 queries and page

**Files:**
- Modify: `libs/feed_views/queries.py`, `libs/feed_views/pages.py`
- Test: `tests/feed_views/test_weiqiao.py`

**Interfaces:**
- Consumes: Task 2 SQL rules and `missing_days`; Task 3 `PLANT`, `RATINGS`, `TABLES`.
- Produces:
  - `weiqiao_coverage(engine, start: date, end: date) -> pd.DataFrame`: one row per (day, unit) for every day in [start, end] and every unit in `RATINGS`; columns `trading_day`, `unit`, `bid`, `clear` (bool). `bid` counts rows in `thermal_bid_daily` by `run_day`.
  - `weiqiao_day(engine, day: date) -> dict`: `{"bids": DataFrame[unit, segment, mw, price, version], "clear": DataFrame[unit, slot, time_label, mw, mwh, price, label, on_off]}`.
  - `render_weiqiao(engine) -> None`.

- [ ] **Step 1: Write the failing tests** in `tests/feed_views/test_weiqiao.py` (same SQLite fixture as Task 2, thermal tables created from the Task 3 columns)

```python
def test_weiqiao_coverage_is_per_unit_day(eng):
    thermal_tables(eng); insert_clear(eng, "#5", "2026-12-13"); insert_bids(eng, "#5", "2026-12-13")
    cov = weiqiao_coverage(eng, date(2026, 12, 13), date(2026, 12, 13))
    assert list(cov["unit"]) == ["#4", "#5", "#6"]
    assert list(cov["clear"]) == [False, True, False] and list(cov["bid"]) == [False, True, False]


def test_weiqiao_day_returns_bids_and_clearing(eng):
    thermal_tables(eng); insert_clear(eng, "#5", "2026-12-13"); insert_bids(eng, "#5", "2026-12-13")
    d = weiqiao_day(eng, date(2026, 12, 13))
    assert len(d["clear"]) == 96 and len(d["bids"]) == 10


def test_weiqiao_queries_survive_missing_tables(eng):
    cov = weiqiao_coverage(eng, date(2026, 12, 13), date(2026, 12, 13))
    assert len(cov) == 3 and not cov[["bid", "clear"]].any().any()
    assert weiqiao_day(eng, date(2026, 12, 13))["clear"].empty
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/feed_views/test_weiqiao.py -q`
Expected: 3 failed (`ImportError: cannot import name 'weiqiao_coverage'`).

- [ ] **Step 3: Implement the two queries and `render_weiqiao`**

Page: date picker defaulting to the latest day with any data; per unit, the bid as a step curve (x = MW, y = ¥/MWh) captioned `报价来自截图 OCR（两次识别一致才入库）`, cleared MW by slot, the day's Σ电量 and average cleared price; `st.warning` with each unit's missing days over the last 14 days; no data → `st.info("暂无数据")`.

- [ ] **Step 4: Run the feed_views tests**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/feed_views -q`
Expected: 8 passed.

- [ ] **Step 5: Commit**

```bash
git commit -m "feed_views: 魏桥 coverage, day data and page" -- libs/feed_views tests/feed_views/test_weiqiao.py
```

---

### Task 6: App wiring

**Files:**
- Create: `apps/asset_risk/tab_feeds.py` (`render_feeds(engine) -> None`)
- Modify: `apps/asset_risk/app.py` (append `"申报与出清"` to `LABELS`, add its branch), `tests/asset_risk/test_app_tabs.py` (`ASSET_LABELS`)
- Modify: `apps/mengxi-dashboard/app.py` (append `"滨州储能"` to the `st.tabs` list and a `tab_binzhou` name to the unpacking; `with tab_binzhou: render_binzhou(_get_sqlalchemy_engine())`)
- Test: `tests/mengxi_dashboard/test_tabs.py`

**Interfaces:**
- Consumes: Task 2 `render_binzhou`, Task 5 `render_weiqiao`.
- Produces: `render_feeds(engine)`: `st.subheader("滨州储能 · book 16")` + `render_binzhou(engine)`, then `st.subheader("魏桥代理 · book 31")` + `render_weiqiao(engine)`.

- [ ] **Step 1: Write the failing tests**

In `tests/asset_risk/test_app_tabs.py`, append `"申报与出清"` to `ASSET_LABELS`. New `tests/mengxi_dashboard/test_tabs.py`:

```python
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_mengxi_dashboard_has_a_binzhou_tab():
    tree = ast.parse((ROOT / "apps/mengxi-dashboard/app.py").read_text())
    assign = next(n for n in ast.walk(tree) if isinstance(n, ast.Assign) and isinstance(n.value, ast.Call)
                  and getattr(n.value.func, "attr", "") == "tabs" and isinstance(n.targets[0], ast.Tuple)
                  and len(n.targets[0].elts) > 10)   # the top-level tab bar, not a sub-tab row
    labels = [e.value for e in assign.value.args[0].elts]
    assert labels[-1] == "滨州储能" and len(assign.targets[0].elts) == len(labels)
```

- [ ] **Step 2: Run to verify they fail**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/asset_risk/test_app_tabs.py tests/mengxi_dashboard/test_tabs.py -q`
Expected: 2 failed (label lists differ).

- [ ] **Step 3: Implement `tab_feeds.py` and the two app edits**

- [ ] **Step 4: Run the tests and check both apps locally against the replica**

Run: `~/.venvs/bess-platform/bin/python -m pytest tests/asset_risk/test_app_tabs.py tests/mengxi_dashboard/test_tabs.py tests/feed_views -q` → all pass.
Run: `scripts/local_apps.sh up asset-risk mengxi-dashboard`, open asset-risk → 申报与出清 and mengxi-dashboard → 滨州储能.
Expected: 滨州 shows the replica's days (history from 2026-12-04) with bid lines such as `电能量：仅截图申报，无价格` for days from 12-14; 魏桥 shows `暂无数据` (tables not created yet); no exceptions in either app's log. Then `scripts/local_apps.sh down`.

- [ ] **Step 5: Commit**

```bash
git add apps/asset_risk/tab_feeds.py tests/mengxi_dashboard/test_tabs.py
git commit -m "asset-risk 申报与出清 page (滨州 book 16, 魏桥 book 31); 滨州储能 tab in the Trader app" -- apps/asset_risk/tab_feeds.py apps/asset_risk/app.py tests/asset_risk/test_app_tabs.py apps/mengxi-dashboard/app.py tests/mengxi_dashboard/test_tabs.py
```

---

### Task 7: Rollout (each numbered step needs the owner's yes)

**Files:**
- Modify: `work/AGENTS.md` (temporary notice at the top; OneDrive only, never committed)
- Modify: `LATEST-IMAGES.md`, memory `project_capture_upload.md`

- [ ] **Step 1: Push the branch work**

Run: `git push origin main` from `~/bess-platform-local`. Expected: `main...origin/main` with nothing ahead. The upload job runs from this clone, so the `weiqiao` feed is live from the next slot (it has no runs until Codex writes one).

- [ ] **Step 2: Codex notice**

Add a temporary notice at the top of `work/AGENTS.md`: the `weiqiao` run folder (manifest kinds `bids`/`clearing`/`image`, `posted_at`, `files/bids.csv` with `ocr_agree` and 额定MW/最小技术MW, the exchange `.xls` originals, `images/`), `backfill: true` for history from 2026-11-30, results in `codex-capture/weiqiao/LAST_RESULT.json`, rejected runs in `weiqiao/rejected/`; link the spec. Verify: `grep -c "weiqiao" work/AGENTS.md` ≥ 1.

- [ ] **Step 3: (owner yes: schema) First 魏桥 load**

After Codex's first `weiqiao` run, the next slot's writer creates `thermal_bid_daily` and `thermal_clear_96`. Verify: `codex-capture/weiqiao/LAST_RESULT.json` has `status: shipped` and `db_writes` log lines `thermal_bid_daily <n> rows`, `thermal_clear_96 <n> rows`, with `n` matching `stats` × (10 or 96).

- [ ] **Step 4: (owner yes: deploy) asset-risk and mengxi-dashboard images**

Follow `LATEST-IMAGES.md` (next tag, `--platform linux/amd64`, register the task definition from the service's current tdArn). Verify: `docker buildx imagetools inspect <uri>:<tag> | grep Platform` lists `linux/amd64`; https://www.pjh-etrm.ai asset-risk 申报与出清 and mengxi-dashboard 滨州储能 render with live data.

- [ ] **Step 5: Record**

Append both deploys to `LATEST-IMAGES.md` and commit it with `git commit -- LATEST-IMAGES.md`; update memory `project_capture_upload.md` (feeds, rejected/, 魏桥 tables).
