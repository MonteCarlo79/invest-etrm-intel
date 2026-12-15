# 滨州储能对接群 Capture + Feishu Seen-Key Fix — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Mac nomination collector also reads the Feishu 滨州储能对接群 every run, read-only. It extracts each trading day's bid from chat text and the four clearing file types into four new RDS tables. It also stops re-downloading every 蒙西 group file about 3 times.

**Architecture:**
- `feishu_fetch.py` opens both groups in one headless browser session, with no keyboard input. Files-tab rows get a stable key (name|size|sender|post-date) and per-key counts.
- A new `feishu_chat.py` reads and stores group messages, with exact send times decoded from message ids.
- A new package `services/shandong_storage/` (`results.py`, `bids.py`, `payload.py`) turns stored messages and downloaded files into table rows.
- `run_daily.py` ships those rows through the existing S3 + ECS writer path.

**Tech Stack:** Python 3.13, Playwright (sync, headless Chromium), openpyxl, xlrd, SQLAlchemy (in the ECS writer), pytest.

**Spec:** `docs/superpowers/specs/2026-12-12-binzhou-group-capture-design.md`, including "Revision 2026-12-15". The request is the brief `work/01_trading/任务_trader_滨州每日申报采集_20261212.md` (read only; the only write there is the final 回执).

## Global Constraints

- **Feishu is read-only.** No `keyboard.type`, `keyboard.press` (except `Escape` to close a menu), sending, reacting or editing. The only clicks allowed: a group name in the chat list, the HistorySearch button, the Files tab, a row's MoreOutlined menu, and Download.
- **The 蒙西 job must keep working.** A failure in the 滨州 group, the chat reader, the parser or the ship is logged and isolated. Existing ships run unchanged.
- **Message time** = `int(id) >> 32` Unix seconds, shown in Asia/Shanghai.
- **Unit and component:** unit `滨州远凌新能源有限责任公司` → asset_code `binzhou`. Component: bare name → `net`, `(发电)` → `gen`, `(用电)` → `load`. Other units are skipped and logged.
- **Trading day:**
  - `da` and `fm_da`: posted_at.date() + 1 if posted_at.time() ≥ 12:00, else posted_at.date();
  - `id_plan` and `fm_id`: posted_at.date();
  - bids, `status` and `status_default`: posted date + 1.
- **Bid people:** BIDDERS = ("高婷婷", "李菲"); SUBMITTERS = ("用户174271",); CUTOFF = 17:00 (env `SHANDONG_BID_CUTOFF=HH:MM`, flagged provisional).
- **Paths:**
  - 蒙西 drop: `FEISHU_ROOT` unchanged.
  - 滨州 root: `~/Library/Application Support/bess-platform/shandong-binzhou` (env `SHANDONG_BINZHOU_DROP`), holding `files/YYYY-MM/`, `chat.json`, `.seen_v2.json`, `manifest.jsonl` and `logs/`.
  - Write-only mirror: `data/raw/nomination/山东滨州储能/飞书/YYYY-MM/`, only when that folder exists (the launchd checkout).
- **Seen state:**
  - `<drop>/.seen_v2.json` = {"version": 2, "counts": {key: n}}. The old `.seen.json` is never read or changed.
  - Key = `f"{name}|{size}|{re.sub(r'\s+','',sender)}|{post_date.isoformat()}"`.
- **Tables** (schema `marketdata`):
  - `shandong_storage_da_clear_96`, PK (asset_code, trading_day, component, slot);
  - `shandong_storage_id_plan_96`, PK (asset_code, trading_day, minute_of_day);
  - `shandong_storage_freq_clear_h`, PK (asset_code, trading_day, market, component, hour);
  - `shandong_storage_bid_daily`, PK (asset_code, trading_day).
  - The writer creates them if missing (`CREATE TABLE IF NOT EXISTS`). For each (table, asset_code, trading_day[, market]) in the payload it deletes and then inserts, all in one transaction.
- Real station and group files are never committed; tests build synthetic workbooks and messages.
- Commit with `git commit -- <paths>` in the worktree, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Test command for every task: `~/.venvs/bess-platform/bin/python -m pytest -q tests/wecom_nominations tests/shandong_storage`.

## Review Focus

- **Unreadable time label** (weekday name, other locale) on a Files-tab row: the row is never keyed under today's date. It is skipped, counted `unparsed` and logged. Test in Task 1.
- **Chat opens at the first unread message:** the reader still reaches the newest message before scrolling up. Test in Task 3.
- **Bid-looking message from a sender not on the allowlist:** stored in `messages` flagged `unlisted`, not applied, and `unlisted_sender` set. Test in Task 5.
- **Result file with no matching chat message:** not stored under a guessed day; counted `unmatched`. Test in Task 6.
- **Result re-posted for the same trading day:** the latest `posted_at` replaces the earlier rows; no mixing. Test in Task 6.

---

### Task 1: Stable Files-tab key with per-key counts

**Files:**
- Modify: `services/wecom_nominations/feishu_fetch.py`
- Test: `tests/wecom_nominations/test_feishu_seen.py`

**Interfaces:**
- Produces:
  - `FileRow(NamedTuple): name, size, sender, label`
  - `parse_row(text: str) -> FileRow | None`
  - `label_date(label: str, today: date) -> date | None`: accepts `HH:MM` (today), `Yesterday`, `Mon D`, `Mon D, YYYY`; no year means the most recent past date.
  - `seen_key(row: FileRow, today: date) -> str | None`
  - `Seen.load(path) -> Seen`, `.count(key) -> int`, `.add(key)`, `.save()`
  - `pick_download(keys: list[str | None], seen: Seen, k_max: dict, clicked: dict) -> int | None`

- [ ] **Step 1: Failing tests**

```python
def test_label_roll_over_is_same_key():
    r1 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 11:06")
    r2 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 Yesterday")
    r3 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 Dec 10")
    assert seen_key(r1, date(2026,12,10)) == seen_key(r2, date(2026,12,11)) == seen_key(r3, date(2026,12,13))

def test_unparseable_label_is_skipped():          # Review Focus 1
    assert seen_key(parse_row("x.xlsx 10.6 KB 高婷婷 Monday"), date(2026,12,15)) is None
    assert pick_download([None], Seen({}), {}, {}) is None

def test_year_rollover_and_explicit_year():
    assert label_date("Dec 30", date(2027,1,2)) == date(2026,12,30)
    assert label_date("Dec 9, 2025", date(2026,12,15)) == date(2025,12,9)

def test_sender_whitespace_normalized():
    a = parse_row("聊天记录.zip 1.8 MB xinyu sui (xinyu.sui) Dec 7"); b = parse_row("聊天记录.zip 1.8 MB xinyu sui(xinyu.sui) Dec 7")
    assert seen_key(a, date(2026,12,15)) == seen_key(b, date(2026,12,15))

def test_seen_rows_not_redownloaded():
    s = Seen({"A": 1, "B": 1}); assert pick_download(["A", "B"], s, {}, {}) is None

def test_same_day_duplicates_downloaded_once_each():
    s, k_max, clicked = Seen({"A": 1}), {}, {}
    assert pick_download(["A", "A", "B"], s, k_max, clicked) == 0   # newest A first
    s.add("A"); clicked["A"] = 1
    assert pick_download(["A", "A", "B"], s, k_max, clicked) == 2   # A done, then B

def test_seen_store_roundtrip(tmp_path): ...  # add/save/load keeps counts; file has "version": 2
```

- [ ] **Step 2:** Run the test command. Expect FAIL (names undefined).
- [ ] **Step 3:** Implement the interfaces.
  - Row regex: `^(?P<name>.+?\.[A-Za-z0-9]{2,5})\s+(?P<size>[\d.]+\s*[KMG]?B)\s+(?P<sender>.+?)\s+(?P<label>\S.*)$`.
  - `pick_download` updates `k_max[k] = max(k_max.get(k,0), visible count)`. For the first visible key with `k_max[k] > seen.count(k)`, it returns the index of that key's `clicked.get(k,0)`-th visible row from the top. Otherwise it returns None.
  - Keep `row_key` and `unique_dest` unchanged (tested elsewhere).
- [ ] **Step 4:** Run the test command. Expect PASS.
- [ ] **Step 5:** Commit `Feishu Files tab: stable key name|size|sender|post-date with per-key counts`.

### Task 2: Read-only fetcher for both groups in one session

**Files:**
- Modify: `services/wecom_nominations/feishu_fetch.py`, `services/wecom_nominations/run_daily.py` (`fetch_feishu`)
- Test: `tests/wecom_nominations/test_feishu_groups.py`

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - `GroupConfig(name: str, drop_root: Path, manifest: bool, read_chat: bool, mirror: Path | None)`
  - `GROUPS: list[GroupConfig]` = [资产管理-储能场站日报群 → FEISHU_ROOT, no manifest, no chat, no mirror; 滨州储能对接群 → BINZHOU_ROOT, manifest, chat, mirror]
  - `BINZHOU_ROOT: Path`
  - `class GroupNotFound(RuntimeError)`
  - `open_group(pg, name: str, reload: bool) -> None`
  - `fetch(max_files: int = 40, only: str | None = None) -> dict[str, dict]`: stats per group, with an `error` key when the group failed.
  - Downloads go to `drop_root/files/YYYY-MM/` for the 滨州 group and `drop_root/YYYY-MM/` for 蒙西 (as today).
  - Manifest lines are JSON {name, size, sender, row_date, seq, downloaded_at, path}, where `seq` = seen count before the download and `path` is relative to drop_root.

- [ ] **Step 1: Failing tests**
  - `test_open_group_never_types`: a fake page whose `get_by_text().first.wait_for` raises → `GroupNotFound`, and the fake keyboard recorded no `type` or `press` calls.
  - `test_one_group_failure_does_not_stop_the_other` (monkeypatch `_fetch_group`): the first group raises, so the result has `error` for group 1 and stats for group 2.
  - `test_groups_config`: two groups; the 滨州 drop_root is not inside FEISHU_ROOT.
  - `test_manifest_line_written(tmp_path)`: `_record_download(cfg, row, key, seq, dest)` appends one JSON line with the fields above.
  - `test_mirror_copy_best_effort(tmp_path)`: copies when the mirror's parent exists, does nothing when it doesn't.
- [ ] **Step 2:** Run the test command. Expect FAIL.
- [ ] **Step 3:** Implement.
  - One `sync_playwright` session: `goto(MESSENGER)` once, then `open_group(..., reload=False)` for the next group.
  - The Meta+K fallback is removed.
  - The existing loop now uses `pick_download`; the per-group seen file is `drop_root/.seen_v2.json`.
  - `GroupNotFound` → `_notify("Feishu group not found: <name> — pin it in Feishu")` and the next group runs.
  - No chat hook yet; Task 3 adds it.
  - `run_daily.fetch_feishu()` logs one line per group.
- [ ] **Step 4:** Run the test command. Expect PASS.
- [ ] **Step 5:** Live check, read-only, into temp roots:
  - Run `FEISHU_NOMINATION_DROP=$T1 SHANDONG_BINZHOU_DROP=$T2 python -m services.wecom_nominations.feishu_fetch --max-files 5` twice.
  - Expected: run 1 downloads ≤5 per group; run 2 downloads only what run 1's cap left behind, never a file already downloaded; logs show both groups opened by click.
- [ ] **Step 6:** Commit `Feishu fetch: both groups in one read-only session, no typing, per-group isolation`.

### Task 3: Chat reader and message store

**Files:**
- Create: `services/wecom_nominations/feishu_chat.py`
- Modify: `services/wecom_nominations/feishu_fetch.py` (for `read_chat` groups, call `feishu_chat.read_and_store(pg, cfg.drop_root / "chat.json")` before opening the Files tab; a failure is logged in that group's stats and the Files tab still runs)
- Test: `tests/wecom_nominations/test_feishu_chat.py`

**Interfaces:**
- Produces:
  - `normalize(items: list[dict]) -> list[dict]`: input items are {id, self, name, text, cls}. Messages come out as {id, time (ISO +08:00), sender, self, kind ∈ text|post|file|image|system|other, text, file_name, file_size, recall_notice}.
  - `merge(store: dict[str, dict], scanned: list[dict]) -> dict`: returns stats {new, recalled, edited}.
  - `collect(evaluate, wheel, stop_before: datetime, max_steps: int = 150) -> list[dict]`: pure scroll loop over two callables.
  - `read_and_store(pg, path: Path, window_h: int = 72) -> dict`
  - `load_store(path) -> dict`, `save_store(path, store)` (atomic write).

- [ ] **Step 1: Failing tests** (ids built as `(unix << 32) | 7`)
  - `test_normalize_carries_sender_and_parses_file`:
    - input: a text item from 高婷婷 at 12-05 14:44:47, then a file item with an empty name and text `日前充放电填充模板.xlsx\n10.6 KB`;
    - expected for the file item: sender 高婷婷, file_name `日前充放电填充模板.xlsx`, file_size `10.6 KB`, time `2026-12-05T14:48:52+08:00`.
  - `test_system_items_do_not_take_or_break_sender`: a system item between two messages from the same person has sender "", and the next item keeps the name.
  - `test_recall_marks_stored_message_only_by_same_id`:
    - the store holds id X with text "申报价格3元";
    - the scan returns id X as system "高婷婷 recalled a message." → `recalled` is True and the text is kept;
    - an id simply absent from the scan stays unchanged.
  - `test_edit_keeps_history`: the same id with new text → `text` updated and `edits` holds the old text.
  - `test_collect_scrolls_to_bottom_first` (Review Focus 2):
    - FakeList has 60 items, the window starts at item 20 (first unread), and wheel moves it;
    - `collect` returns items 0..59 when `stop_before` predates item 0, and returns the newest item 59.
  - `test_collect_stops_at_stop_before`: stops after passing an item older than `stop_before`, plus at least one item that carries a name.
- [ ] **Step 2:** Run the test command. Expect FAIL.
- [ ] **Step 3:** Implement.
  - The JS item extractor is a copy of `services/feishu_groups/scan.py::_JS_ITEMS` (keep that file untouched; attribute the copy in a comment).
  - `collect` wheels +2000 until the max id is unchanged for 3 steps, then −700 until the stop condition is met or the top is reached (6 unchanged steps).
  - `read_and_store` sets `stop_before = min(now − window_h, time of the store's max id)`.
  - Recall text is matched with `recalled a message|撤回了一条消息`.
  - Kinds are derived from `cls` as in `scan._kind`, plus `system` for `system-text`.
- [ ] **Step 4:** Run the test command. Expect PASS.
- [ ] **Step 5:** Live check into a temp root:
  - Run `python -c "…read_and_store…"`. Expected: ≥128 messages and the newest message dated today or the latest posting day.
  - Run it a second time: `new` = only messages posted in between, and `recalled` is 0 unless a recall happened.
- [ ] **Step 6:** Commit `Feishu chat reader: id-timed messages, sender carry-forward, recall by id, scroll to newest first`.

### Task 4: 山东 result-file parsers

**Files:**
- Create: `services/shandong_storage/__init__.py`, `services/shandong_storage/results.py`
- Test: `tests/shandong_storage/test_results.py`

**Interfaces:**
- Produces:
  - `kind_of(file_name: str) -> str | None`: strip the extension and a ` (N)`/`(N)` suffix, then match the prefixes:
    - 发电侧日前交易结果查询 → `da`
    - 日内机组计划出清数据 → `id_plan`
    - 调频市场日前出清结果 → `fm_da`
    - 调频市场日内出清结果 → `fm_id`
    - 日前充放电填充模板 → `status`
    - 滨州北海储能充放电状态缺省参数 → `status_default`
  - `read_rows(path) -> list[list]`: xls via xlrd, xlsx via openpyxl, first sheet.
  - `parse_da(rows) -> list[dict]`: {asset_code, component, slot, time_label, mw, mwh, price, label, on_off}.
  - `parse_id_plan(rows) -> list[dict]`: {asset_code, minute_of_day, time_label, plan_mw}.
  - `parse_fm(rows) -> list[dict]`: {asset_code, component, hour, won, price}.
  - `parse_status(rows) -> list[str] | None`
  - `trading_day(kind: str, posted_at: datetime) -> date`
- Columns are found by header text; data starts on the row after the header.

- [ ] **Step 1: Failing tests** (synthetic workbooks via openpyxl; xls covered through `read_rows` with xlrd monkeypatched)
  - `test_kind_of_strips_suffix`: `kind_of("调频市场日内出清结果 (2).xlsx") == "fm_id"`; `kind_of("关于….pdf") is None`.
  - `test_parse_da_slots_and_components`: 288 rows (net/发电/用电 × 96, labels 00:15…24:00) → 96 rows per component, slot 1 = 00:15, slot 96 = 24:00, and Σ mwh(net) equals Σ of the 电量 column for the bare unit.
  - `test_parse_da_drops_incomplete_component`: 95 rows for `gen` → `gen` dropped and logged, `net` kept.
  - `test_unknown_unit_skipped`.
  - `test_parse_id_plan_minutes`: 08:00 → 480, 24:00 → 1440; 65 rows.
  - `test_parse_fm_hours_and_award`: `"3:00", "中标", "1.00"` → hour 3, won True, price 1.0; a blank row → won False, price None.
  - `test_parse_status_24`: 24 states in 时刻点 order; 23 rows → None.
  - `test_trading_day_rules`:
    - `da` 2026-12-05 20:25 → 12-06;
    - `fm_da` 2026-12-11 23:42 → 12-12;
    - `da` 2026-12-06 09:00 → 12-06;
    - `id_plan` 2026-12-05 15:01 → 12-05;
    - `fm_id` 2026-12-10 08:43 → 12-10.
- [ ] **Step 2:** Run the test command. Expect FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the test command. Expect PASS. Smoke: parse the local recon downloads in `/tmp/probe` (never committed) and print row counts per kind.
- [ ] **Step 5:** Commit `山东 storage result parsers: DA 96, intraday plan, FM hourly, declared status`.

### Task 5: Bid derivation from chat messages

**Files:**
- Create: `services/shandong_storage/bids.py`
- Test: `tests/shandong_storage/test_bids.py`

**Interfaces:**
- Consumes: messages from Task 3 (non-recalled ones are applied; recalled ones are listed with flag `recalled`).
- Produces:
  - `classify(text: str) -> dict | None`: {mode: 'energy'|'fm'|None, charge, discharge, efficiency, fm_price, no_change}.
  - `derive(messages: list[dict], statuses: list[dict]) -> list[dict]`: one row per trading day, with the bid_daily columns. `statuses` items are {posted_at, sender, kind 'status'|'status_default', states, message_id}.
- Patterns:
  - energy: `申报充电\s*(-?\d+(?:\.\d+)?)\s*[，,]\s*放电\s*(-?\d+(?:\.\d+)?)`;
  - fm: `申报调频` plus `申报价格\s*(\d+(?:\.\d+)?)\s*元`;
  - efficiency: `转换(?:效)?率[^\d%]{0,6}(\d+(?:\.\d+)?)\s*%`;
  - no-change: `无需修改|无需更改|不变`.
- Rules:
  - The last mode message before the cutoff wins; the losing mode's fields are NULL.
  - The last efficiency before the cutoff wins.
  - `submitted_at` = the first SUBMITTERS message (image or post, or text containing 已提交) after the last applied bid message and before the cutoff.
  - `status_24h`: that day's last `status` from BIDDERS before the cutoff, else the latest `status_default` posted at or before that time; `status_source` set accordingly.
  - A row exists only if the day has an applied bid message or a status file.

- [ ] **Step 1: Failing tests**, using messages copied from the observed 12-05 → 12-11 timeline:
  - `test_energy_bid_with_same_day_efficiency_correction`:
    - 12-06 10:45 "…效率94%" then 14:39 "…效率93%，把上午申报的储能转换效率改到93%", plus a 用户174271 image at 14:48:57;
    - expected row trading_day 2026-12-07: mode energy, charge −80, discharge 60, efficiency 93, submitted_at 14:48:57, bid_date 2026-12-06.
  - `test_switch_energy_to_fm_same_day`:
    - 12-08 10:37 energy −80/80 93%, then 14:43 "明天申报策略调整，明日申报调频 申报价格2元", then 14:52:24 image and 14:52:25 已提交;
    - expected for 2026-12-09: mode fm, freq_bid True, freq_price 2.0, charge None, efficiency 93, submitted_at 14:52:24.
  - `test_fm_correction_last_before_cutoff_wins`:
    - 12-09 10:34 10.9元, 10:37 "储能转换率先填93%", 14:36 2元, 14:41:54 image;
    - expected for 2026-12-10: freq_price 2.0, efficiency 93, submitted_at 14:41:54.
  - `test_late_message_flagged`: a 17:30 "申报价格5元" is not applied; it appears in `messages` with flag `late`.
  - `test_unlisted_sender_flagged` (Review Focus 3): 'zhiqiang hou' "明日申报调频 申报价格3元" → not applied; `unlisted_sender` True.
  - `test_no_change_kept_not_applied`: "申报策略无需修改" is in `messages` with flag `no_change` and the values come from the morning bid.
  - `test_status_template_then_default`: a template that day → 'template'; a day without one but after a default → 'default'.
  - `test_recalled_message_ignored`.
  - `test_cutoff_env_override` (monkeypatch env `SHANDONG_BID_CUTOFF=14:40` → the 12-09 row keeps 10.9; `cutoff_provisional` stays True).
- [ ] **Step 2:** Run the test command. Expect FAIL.
- [ ] **Step 3:** Implement. Read the cutoff from env at `derive` call time.
- [ ] **Step 4:** Run the test command. Expect PASS.
- [ ] **Step 5:** Commit `滨州 bids from chat: energy/调频 modes, efficiency, submitter evidence, provisional 17:00 cutoff`.

### Task 6: Payload, DDL, writer and run_daily wiring

**Files:**
- Create: `services/shandong_storage/payload.py`, `db/ddl/marketdata/shandong_storage.sql`
- Modify: `services/wecom_nominations/run_daily.py`, `docs/business_views.md`, `tests/wecom_nominations/test_ship_resilience.py`
- Test: `tests/shandong_storage/test_payload.py`

**Interfaces:**
- Consumes: Tasks 2–5.
- Produces:
  - `match_files(manifest: list[dict], messages: list[dict]) -> list[dict]`: adds message_id and posted_at, or `unmatched`. Matching key: (file_name, file_size, sender without spaces, message date == row_date). The entry takes the `seq`-th candidate by id (or the last candidate, flagged `seq_overflow`).
  - `build(root: Path) -> dict`: {da, id_plan, fm, bids, stats}.
  - `DDL: str`, `writer_script(bucket: str, key: str) -> str`
  - CLI: `python -m services.shandong_storage.payload --root DIR` prints the bid rows and per-table counts (no DB).
  - In `run_daily`: `collect_shandong() -> dict | None` and `ship_shandong_storage(payload, tag)`; the ship loop gains `("shandong_storage", ship_shandong_storage, shandong_payload)`.

- [ ] **Step 1: Failing tests**
  - `test_unmatched_file_not_stored` (Review Focus 4): a manifest file with no chat message → no rows, `stats["unmatched"] == 1`.
  - `test_repost_latest_wins` (Review Focus 5): two `da` files for the same trading day with different prices → only the later `posted_at`'s 288 rows.
  - `test_payload_rows_shapes`: row keys equal the table columns; trading_day is an ISO string; status_24h, messages and effective_message_ids are JSON strings.
  - `test_ddl_file_matches_module`: the file text == `payload.DDL`.
  - `test_writer_script_compiles_and_replaces_per_day`: `compile()` succeeds; the script contains a `DELETE FROM marketdata.shandong_storage_da_clear_96` keyed by asset_code and trading_day.
  - `test_ship_resilience` (existing): also stubs `collect_shandong` and `ship_shandong_storage`; the expected ship list gains `"shandong_storage"`.
- [ ] **Step 2:** Run the test command. Expect FAIL.
- [ ] **Step 3:** Implement.
  - Columns are exactly those in Global Constraints. `bid_daily` adds bid_date, mode, freq_bid, status_source, submitted_at, cutoff, cutoff_provisional, unlisted_sender, effective_message_ids, messages, raw_text and updated_at.
  - The S3 key is `zones/shandong_storage_{tag}.json`.
  - `collect_shandong` runs inside try/except after the 蒙西 parse.
  - Add one `docs/business_views.md` row for the four tables. Pitfalls to state: the day rule, the provisional cutoff, the energy/调频 modes, no actuals, and history from 2026-12-04.
- [ ] **Step 4:** Run the test command. Expect PASS.
- [ ] **Step 5:** Local dry run on the Task 2/3 temp roots: `python -m services.shandong_storage.payload --root $T2`. Expected:
  - bid rows for trading days 2026-12-06 → the latest posting day + 1, with values as in Task 5;
  - `da` days 12-06, 12-07 and 12-08;
  - `fm` days from 12-09;
  - Σ net `mwh` per `da` day equals the file's 电量 sum for the bare unit;
  - `unmatched` 0.
- [ ] **Step 6:** Commit `滨州 capture: payload, DDL, S3+ECS writer, run_daily wiring, business view`.

### Task 7: Deploy and acceptance (owner yes required)

- [ ] **Step 1:** Final whole-branch review by a fresh reviewer; fix pass; merge to main; push.
- [ ] **Step 2: Ask the owner for an explicit yes.** Name exactly:
  - (a) the four new RDS tables, created by the writer, plus the backfill from 2026-12-04;
  - (b) updating `run_daily.py` and `feishu_fetch.py` in the OneDrive checkout and adding `feishu_chat.py` and `services/shandong_storage/` there. These are the files launchd runs at 11:00, 13:00, 16:00 and 19:00. The plist does not change.
- [ ] **Step 3:** After the yes:
  - `cmp` each existing OneDrive file against the pre-merge main version, then copy and run an import check from the OneDrive checkout.
  - Run one collector cycle by hand and watch the log: both groups fetched; the 蒙西 ships unchanged; `shandong_storage` shipped.
- [ ] **Step 4:** Verify on RDS through an ECS run-task query:
  - row counts per table and day;
  - the brief's checks, reported per posting day and per trading day;
  - DA Σ mwh = the file's 电量 sum;
  - trading-day cross-check: each `da` day's hourly mean price against `marketdata.spot_prices_hourly` 山东 DA for that day and the neighbouring days (the assigned day must fit best);
  - `fm` awards occur only at or above the day's bid `freq_price` (12-11: 1元 bid, awards at 1.00).
- [ ] **Step 5:** Append `## 回执 (Claude Code, 2026-12-15)` to the brief, covering changes, tables, coverage, the differences from the brief's examples, the 3-h finding, open items (real cutoff, allowlist, actuals source) and what Codex should re-check. Update memory and MEMORY.md, then commit and push.
