# Lane data feeds + daily management digest — design

Date: 2026-12-16. Owner approved the scope (playback) and approach A in session.

## Intent

The owner wants the data and information that arrive in the work lanes to reach the platform apps and
management reporting every day, without a one-off 任务 brief for each batch. His example: the 01_trading
nomination data should be used by asset-risk and the Trader app.

Today Codex captures and OCRs source material into lane inboxes (`work/<lane>/inbox/…`), writes a note, and
often a 任务 brief; a Claude session then loads that batch by hand. Only the 蒙西 and 滨州 申报 flow
automatically (capture-upload, live 2026-12-15). Data that stays in a lane folder is invisible to the apps
and the agents, and moving it by hand costs Claude tokens and the owner's attention.

## Verified facts (recon 2026-12-16, read-only)

- **capture-upload** (`services/capture_upload/run.py`, launchd `ai.pjh-etrm.capture-upload`, 07:00/15:00/23:00):
  hard-coded `GROUPS = ("mengxi", "binzhou")`; per group: archive the run folder to
  `s3://bess-uploader-data-chen-singp-2026/codex-capture/<group>/runs/<run_id>/`, load, `confirm_writers`
  (ECS exit codes + log tails into `LAST_RESULT.json` `db_writes`), delete local files only after every
  writer succeeded, 3 failed slots in a row → Mac notification. Codex's capture is scheduled by
  `ai.pjh-etrm.codex-capture` at 06:30/14:00/22:30 (Feishu web, unattended).
- **Write path:** the Mac cannot reach RDS. Writes go JSON → S3 → one-off ECS task
  (`services/wecom_nominations/run_daily._launch_writer`, task family `bess-platform-mengxi-dashboard`,
  NAT-routed subnets, logs `/ecs/bess-platform`). The 滨州 loader (`services/shandong_storage/payload.py`)
  parses on the Mac and ships inline DDL + window DELETE + INSERT, so new parsing code needs no image deploy.
  Every app image (asset_risk, retail_risk, mengxi-dashboard) copies the whole `services/` and `libs/`.
- **Who reads what today:**
  - `bess_nomination_96` / `bess_actual_96` (蒙西): Trader app (`apps/mengxi-dashboard/app.py`), asset-risk
    收益瀑布 (`apps/asset_risk/tab_waterfall.py`, 申报腿 since 2026-09), `libs/trading_book/asset_book.py`,
    `libs/asset_risk/chain.py`.
  - `shandong_storage_bid_daily`, `_da_clear_96`, `_id_plan_96`, `_freq_clear_h` (滨州, book 16): loaded since
    2026-12-16; **no app reads them**. No app or lib mentions 滨州/binzhou.
  - `wind_daily_clearing` (零碳46, book 6): asset-risk `tab_wind_replication.py`; loaded by hand with
    `services/wind_settlement/load_clearing.py --file <日清算 workbook>` (upsert by datetime);
    成交单 by `load_trades.py` → `wind_trades`, `wind_trades_session`.
  - Retail books 21–30: `services/retail_risk/run_backfill.py --root data/trading --province … --kinds trades
    invoices mtm benchmarks contracts`, run by hand (files under OneDrive `data/trading/<province>/`).
  - 魏桥 agency books (31 = thermal units; 32 = a load book whose bills go to the retail tables): Codex's OCR output in `work/01_trading/inbox/weiqiao_wecom_2026/`
    (`nominations/bids_*.csv` — 运行日, 机组, 版本, 段, 出力MW, 报价元/MWh, 热态/温态/冷态启动, file;
    `nominations.json` with 额定MW and 最小技术MW; `clearing_96pt_*.csv` — 日期, 机组名称, 时刻, 出力 MW,
    电量 MWh, 电价 元/MWh, 标签, 开停). **No table exists.**
- **LLM without Claude tokens:** `services/feishu_groups/codex_text.generate(instructions, data, fields)` runs
  the Mac's Codex CLI (`codex exec --ephemeral …`); the 资管 group scan uses it since 2026-12-14.
- **Lane rules:** 03_hr_org and 09_management are restricted; 09 pulls facts from other lanes' notes and the
  platform and cites the source note for every number; material marked 机密 in another lane is not used in
  09; people topics are referenced, not copied. `work/` stays out of Git, KB, vault and engineering memory.

## Goals

1. Each recurring 01_trading dataset Codex captures reaches RDS in the first upload slot after its run
   folder is finished, passes validation, and is used by the app that needs it:

   | Feed | Source (Codex) | Tables | Apps |
   |---|---|---|---|
   | `mengxi` (live) | Feishu 储能场站日报群 workbooks | `bess_nomination_96`, `bess_actual_96`, `bess_dispatch_zones`, `bess_station_*` | Trader, asset-risk (unchanged) |
   | `binzhou` (loading, unused) | Feishu 滨州储能对接群 | `shandong_storage_*` | **new:** data views in asset-risk book 16 and Trader |
   | `weiqiao` (new) | WeCom 魏桥 group: bid screenshots → OCR; exchange clearing `.xls` | **new** `thermal_bid_daily`, `thermal_clear_96` | asset-risk book 31 (thermal units) |
   | `lingtan46` (manual → feed) | 日清算 workbook + 成交单 | `wind_daily_clearing`, `wind_trades*` | asset-risk book 6 (unchanged view) |
   | `retail` (manual → feed) | monthly 售电结算包 per province | retail_risk tables | retail-risk (unchanged views) |

   Book 32 (阳信汇宏 代理购电) is a load book: its bills reach retail-risk through the `retail` feed. The 魏桥
   capture holds no load 申报/出清 data (checked 2026-12-16), so the `weiqiao` feed covers book 31 only.

2. A daily cross-lane digest in `work/09_management/` for upward reporting: new facts, numbers, decisions,
   risks and asks from lanes 01, 02, 04, 05, 06, 07, 08, 10, each citing its source note, plus a platform
   data-status section.
3. Codex reads each run's outcome in `LAST_RESULT.json`; routine runs need no Claude receipt.

## Non-goals

- Claude does not build or change capture; that is Codex's.
- Second wave (02 budget workbooks, 05 T/E/A and 驾驶舱 snapshots): separate design later.
- ¥ attribution for 滨州 (收益瀑布 legs, capacity compensation, 调频 revenue): a separate later design.
- Trader agent tools for 滨州 (views only here). Retiring the old 蒙西 nomination job (owner decision).
- Sending anything: the digest is a file in 09, not a message.

## Anti-goals (a failure even if it runs)

- A wrong number in an app because OCR misread a screenshot. A gap is better than a wrong value.
- Zero-filled gaps.
- Two writers for one table with different logic (hand loads continuing beside a feed).
- Any job opening 03_hr_org or 09_management notes, or putting 机密 material into the digest.
- A daily LLM step that spends Claude tokens.

## Approaches

- **A — extend capture-upload into a feed registry (chosen).** Codex writes every recurring dataset as an
  immutable run folder, as 蒙西/滨州 do now; the existing upload job validates, archives, loads and reports
  per feed. Proven path, explicit completion marker, S3 audit copy, Codex sees results itself. Cost: Codex
  adapts each capture to the run-folder format; needs the Mac on, which Codex's capture already needs.
- **B — scan the lane inbox folders directly.** No change for Codex, but inbox layouts and file names change
  from session to session, there is no completion marker, and raw and derived files mix: silent misses and
  half-written reads. Rejected.
- **C — run everything in Hermes on ECS, reading OneDrive.** No Mac dependency for loading, but Mac→OneDrive
  uploads have stalled before (vault guard incidents), so data would arrive late or not at all; Codex needs
  the Mac anyway; the digest would cost Anthropic API calls. Rejected.

## Design

### 1. Handoff contract (Codex → Claude)

Unchanged layout: `~/Library/Application Support/bess-platform/codex-capture/<feed>/inbox/<run_id>/` with
`manifest.jsonl`, `files/`, optional `chat.json` and `images/`, and an empty `READY` written last; a run is
never modified after `READY`. Every manifest line carries `name`, `sha256`, `size`, `kind`, `source`,
`posted_at`. Per feed:

- `weiqiao`: `files/bids.csv` with the columns Codex already produces (see Verified facts) plus unit ratings
  (额定MW, 最小技术MW) and an `ocr_agree` flag per row (1 = two independent OCR reads of that segment agree);
  the bid screenshots in `images/`, referenced by the `file` column; and the exchange's original
  `可靠性机组组合出清结果.xls` files, which the loader parses itself (exact values, no OCR).
- `lingtan46`: the 日清算 workbook(s) (`kind: clearing`) and 成交单 files (`kind: trades`) as received.
- `retail`: the pack's files with `province`, `month` (YYYY-MM) and `kind` ∈ {trades, invoices, mtm,
  benchmarks, contracts} per file, matching `run_backfill` kinds.

Claude announces the contract to Codex with a temporary notice at the top of `work/AGENTS.md` pointing to this
document, as for the 申报 capture.

### 2. Upload job: feed registry

`GROUPS` becomes a registry of feeds in `services/capture_upload/run.py` (kept in that module so the existing
tests' monkeypatching and the launchd entry point stay as they are): each feed defines how it loads its runs
(returning the writer output and any rejected days), how it cleans up, and when it must wait. Slots, lock,
S3 archive layout (`codex-capture/<feed>/runs/<run_id>/`), `confirm_writers`, delete-after-success,
`LAST_RESULT.json` / `results/`, and the 3-strike notification stay as they are. Write paths:

- `weiqiao`: new `services/thermal_agency/payload.py` in the 滨州 pattern (parse on the Mac, inline DDL,
  DELETE window per (unit, run_day), INSERT, generic writer). No image deploy.
- `lingtan46`, `retail`: their loaders already write the DB. Run them as one-off ECS tasks on an image that
  ships them, with the files staged at an S3 prefix and downloaded inside the task (`--file` / `--root`
  pointing at the download). Before the first run, check the live image's copy of the loader and parsers
  matches main; if not, that image needs a deploy first.
  - `retail` (call made in review): `write_trades` / `write_volumes` replace a whole book on every load, by
    design for `run_backfill` over the full tree. Keep that: the feed files the run's documents into the
    canonical store `data/trading/<province>/` (OneDrive) at the paths the parsers glob, mirrors that province
    tree to S3, and reruns the province over the full tree, as the manual loads do today. All-or-nothing per
    province run; no loader change.
  - `lingtan46` (calls made in review): clearing stays a whole-workbook upsert (corrections overwrite).
    Trades: the feed skips files whose sha256 it already loaded; a known file name with new content replaces
    that file's rows (today `load_trades` ignores it: `ON CONFLICT (source_file, row_no) DO NOTHING`).
    `load_sessions` derives the year instead of assuming 2026 (needed before 2027-01).
- `mengxi`, `binzhou`: unchanged.

### 3. Validation (per feed, per day)

Never write a day that fails; never fill a gap with zeros. Days that pass are loaded; failed days are listed
in `LAST_RESULT.json` under `rejected` with reasons. After archiving, a run with rejected days moves to
`<feed>/rejected/<run_id>/`; Codex fixes the source and submits a new run.

- All new feeds: dates within the current year ± 1 (the 2029 lesson). `weiqiao` also within 14 days of
  `posted_at`, except runs marked `backfill: true`. Monthly and multi-month feeds (`lingtan46`, `retail`): no
  `posted_at` window, only "not in the future"; corrections overwrite. `mengxi` and `binzhou` keep their
  loaders' own date rules (mengxi re-parses whole monthly workbooks with the tab/A2 rule and year guard of
  2026-12-16; binzhou dates by posting day), so no window is added to them.
- `weiqiao` bids: only rows with `ocr_agree = 1` load; a unit-day with any disagreeing segment is rejected
  (a gap, never a guess). Then per (unit, run_day, version) segment MW strictly increasing within
  [最小技术MW, 额定MW], price non-decreasing within the sanity bounds [−100, 1500] ¥/MWh; the highest version
  wins. Apps label bid curves as OCR-derived.
- `weiqiao` clearing (from the exchange `.xls`, sheet 直调火电; the trading day comes from the file name
  `M.D可靠性机组组合出清结果.xls`, the year from `posted_at`): 96 slots (00:15 … 24:00) per unit-day; MW within
  [0, 额定MW]; MW = 0 ⇒ MWh = 0, otherwise 0.90 ≤ MWh ÷ (MW × 0.25) ≤ 1.00 (the exchange's 电量 is net of
  auxiliary use: observed ratio 0.941–0.943); price within [−100, 1500] ¥/MWh.
- Rule values from the data (2026-11-30 … 12-14): all three units 额定 660 MW, 最小技术 198 MW; bid prices
  −80 … 1300, cleared prices −85.78 … 1500. The price bounds are sanity bounds, not market rules: a value
  outside them is rejected for review.
- A rejection is per dataset: rejected bids for a unit-day do not block that unit-day's clearing.
- `lingtan46`, `retail`: the existing parsers' checks, plus month not in the future.

### 4. Apps

- **asset-risk book 16 (滨州): data views, no ¥ attribution (owner 2026-12-16, option 1).** A book 16 page
  showing per day: 申报 (报量报价, charge/discharge status, 调频 price), DA clearing 96, intraday plan and 调频
  clearing, with freshness and gap markers. No 收益瀑布 legs, no `STATIONS` entry. ¥ attribution is a separate
  later design. Facts it will need, from review: 滨州 bids are price/volume pairs or a 调频 price plus a
  24-hour status, with no MW curve and, since 12-14, prices only in screenshots; there is no metering; the
  intraday plan has no price. The waterfall's 申报腿 is nominated MW × 15-min RT nodal price + discharge ×
  capacity compensation, and assets missing from the 蒙西 rate map get the 350 default
  (`libs/asset_risk/waterfall.py`). `STATIONS` in `libs/trading_book/registry.py` also drives the 蒙西 nodal
  writer, zone forecast and strategy batch.
- **Trader (`apps/mengxi-dashboard`):** a 滨州 section: daily bid, DA clearing 96, ID plan 96, frequency
  clearing, with data freshness.
- **asset-risk book 31 (魏桥 thermal units, agency):** per unit and day, bid curve against cleared output,
  cleared energy and price. Agency fee P&L stays as configured.
  The bid curve is piecewise linear between its points, never stepped (山东电力市场规则 8.3.4–8.3.5; Codex
  check 2026-12-17); `services/thermal_agency/curve.bid_price_at` is the one interpolation for calculations.
- **asset-risk book 6, retail-risk:** views unchanged; data now arrives through the feed.
- Every touched view shows the latest loaded day and marks missing days as gaps.

### 5. Daily management digest (09)

- launchd `ai.pjh-etrm.lane-digest`, daily 08:00 (after the 07:00 upload), `services/lane_digest/run.py`.
- Input: `.md` notes modified in the last 24 h at the top level of lanes 01, 02, 04, 05, 06, 07, 08, 10,
  plus `01_trading/资管群_feed/` and `05_asset_management/feishu_scan/`. Never `inbox/` (raw transcripts and
  OCR). The job never lists or opens `03_hr_org/` or `09_management/` (it only writes its output file into 09).
- Skipped (calls made in review): `CLAUDE.md`, `AGENTS.md`; any note whose name or text carries a marker from
  `codex_text.safe_text` (机密, 不做汇报用, confidential, 勿外传, 不得外传); and per-lane exclude patterns kept
  outside Git in a local config file, seeded from the lane rules files (e.g. 04's 经评 note). The Codex
  instructions also exclude opinions about people, HR, pay, performance and feedback on the owner (09's rule).
- One Codex call per lane with changes; input capped per lane, newest notes first, to stay inside the
  360 s CLI timeout; truncation is noted in the output.
- Deterministic section: platform data status from each feed's `LAST_RESULT.json` (latest loaded day,
  failures, rejected days, gaps).
- LLM section via `codex_text.generate` (no Claude tokens): per lane at most 5 bullets — new facts and
  numbers, decisions, risks, asks for the owner — each citing its source note path; numbers copied verbatim,
  nothing added that is not in the notes, uncertain items marked 待核.
- Output: `work/09_management/跨lane日报/<YYYY-MM-DD>.md`; no KB, vault, Git or messages. Files the job could
  not read (OneDrive placeholders) are listed at the end; a quiet day writes a one-line file.

### 6. Backfill

Codex repackages what already sits in `work/01_trading/inbox/` as run folders marked `backfill: true` (魏桥
from 2026-11-30; 零碳46 from August; retail months not yet in retail-risk), so history passes the same
validation. No separate backfill code.

### 7. Rollout (each step needs the owner's yes)

1. Feed registry refactor with `mengxi`/`binzhou` unchanged (no behaviour change; tests prove it).
2. `binzhou` app wiring: asset-risk + mengxi-dashboard deploys.
3. `weiqiao`: new tables (schema change) + payload + asset-risk view + Codex notice; backfill.
4. `lingtan46`, then `retail`: feed loaders (image check/deploy if needed); hand loads stop.
5. Digest job.

### 8. Testing

- Feed unit tests with fixtures: good day, malformed CSV, OCR misread (non-monotonic curve, MW above rating),
  2029 date, duplicate versions.
- Upload job: fake run folders per feed (extend `tests/capture_upload/test_run.py`): archive before delete,
  rejected path, retry streak, `LAST_RESULT.json` shape.
- Loaders: dry-run mode prints counts without DB access.
- Digest: fixture lanes with a 机密 note, a 03 folder and a 09 folder → excluded; every bullet cites a source.
- Apps: new views run locally against the replica (`scripts/local_apps.sh up asset-risk mengxi-dashboard`).

## Found during review (out of scope, flagged to the owner)

- The retail-risk app's single-file trade upload (`apps/retail_risk/tab_data_upload.py`) calls `write_trades` /
  `write_volumes`, which delete the whole book before inserting: uploading one month's file replaces every
  other month of that book. Not changed here.

## Left to the builder

- Column types and keys of `thermal_bid_daily` / `thermal_clear_96`; asset codes for the 魏桥 units.
- Exact plug-in points for 滨州 in `tab_waterfall.py` and `asset_book.py`; layout of the new views.
- Digest prompt wording and bullet format.
- Which image runs the `lingtan46` / `retail` loaders.
