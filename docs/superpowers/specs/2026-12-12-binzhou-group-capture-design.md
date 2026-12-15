# 滨州储能对接群 capture — design

Date: 2026-12-12 · Status: DRAFT for owner approval (three open items resolved by defaults, below) · Pillar 3 (trading data) · Asset: 滨州储能 (asset-risk book 16, 山东, 102 MW)

## Intent

滨州储能 trades in the 山东 spot market under 报量报价: each day an operator bids a charge price and a discharge price
(the 报价差), a declared round-trip efficiency, and separately a 调频 (frequency-regulation) price. This is unlike 蒙西
(报量不报价: an MW nomination curve, price-taker). Everything for 滨州 now flows through one Feishu group,
**滨州储能对接群** (created 2026-12-04: "后续滨州储能的相关提报事宜在此群开展"). Today the platform sees none of it:
滨州 has monthly settlement bills only.

Goal: capture, automatically and read-only, the daily **bids** (from chat text) and the daily **market results**
(from posted files) into RDS, so a later project can attribute strategy → clearing → execution for 滨州 the way the
trading book does for 蒙西. Attribution itself is a later project; this one only captures and stores.

## Verified facts (recon 2026-12-11/12, read-only)

- The group is on Feishu (envision-energy.feishu.cn, tagged External). The existing Feishu login session reads it.
  The Files tab goes back to 2026-12-05. The chat starts 2026-12-04. 110 messages, 22 files.
- **Per-message send time is exact.** Every message element carries a numeric `data-id`; its upper 32 bits are the
  Unix send time in seconds (checked against known messages: the 12-06 14:39 "改到93%" correction, the 12-08 14:52
  "已提交"). Recalled messages vanish from the page (they are not applied).
- **Bid messages** (all from the station-side operators), posted most days at 10:30–11:05, sometimes corrected in the
  afternoon (14:36–14:43), confirmed by a 「已提交」 reply from the submitter account (12:36, 14:52, 10:58, 11:05):
  - 明日申报电能量 / 申报充电-80，放电60 / 储能转换效率94%
  - 明日申报调频 / 申报价格2元
  - corrections restate part or all of a bid ("把上午申报的储能转换效率改到93%", a changed price, "申报策略无需修改",
    "上午申报无需更改")
  - the same day's 日前充放电填充模板.xlsx is re-posted with the bid (a default 24-hour state fill; it carries no price)
  - 12-05→12-07 bids were energy (charge −80, discharge 60/80; efficiency 94→93%); from 12-08 14:43 the bids are 调频
    (2, 10.9, 2, 1, 1 元 for 12-09…12-12).
- **Reading of the numbers (provisional; the owner could not confirm):** 申报充电-80 / 放电60 look like offers in
  ¥/MWh. Evidence: the market floor is
  −80; the 12-08 day-ahead result charged 5.75 h at 118–356 ¥/MWh and discharged 2.75 h at 1,227–1,500 ¥/MWh
  (a price-taker pair whose 报价差 is 140). FM bids of 1 元 cleared at 1.00 in the 12-10 result.
- **Result files** (posted by the submitter account), one unit, 滨州远凌新能源有限责任公司:

  | File | Content | Posted | Trading day |
  |---|---|---|---|
  | 发电侧日前交易结果查询.xls | DA result, 96 × (MW, MWh, price, 开停), rows for the unit plus 发电/用电 splits | ~20:00–21:15 on D-1 | D |
  | 日内机组计划出清数据.xlsx | intraday plan, 08:00→24:00, MW | ~08:30–09:06 on D | D |
  | 调频市场日前出清结果.xlsx | hourly 中标 + price (unit + 发电/用电) | ~19:25–22:17 on D-1 | D |
  | 调频市场日内出清结果.xlsx | same, intraday | ~08:28–09:00 on D | D |

  No file contains a date. The 24-hour state files carry no date either.
- Submission deadline: not stated in the chat, and the owner does not know it. Bids were accepted as late as 14:52
  (12-08). Over 12-05→12-11 the last bid message of any day was at 14:43, the last 「已提交」 at 14:52, and nothing bid-like
  was posted after 15:00.
- 调频 results vs bids: of the four day-ahead FM results to date only 12-11 has awards (hours 3 and 11, price 1.00),
  on the day the bid was 1元; the 2元 and 10.9元 days won nothing. This confirms the bid number is the FM offer price
  and nothing about the deadline.

## Goals

1. Read both Feishu groups (资产管理-储能场站日报群 and 滨州储能对接群) with one read-only fetcher.
2. Extract each trading day's effective bid from chat text: energy charge price, energy discharge price, declared
   efficiency, FM price, with the submission time and the messages that produced it.
3. Parse the four result file types into four new tables with the trading day resolved (rules below).
4. Backfill everything since 2026-12-04, then run at 11:00 and 16:00 with the 蒙西 collection.

## Non-goals

- Strategy → clearing → execution attribution for 滨州 (later project; needs an actual-dispatch source).
- Bids or results for other 山东 units, and the summary/zip chat exports.
- Any write to Feishu.

## Anti-goals

- The collector never types, sends, reacts or edits anything in Feishu. A run that cannot find a group fails loudly.
- A bid or result is never stored under a guessed trading day. Unresolvable days are skipped and logged.
- A message after the cutoff is never applied to that day's bid.

## Approaches

1. **Extend the existing Mac Playwright collector (chosen, as requested).** Reuses the Feishu session, the launchd
   11:00/16:00 job, the S3 + ECS writer path, and the station-report ingest as the model. Cost: depends on the
   Feishu web UI and on the Mac being awake.
2. **Add the Hermes bot to the group** (real-time messages and files through the im API). Sturdier, but needs a group
   admin to add it, the group is External (bots may be restricted there), and file download needs extra permissions.
   Not verified. Revisit after this ships.
3. **Hermes (AWS) scrapes Feishu directly:** it has no browser session; rejected.

## Design

**Fetcher (read-only).** `feishu_fetch` takes a list of groups (name → download folder). For each group it opens the
group from the Messenger recent list by clicking its name, then reads the chat and the Files tab. The current
fallback that presses ⌘K and types the group name into Feishu's search box is **removed**: a read-only collector
should have no code path that types into the page. If the group is not in the recent list the run raises, sends a
macOS notification and moves on to the other group. Owner action that makes this reliable: pin both groups in Feishu.
滨州 files land in `FEISHU_ROOT/binzhou/YYYY-MM/` (a separate folder, so the 蒙西 classifier never sees them; the
month is the posting month). The "already downloaded" set is namespaced per group (`<group>|<row key>`): the 蒙西
group's existing keys are left untouched, so nothing is migrated or re-downloaded.

**Chat reader.** Scroll the chat back to the last stored message id (or 2026-12-04 on first run) and collect, per
message wrapper: id, send time (id >> 32, Asia/Shanghai), sender, text, and, for file messages, filename and size. The
Mac keeps the full message log locally (JSON) and runs every parser itself; ECS only upserts, as for the station
reports. Each run ships the full set of messages for every trading day it touched, and the writer replaces that day's
row, so a re-run is idempotent. If the local log is lost, the next run re-scrolls to 2026-12-04 (new members can read
the whole history).

**Bid parser** (pure function, per trading day D+1 from messages sent on day D):
- sender must be in an allowlist (default = the senders seen posting bids through 2026-12-11: 高婷婷, 李菲; the
  submitter account only confirms). A first-time sender of a bid-looking message is flagged `unlisted` in the bid row
  and in the run log, and not applied until the list is changed (the day is then re-derived);
- `申报充电\s*(-?\d+(\.\d+)?)[，,]\s*放电\s*(\d+(\.\d+)?)` → energy charge / discharge price (¥/MWh);
- `储能转换(效率|率)\s*(\d+(\.\d+)?)\s*%` → efficiency (%);
- `明日申报调频` with `申报价格\s*(\d+(\.\d+)?)元` → FM price;
- 「已提交」 from the submitter account → `submitted_at`; 「无需修改/无需更改」 → no change;
- messages apply in time order and **merge field by field** (a message that only restates efficiency leaves the prices
  alone); only messages up to the cutoff count, later ones are stored flagged `late`. The cutoff is a setting,
  **provisionally 17:00 Beijing** (flagged `provisional` in the row): on every observed day it is equivalent to "the last
  bid message of the day wins". When the real cutoff is learned, change the setting and re-derive from the stored messages;
- `明日` = the Beijing calendar day after the message's send date, weekends included; a message sent 00:00–06:00 is
  applied the same way but flagged for review;
- a field the day's messages never mention is NULL (no carry-forward from earlier days); 「无需修改/无需更改」 only
  confirms the same day's earlier bid; a day with no bid message has no row. Reading silence (does an FM-only day keep
  the default energy bid?) is left to the attribution project, which has the raw messages;
- the allowlist matches the sender's display name (configurable list). A bid-looking message from anyone else is
  stored in `messages` flagged `unlisted` and not applied, so changing the list and re-running re-derives the day.
  The daily bid row is always recomputable from the stored messages.

**File time.** A file's `posted_at` is the send time of the chat message that carries it, not the Files-tab row (which
only shows "Yesterday" / "Dec 9" / "HH:MM"). The fetcher matches each downloaded Files-tab row to its chat message by
(filename including any "(N)" suffix, size, sender, calendar date) and records that message's time. A row with no
matching message is skipped and logged.

**Trading-day resolution for files.** DA result and FM day-ahead posted after 12:00 on D-1 → D; intraday plan and FM
intraday posted before 12:00 on D → D. Each is checked once at backfill against the 山东 day-ahead prices in the
database where available, and FM awards are checked against the bid price of that day; mismatches are logged.

**Tests.** Real group files are never committed (they are station data). Parsers are tested on synthetic workbooks
built in the real layouts, as for the station reports; the chat reader and bid parser are tested on message lists
built from the observed texts and times. The 12-04 → 12-12 recon downloads stay local, for smoke checks only.

**Tables** (new, DDL in `db/ddl/marketdata/`, created by the ECS writer with IF NOT EXISTS like the station-report
tables; keyed by `asset_code = 'binzhou'`, a standalone code (not in the 蒙西 `STATIONS` map; rm_assets book 16 has none):
- `bess_sd_da_clearing` (trading_day, slot 1–96, component total/发电/用电, mw, mwh, price, label, status, posted_at, source_file)
- `bess_sd_intraday_plan` (trading_day, slot_time, plan_mw, posted_at, source_file)
- `bess_sd_fm_clearing` (trading_day, stage day_ahead/intraday, hour 1–24, component, awarded, price, posted_at, source_file)
- `bess_sd_daily_bid` (trading_day, energy_charge_offer, energy_discharge_offer, efficiency_pct, fm_offer, submitted_at,
  cutoff_applied, cutoff_provisional, unlisted_sender, effective_message_ids JSONB, messages JSONB). The offers are stored
  exactly as written (¥/MWh for energy, ¥ for FM; the column names say "offer" because the bid semantics are not confirmed)

A re-post of the same file for the same day replaces the earlier rows (latest `posted_at` wins).

**Schedule and backfill.** Same launchd job as the 蒙西 collection, 11:00 and 16:00. A run that finds the group files
and messages already stored changes nothing. First run backfills from 2026-12-04. Evening files (DA and FM
day-ahead, ~20:00–22:00) are stored at the next day's 11:00 run; a 22:30 run can be added if same-evening results matter.

## Left to the builder

Row/DOM selectors for the chat, exact regexes beyond the observed patterns, DDL column types, and the local log format.

## Revision 2026-12-15 — brief, owner "continue", full chat read

Source: brief `work/01_trading/任务_trader_滨州每日申报采集_20261212.md` (asks 1–5 match this design) and a read-only read of all
128 group messages (12-03 → 12-12). The owner's "continue" approved this design. The DDL, the backfill and the update of the
launchd checkout still each need an explicit yes at that step.

- **Table names follow the brief:** `marketdata.shandong_storage_da_clear_96`, `shandong_storage_id_plan_96`,
  `shandong_storage_freq_clear_h`, `shandong_storage_bid_daily` (replacing `bess_sd_*`). Every row is keyed by `trading_day`
  (the day the bid or result applies to). `bid_daily` also carries `bid_date` (the posting day), because the brief's check
  examples are given by posting day.
- **Bid semantics, from the real messages:**
  - **Energy and 调频 are alternative modes for a day;** the last mode message before the cutoff wins. On 12-08 a 10:37 energy
    bid was replaced at 14:43 ("明天申报策略调整，明日申报调频"), and no DA energy result was posted for 12-09. Fields of the
    losing mode are NULL in the row and stay visible in `messages`.
  - **Efficiency** counts from any allowlisted message matching 转换(效)率 … N%, including "储能转换率先填93%" (12-09). It is
    independent of the mode. It is not carried forward from earlier days.
  - **Submission evidence:** `submitted_at` is the first message from the submitter account (用户174271) after the final bid
    message: 已提交 text, a post, or a screenshot. Example: the 12-09 14:36 correction to 2元 is followed by a submitter
    screenshot at 14:41, so the effective 12-10 调频 bid is 2元, not the 10.9元 the brief expects.
  - **Cutoff** stays a provisional 17:00 setting. Evidence gives a lower bound of 14:52: the 12-08 14:43 switch was effective
    and was submitted at 14:52.
- **Declared status:** `status_24h` comes from that day's 日前充放电填充模板 (allowlisted sender, before the cutoff). If there
  is none, it comes from the latest 滨州北海储能充放电状态缺省参数. `status_source` is 'template' or 'default'.
- **Chat reader:**
  - The chat opens at the first unread message, so the reader scrolls to the bottom first. `services/feishu_groups/scan.py`
    has the same blind spot (noted, not changed here).
  - A recall keeps the message id, which becomes a "… recalled a message." notice. A stored message is marked recalled
    only when its own id comes back as that notice; a missing message is never treated as recalled.
  - Each run re-reads 72 h of chat (and at least back to the last stored id), so edits and recalls in that window are seen.
- **Seen-key fix (both groups):**
  - The key is name|size|sender|post-date, with a count of downloads per key.
  - The old key embedded the Files-tab time label, which rolls over (11:00 → Yesterday → Dec 11), so each post was
    downloaded about 3 times (192 of 204 files had several keys; the 3 MB 武川 schedules were the worst).
  - The old `.seen.json` is left in place. The first run on the new key re-downloads the ≤45 listed rows once.
- **The brief's "3 h run" was the Mac asleep.** The 12-14 13:00 run lasted 13:00:08 → 13:08:57. The Mac went into clamshell
  sleep at 13:26 and the 16:00 run started at 16:14. No timing work is needed beyond the duplicates.
- **One browser session for both groups:** switching groups takes 5 s, against an 87 s page load.
- **Folders:** 滨州 files go to `~/Library/Application Support/bess-platform/shandong-binzhou/files/YYYY-MM/`, which is outside
  the 蒙西 drop, so the 蒙西 classifier never scans them. A write-only copy goes to `data/raw/nomination/山东滨州储能/飞书/`.
- **Schedule:** the job already runs 4×/day (11:00, 13:00, 16:00, 19:00), so the plist does not change.
