# Business data sources (local replica)

These are the read-only sources for business analysis (Codex), with their known pitfalls.
- Claude Code keeps this list current: a change to one of these objects updates this file in the same commit.
- If you need a number that isn't covered here, ask for a view in a `任务_` brief.

**Connection and freshness:**
- **Connection:** `postgresql://postgres@localhost:5433/marketdata`. This is the nightly replica; RDS is the production source of truth.
- **Snapshot time:** `bash scripts/replica.sh status` prints it. Quote it with every number. Anything created after the snapshot is missing until the next sync; for example, books 31/32 were created on 2026-12-14.
- **Partial tables:** six large tables keep only a recent window in the replica (`services/local_replica/dump.py::BIG`).

| Object | Holds | Pitfalls |
|---|---|---|
| `marketdata.retail_monthly_pnl_v` | Retail P&L by province × month (load books) | Profit = printed 售电公司收益, before the channel fee. 浙江 bills are wholesale only: revenue and profit are NULL. Province is parsed from the book name (`景融售电-<省>`), so book 32 (阳信汇宏, agency) will show a blank province once its bills load. |
| `marketdata.rm_books`, `rm_assets` | Books; asset attributes, `ownership` (owned/agency), `agency_fee_cny_yr` | Load books have no asset row. Agency fees are not in settlement items. |
| `marketdata.rm_settlements`, `rm_settlement_items` | Monthly settlement per book, bill line items | Charge lines are stored with the opposite sign of the printed bill. For agency books, the totals are the station owner's money, not ours. |
| `marketdata.rm_positions`, `rm_customer_contracts` | Market Maker positions; retail contracts | Asset-book physical rows come from the manual Market Maker refresh; check `max(uploaded_at)`. Load-book contract positions are computed in memory and never stored. |
| `marketdata.wind_daily_clearing`, `wind_trades`, `wind_settlement_monthly` | 零碳46 (book 6) daily clearing, trades, monthly settlement replication | Asset key `新_悦盛昌渠#1期`. Monthly settlement rows exist only where a bill exists. `wind_trades_session` (raw 省内 sessions) is not in the replica yet; never sum it with `wind_trades`. |
| `marketdata.spot_prices_hourly` | Provincial DA/RT hourly prices | Known gaps (2026-12-04): 山东 DA 2026-01..04 and 08, 福建 after 09-15, 浙江 Sep–Nov. Cross-check odd months against `public.spot_daily`. |
| `marketdata.spot_fundamentals_hourly` | Load, renewables, bidding space | `datetime` holds the CST clock labelled UTC: read it `AT TIME ZONE 'UTC'`. Never use `AT TIME ZONE '+08:00'`, which Postgres treats as UTC−8. |
| `marketdata.md_id_cleared_energy` | 蒙西 cleared energy per plant, 15-min | `cleared_energy_mwh` stores interval-average MW: energy = value × 0.25 h. |
| `marketdata.md_mengxi_nodal_price_96_filled` | 蒙西 nodal prices, 96 slots | Gap-filled since the 2026-10 exchange feed outage; filled slots are not observed prices (rule in `db/views/md_mengxi_nodal_price_96_filled.sql`). |
| `marketdata.bess_capture_daily` | BESS theoretical and realized revenue by province and model | Filter by `model` (default `ols_fundamentals_v1`); `ols_da_time_v1` is invalid for RT. Capture rate = Σrealized / Σtheoretical, never the mean of daily ratios. |
| `public.province_sysopfee_monthly` | 系统运行费 by province and month | Stored in 元/kWh: convert before mixing with ¥/MWh. |
| `marketdata.data_ops_log` | Ingestion run log | Use it to date data freshness per province. |
| `marketdata.shandong_storage_da_clear_96`, `shandong_storage_id_plan_96`, `shandong_storage_freq_clear_h`, `shandong_storage_bid_daily` | 山东 滨州 BESS (`asset_code` `binzhou`, book 16), from 滨州储能对接群: DA clearing 96 × net/发电/用电 (出力 MW, 电量 MWh, 电价), intraday plan from 08:00, 调频 DA/ID hourly award and price (`market` da/id), daily bid (energy charge/discharge price or 调频 price, efficiency %, declared 24 h status) | Rows are keyed by `trading_day`, the day the result or bid applies to; DA and 调频-DA results posted after 12:00 belong to the next day, and `bid_date` is the posting day. Energy and 调频 are alternative bid modes: the other mode's fields are NULL. The 17:00 bid cutoff is provisional (`cutoff_provisional`). No actual dispatch or metering here. History starts 2026-12-04 (first bid row = trading day 12-06). Days bid only by screenshot + 已申报 (from 12-14) have no prices. Fresh only as of Codex's last 滨州 capture (Codex captures, Claude Code loads with `services/shandong_storage/payload.py --ship`); the tables appear with the first load (none yet on 2026-12-15). |
| `marketdata.thermal_bid_daily`, `thermal_clear_96` | 魏桥 代理 thermal units (book 31; `plant_code` `weiqiao`, units `#4`/`#5`/`#6`): daily bid curves (10 segments, highest version per run day) OCR'd from screenshots; DA clearing 96 per unit from the exchange file | Bids are OCR-derived: only segments two reads agreed on load. A curve is up to 10 points (出力 MW, 微增电量价格 ¥/MWh), first = 最小技术出力, last = 额定; between adjacent points the price is linear (山东电力市场规则 8.3.4–8.3.5), with nothing below the first or above the last point. Use `services.thermal_agency.curve.bid_price_at`; start-up costs (热/温/冷态) are separate. Days that failed checks are missing, never zero. 电量 is net (≈ 0.941 × 出力 × 0.25). Fresh only as of Codex's last 魏桥 capture (loaded by the capture-upload `weiqiao` feed). |
