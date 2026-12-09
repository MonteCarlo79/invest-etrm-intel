# 场站日报 ingest (电价日报 / 运营统计) — design

Date: 2026-12-09 · Status: approved by owner ("yes", 2026-12-09) · Pillar 3 (trading book data) and Hermes (Obsidian notes)

## Intent

The Feishu/WeCom group delivers a daily station report for each 蒙西 BESS station (电价日报 or 运营统计). Today these
files are only archived. Each one carries:

- the station meter's daily charge, discharge and own-use, which is the basis closest to settlement;
- a 96-point block of nominated MW, actual MW and the station node price;
- the station's self-reported 当日价差收益;
- a fault log.

Verified on 景怡查干哈达 2026-12-04: the file's actual curve × node price + 350 = 320.6 万, exactly our 实际执行.
The station's 当日价差收益 (344.7 万) is on the nomination basis.

## Goals

1. Parse every station daily report: the December Feishu files and the WeCom-cache history back to 2026-07, about
   800 files in all.
2. Store them in two tables:
   - `marketdata.bess_station_daily_report` (one row per station and day): `asset_code, report_date,
     charge_mwh, discharge_mwh, aux_mwh, conversion_pct, cycles_text, spread_revenue_yuan, faults JSONB,
     source_file, parsed_at`, PK `(asset_code, report_date)`.
   - `marketdata.bess_station_96` (96 rows per station and day): `asset_code, report_date, slot (1–96),
     nominated_mw, actual_mw, node_price`, PK `(asset_code, report_date, slot)`.
3. Obsidian 看板/日报 additions:
   - **估算（场站日报）**: when the attribution ladder lags, days newer than the attribution data date get a
     row computed as Σ actual × node_price × 0.25 + discharge (from the actual curve) × compensation rate. It is
     labelled as an estimate.
   - Columns 「站端计量放电」 (meter discharge, MWh) and 「场站自报收益」 (station-reported 万元) in ①.
   - A fault line per station and day when the fault list is non-empty.

## Non-goals

- The management-summary format (「内蒙储能项目报告」: 日均毛利, 运营价差) is skipped in v1. It is logged and
  counted.
- No Trader-app UI change.
- The trading book's actual curve (`bess_actual_96`) keeps its existing source.

## Anti-goals

- A file whose station or date can't be identified from its content is never ingested under a guessed station
  or day. It is skipped and logged.
- An estimate row is never shown as attribution data. It always carries the 估算 label.

## Approaches

1. **Label-driven parser inside the existing collector run (chosen).** It runs at 11:00 and 16:00, parses, ships
   JSON to S3, and an ECS writer upserts it. This is the same route as nominations and actuals.
2. A separate scheduled job: a second pipeline to keep alive for no gain.
3. Hermes reads the files from OneDrive: Hermes has no access to the WeCom cache history.

## Parsing rules

- **Station**: from the 「电站名称」 cell's value, matched by substring to the registry plant names:
  景蓝乌尔图→suyou, 悦杭独贵→hangjinqi, 景通四益堂→siziwangqi, 裕昭沙子坝→gushanliang,
  景怡查干哈达→bameng, 远景乌拉特→wulate, 旭纯哈乐→wuchuan, 景敖乌珠日→alashan. Every sheet of a workbook is
  parsed, because one 运营统计 workbook carries four stations.
- **Date**: from the 「日期」 cell. Accepted forms: 2026.12.04, 2026-12-04, 2026-12.04, or a date or datetime.
- **Energies**: labels 日充电量 / 日放电量 / 综合站用电 are in 万kWh; multiply by 10 to get MWh. The unit text may
  be 万kWh or 万kwh. 日充放电转换率 is a fraction or a %, stored as a %. 充/放电次数 is stored as text.
- **当日价差收益**: the number to the right of the label, in ¥.
- **96-point block**: rows whose first non-empty cell is a `datetime.time`, the first 96 of them. Header row = the
  row above the first time row. Columns are classified by header text:
  - 「申报」 or 「日前出清」 → nominated, summed across columns;
  - 「实际充放」 → actual, summed;
  - 「节点电价」 → price;
  - 「偏差」 → ignored.
  Unlabeled numeric columns before the price column are taken in template order: nominated, then actual.
  Slot = position (1–96). Slot 1 is the 00:00 row.
- **Faults**: rows after 「故障明细」 / 「故障名称」, ignoring "/" and empty rows, up to 20 strings.
- **Quality guard**: a sheet whose curve block does not have exactly 96 time rows still writes its daily row, but
  no 96-point rows. This is logged.

## Storage and schedule

- DDL in `db/ddl/marketdata/bess_station_report.sql`. The owner approved it as part of the design. The ECS writer
  runs `CREATE TABLE IF NOT EXISTS` (the same pattern as `bess_actual_96`).
- A re-parse upserts, so the latest file version wins. Repeated downloads named "name(2).xlsx" collapse to the
  same key.
- History backfill: one local run over the WeCom cache and Feishu folders, shipped through the same writer.

## Left to the builder

The exact label regexes, the fault-text cleanup, and the logging format.
