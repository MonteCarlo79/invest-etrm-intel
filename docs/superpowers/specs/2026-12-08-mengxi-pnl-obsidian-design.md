# 蒙西储能 daily P&L in Obsidian — short design

Date: 2026-12-08 · Status: approved by owner ("yes", 2026-12-08)

## Intent

Obsidian is now the owner's main window onto the platform. The web apps are on demand. The owner wants
to see 蒙西 storage trading results there: daily P&L, how it changes, and where value is lost along the
ladder from perfect foresight (PF) to the nomination to what cleared. Scope starts with 蒙西 storage. Other
asset-risk assets (monthly bills) come later.

## Goals / non-goals / anti-goals

- Goals: daily dashboard note plus a per-day history note for the 8 full-data stations (suyou, hangjinqi,
  siziwangqi, gushanliang, bameng, wulate, wuchuan, alashan), read from tables the trading book already fills.
- Non-goals: new P&L computation, wind, non-蒙西 assets, settlement-bill reconciliation, charts that need plugins.
- Anti-goals: presenting a stale day as "yesterday" (every note names its data date and flags staleness);
  numbers that differ from the Trader app (same tables, same columns).

## Approaches

1. **Hermes job writes plain markdown from the attribution tables (chosen).** This is the same pattern as the
   other vault notes, and it renders anywhere.
2. Dataview plugin over exported CSV: plugin-dependent, and it breaks when columns change.
3. Screenshots of the app charts: not searchable, and the app must be running.

## Design

- Sources:
  - `reports.bess_asset_daily_attribution`: rungs `pf_unrestricted_pnl`, `pf_grid_feasible_pnl`,
    `tt_forecast_optimal_pnl`, `tt_strategy_pnl`, `nominated_pnl`, `cleared_actual_pnl`, and losses
    `grid_restriction_loss`, `forecast_error_loss`, `strategy_error_loss`, `nomination_loss`,
    `execution_clearing_loss`. Values are ¥, including compensation.
  - Station names come from `marketdata.rm_assets.asset_code → name`.
- Data date: the latest `trade_date` with `cleared_actual_pnl` for at least one station. This is typically
  D-3, because nodal prices complete late.
- Notes (vault area `trading/蒙西储能`):
  - `看板.md` is rewritten daily. It shows the data date, then five sections:
    - ① 当日盈亏 (万元): cleared, vs previous day, vs 7-day mean, month-to-date, ¥/MW·day using the
      registry capacity.
    - ② 价值阶梯: the six rungs.
    - ③ 损失拆解: the five losses.
    - ④ 30日走势: per-station daily cleared values plus the fleet total.
    - ⑤ 异动: stations whose cleared value is more than ±30 % from their 7-day mean, naming the loss term
      with the largest change vs that mean.
  - `日报/YYYY-MM-DD.md`: sections ①–③ for that day, written once per data date.
- Missing values render as "—". A data date older than 3 days (vs Beijing today) gets a ⚠️ line.
- Schedule: Hermes cron 01:00 UTC (09:00 Beijing). The job never raises and logs failures.
- Station capacity (MW) for ¥/MW: suyou/hangjinqi/siziwangqi/wulate 100, gushanliang 500, bameng/wuchuan/alashan
  1000 (owner ratings 2026-11-23). This is a constant in the module.

## Left to the builder

The exact table formatting, and the rounding (万元 to 1 decimal place, % to the integer).
