# Renewable volume calibration + 中长期/机制 revenue structure — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Wind/solar values in the option engine and the weekly brief use realistic generation (capacity factor = output ÷ installed capacity) and a revenue mix of 机制电量 / 中长期 / spot set per province in `投资假设.md`; implausible volumes are held back, not ranked.

**Architecture:** `readers.read_cf_profile` divides each hour's provincial output by that month's installed capacity (`marketdata.province_installed_monthly`) instead of the global peak, and the snapshot records full-load hours. `scans_investment.cell_irr_status` re-prices wind/solar annual value with the owner's mechanism and MLT shares/prices. Cells whose full-load hours fall outside a plausible band get status `hours_unverified` and appear in the brief as "发电小时数待校准".

**Tech Stack:** Python 3.11, pandas, SQLAlchemy, pytest (synthetic frames, SQL stubs, no DB).

**Spec:** owner-approved design in conversation 2026-12-05 ("yes to 1-3"): (1) CF ÷ installed capacity + full-load hours shown and plausibility-flagged; (2) keys `mlt_share_pct`, `mlt_price_yuan_mwh`, `mechanism_volume_share_pct`, `mechanism_price_yuan_mwh` (per asset type), defaults 0 = all spot; no province numbers from model memory; (3) brief holds back / labels unverified wind/solar rows; BESS unaffected. Parent spec: `docs/superpowers/specs/2026-12-04-weekly-market-opportunity-brief-design.md`.

## Global Constraints

- New assumption keys (in `shared/investment_assumptions.DEFAULTS`, all default `0`): `mlt_share_pct_wind`, `mlt_price_yuan_mwh_wind`, `mechanism_volume_share_pct_wind`, `mechanism_price_yuan_mwh_wind`, and the same four with `_solar`. Validation: shares in [0, 100] and `mlt_share + mechanism_share ≤ 100` per asset (else both fall back to 0 for that asset/province with a note); prices ≥ 0. A share > 0 with price 0 is invalid → that pair falls back to 0.
- Revenue mix per MWh for wind/solar: `mech_share × mech_price + mlt_share × mlt_price + (1 − mech_share − mlt_share) × spot_capture`, where `spot_capture` (¥/MWh) = the cell's merchant spot value ÷ its volume. Policy-lever items (sysopfee etc.) stay as computed in the snapshot. Annual value for the IRR = adjusted merchant value + `policy_net_yuan_kw` (− opex as today).
- Province names: `province_installed_monthly` uses Excel names; map 冀南→河北南网 (and 冀北电网→冀北) with the existing single mapping (`scout/scans_trading.map_province` / extend it or a readers-local alias dict — one mapping only).
- Full-load hours = annual generation MWh ÷ MW (= `mc_mean_volume_mwh_per_kw × 1000`). Plausible bands (module constants recorded in evidence): wind 1,000–3,800 h, solar 700–2,200 h. Outside → status `hours_unverified`.
- CF sanity per province: if the month's installed capacity is missing, ≤ 0, or makes any month-hour mean CF > 1.0, that province has no usable profile → `read_cf_profile` returns `None` (batch falls back to its parametric profile and notes it; the hours band then decides).
- No number from model knowledge: all prices/shares default 0; values come only from the owner's note.
- Tests: `~/.venvs/bess-platform/bin/python -m pytest -q tests/option_engine tests/deal_structurer libs/option_value/tests tests/shared tests/hermes/test_weekly_brief_delivery.py --deselect tests/option_engine/test_batch.py::test_run_one_skips_missing_calendar_months`.
- Commit with explicit paths, message ends `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A province with installed capacity in the wrong unit (冀北 366,070 MW) → CF far too low → hours < band → `hours_unverified`, not a low-IRR ranking (Task 1/2 tests).
2. Installed data missing for a month inside the window (广东/浙江/福建 none at all) → None profile → parametric fallback flagged (Task 1).
3. Owner sets `mechanism_volume_share_pct_wind: 60` but leaves the price blank → pair ignored, noted, not a zero-price 60 % (Task 2).
4. Solar and wind keys never cross (a wind cell never reads `_solar` keys) (Task 2).

---

### Task 1: Capacity factor from installed capacity; full-load hours in the snapshot

**Files:** Modify `services/option_engine/readers.py` (`read_cf_profile`, new `read_installed_capacity`), `services/option_engine/batch.py` (record `full_load_hours` and the CF source in `mc_params`). Test: `tests/option_engine/test_readers.py`, `tests/option_engine/test_batch.py`.

**Interfaces:** `read_installed_capacity(eng, province: str, kind: str) -> pd.Series` (index month-start Timestamp, MW; province alias-mapped; empty Series when none). `read_cf_profile(eng, province, kind)` keeps its signature and `(12, 24)` contract; CF per hour = output MW ÷ installed MW of that calendar month (forward-fill the latest installed value up to 3 months for months without a row; older gaps → excluded hours), then month-hour means; returns None per the Global Constraints sanity rule or the existing < 6 months rule. `mc_params` gains `"full_load_hours": float` and `"cf_source": "installed_capacity" | "parametric"`.

- [ ] Tests: `test_cf_divides_by_installed_capacity` (output 300 MW of 1,000 MW installed → CF 0.3 regardless of peak); `test_cf_uses_monthly_installed_with_ffill`; `test_cf_none_when_installed_missing`; `test_cf_none_when_cf_exceeds_one` (unit error); `test_installed_alias_mapping` (冀南 rows serve 河北南网); `test_batch_records_full_load_hours_and_source`.
- [ ] RED → implement → GREEN; full command green.
- [ ] Commit `Option engine: capacity factor from installed capacity, full-load hours in snapshot`.

### Task 2: Revenue mix in IRR, hours plausibility, brief labelling

**Files:** Modify `shared/investment_assumptions.py` (8 keys + validation), `services/option_engine/scout/scans_investment.py` (`cell_irr_status`, `compute_irr_rank`), `services/hermes/weekly_brief.py` (investment section + note). Test: `tests/shared/test_investment_assumptions.py`, `tests/option_engine/test_scans_investment.py`, `tests/hermes/test_weekly_brief_delivery.py`.

**Interfaces:** `cell_irr_status(row, assumptions)` for wind/solar: hours = `mc_mean_volume_mwh_per_kw × 1000` (from the row; missing → status `missing`); outside band → `(None, "hours_unverified")`; else annual value per the Global Constraints revenue mix (spot capture from the merchant value: use `capture_adj_yuan_kw` if present else `intrinsic_yuan_kw + extrinsic_yuan_kw`, then add `policy_net_yuan_kw`; document the choice) → IRR as today. Ranked entries and evidence carry `full_load_hours`, `revenue_mix` (`{"mechanism_pct", "mechanism_price", "mlt_pct", "mlt_price", "spot_pct", "spot_capture_yuan_mwh"}`). `compute_irr_rank` result gains `"hours_unverified": [...]` (not ranked, not dropped). Runner content: `investment.hours_unverified` (list the cells; Task 5 runner just passes it through — modify `services/option_engine/run_weekly_brief.py` minimally). Hermes card: investment lines for wind/solar show `<h> h`; a `发电小时数待校准：<省 类型 h>…` line when the list is non-empty; the note lists them with hours.

- [ ] Tests: `test_new_keys_default_zero_and_validate` (share > 100, sum > 100, share without price → fallback 0 with note); `test_wind_irr_uses_mechanism_and_mlt_mix` (60 % at 350 + 20 % at 300 + 20 % spot vs all-spot → expected annual value); `test_solar_never_reads_wind_keys`; `test_hours_out_of_band_unverified_not_ranked`; `test_bess_unaffected`; Hermes `test_card_shows_hours_and_unverified_line`.
- [ ] RED → implement → GREEN; full command green.
- [ ] Commit `Wind/solar IRR on owner revenue mix; out-of-band generation held back in the brief`.

### Task 3 (controller): pre-filled per-province note, deploy, re-run

- [ ] Rewrite `knowledge/investment/投资假设.md` (vault): national defaults incl. the 8 new keys at 0, then a `### <省>` block per spot province with every key as a blank-value line (`- 山东.capex_yuan_kwh_bess: `), which the parser ignores until filled. Keep the owner's existing values if any were set.
- [ ] Deal-structurer + Hermes delta images; owner yes; manual snapshot + brief run; check full-load hours per province.
