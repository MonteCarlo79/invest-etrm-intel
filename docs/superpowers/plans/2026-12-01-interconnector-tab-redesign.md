# Interconnector Tab Redesign Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rebuild the 跨区通道 tab around four per-province questions (where power comes from/goes, what sources, what price + spread forecast, remaining capacity), with a national matrix on top and all data entry in a separate sub-tab.

**Architecture:** New pure modules under `services/interconnector/` (monthly trade series, province prices, forecast, headroom, grid snapshot, chart options), each unit-tested without a DB; thin cached loaders; `apps/spot-market/interconnector_tab.py` rewritten into two sub-tabs that call them. Old section code moves into expanders unchanged.

**Tech Stack:** Python 3.13, pandas, Streamlit, `streamlit_echarts` (Sankey, heatmap, bars), plotly (price chart), SQLAlchemy/psycopg2, pytest. Reuses `libs/curves/curve.py` (`reference_curve`, `CURVE_COLUMNS`).

**Spec:** `docs/superpowers/specs/2026-11-30-interconnector-tab-redesign-design.md`

## Global Constraints

- All prices in the tab are **元/MWh**. `public.spot_daily.rt_avg` and `marketdata.rm_forward_curves.price_cny_kwh` are **元/kWh → × 1000**. Trade prices (`land_price`, `send_price`, `channel_fee`) are already 元/MWh.
- Missing data is labelled, never interpolated: `无预测` (no province price), `无基差` (no corridor overlap), `样本不足` (too few points for a band), `无数据`.
- `锡盟` is priced at `蒙西` (owner). No other anchor remaps; an anchor with no price → `无数据`.
- Receiving/sending history = monthly **RT** average. Source per province: `spot_daily` by default; LingFeng `spot_prices_hourly.rt_price` only when it has more qualifying months for that province. A month qualifies with ≥ 10 reported days (spot_daily) / ≥ 240 hours (hourly).
- Forecast assembly uses `libs.curves.curve.reference_curve` priority (manual > traded > spot_seasonal); manual = 景融 MtM `spot_base`; the Market Maker's stored `product='reference'` curve and its refresh are not touched.
- Grid snapshot is third-party, labelled with source URL and per-type vintage; plant points and SVG coordinates are not ingested; it never overwrites `staging.interconnector_channels`.
- No new scans of `spot_prices_hourly` per rerun: every loader is `st.cache_data(ttl=3600)`.
- Nothing the current tab shows is removed — every existing table/editor lands in an expander or the 数据与假设 sub-tab.
- Run tests with `~/.venvs/bess-platform/bin/python -m pytest tests/interconnector -q` from `~/bess-platform-local`; commit with explicit paths (`git commit -- <paths>`; never stage `infra/terraform/terraform.tfvars`).

## Review Focus

1. A province with no price anywhere (`西藏` sender) → corridor shows `无预测`, spread `无数据`, no exception — test in Task 3.
2. `spot_daily` duplicate rows for the same (date, province) and 元/kWh units → one value per day, × 1000 — test in Task 2.
3. A trade with `month_end` NULL or `month_end < month_start` → counted in `month_start` only — test in Task 1.
4. A channel with `gw` 0/None or no delivered months → headroom row with `None` utilisation, no ZeroDivisionError — test in Task 4.
5. Empty `staging.interconnector_trades` (fresh DB) → matrix/cockpit builders return empty structures and the tab shows an info message — tests in Tasks 1 and 6.

---

### Task 1: Monthly trade series (spread multi-month trades)

**Files:**
- Create: `services/interconnector/monthly.py`
- Test: `tests/interconnector/test_monthly.py`

**Interfaces:**
- Consumes: trade dicts as returned by `_trades()` in the tab (`send_anchor, recv_province, send_raw, channel_1..3, month_start, month_end, vol_post_mwh, send_price, land_price, channel_fee`).
- Produces:
  - `spread_months(trade: dict) -> list[tuple[date, float]]` — `(month, share)`, shares sum to 1.
  - `corridor_monthly(trades: list[dict]) -> pd.DataFrame` columns `send, recv, month, vol_gwh, land, sendp, fee` (VWAPs over priced volume; NaN when none).
  - `channel_monthly(trades: list[dict]) -> pd.DataFrame` columns `channel, month, vol_gwh` (a trade counts in full on each of channel_1/2/3).
  - `matrix_cells(trades: list[dict]) -> list[dict]` keys `send, recv, vol_gwh, land, sendp, fee, send_raws, channels` (YTD totals per pair; `channels` = sorted distinct channel_1/2/3 names).

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
from services.interconnector.monthly import spread_months, corridor_monthly, channel_monthly, matrix_cells

T = dict(send_anchor="甘肃", recv_province="上海", send_raw="甘肃风光", channel_1="祁韶", channel_2="宜华",
         channel_3=None, month_start=date(2026, 1, 1), month_end=date(2026, 3, 31),
         vol_post_mwh=3000.0, send_price=250.0, land_price=380.0, channel_fee=60.0)

def test_spread_months_even_split():
    assert spread_months(T) == [(date(2026, 1, 1), 1/3), (date(2026, 2, 1), 1/3), (date(2026, 3, 1), 1/3)]

def test_spread_months_null_or_inverted_end_is_single_month():
    assert spread_months(dict(T, month_end=None)) == [(date(2026, 1, 1), 1.0)]
    assert spread_months(dict(T, month_end=date(2025, 12, 31))) == [(date(2026, 1, 1), 1.0)]

def test_corridor_monthly_splits_volume_and_keeps_prices():
    df = corridor_monthly([T])
    assert len(df) == 3 and abs(df.vol_gwh.sum() - 3.0) < 1e-9
    assert (df.land == 380.0).all() and (df.fee == 60.0).all()

def test_channel_monthly_counts_full_volume_on_each_channel():
    df = channel_monthly([T])
    assert set(df.channel) == {"祁韶", "宜华"}
    assert abs(df[df.channel == "宜华"].vol_gwh.sum() - 3.0) < 1e-9

def test_empty_trades():
    assert corridor_monthly([]).empty and channel_monthly([]).empty and matrix_cells([]) == []
```

- [ ] **Step 2: Run to verify failure**
Run: `~/.venvs/bess-platform/bin/python -m pytest tests/interconnector/test_monthly.py -q` — Expected: ImportError.

- [ ] **Step 3: Implement the four functions in `services/interconnector/monthly.py`**
NaN-safe like `data.aggregate_flows` (`pd.notna` guards); VWAP weights are the month's split volume.

- [ ] **Step 4: Run to verify pass** — same command, Expected: 5 passed.

- [ ] **Step 5: Commit**
`git add tests/interconnector/test_monthly.py services/interconnector/monthly.py && git commit -m "Interconnector: monthly corridor/channel series with multi-month spread" -- tests/interconnector/test_monthly.py services/interconnector/monthly.py`

### Task 2: Province monthly prices (history, MtM, contract)

**Files:**
- Create: `services/interconnector/prices.py`
- Test: `tests/interconnector/test_prices.py`

**Interfaces:**
- Produces:
  - `PRICE_ZONE: dict[str, str] = {"锡盟": "蒙西"}`; `price_zone(anchor: str) -> str`.
  - `monthly_rt_from_daily(rows: list[dict]) -> pd.DataFrame` — input `{report_date, province_cn, rt_avg}`; output `province, month, price, n_days` (元/MWh; duplicates averaged per day; months with `n_days < 10` dropped).
  - `monthly_rt_from_hourly(df: pd.DataFrame) -> pd.DataFrame` — input `province, datetime, rt_price` (元/MWh); output same columns with `n_days` = hours/24; months with < 240 hours dropped.
  - `choose_history(daily: pd.DataFrame, hourly: pd.DataFrame) -> pd.DataFrame` — per province keep the source with more months; adds column `source` ∈ {`spot_daily`, `lingfeng`}.
  - `mtm_monthly(rows: list[dict]) -> pd.DataFrame` — input `rm_forward_curves` rows `{province, product, curve_date, delivery_date, price_cny_kwh}` for products `spot_base/spot_m10/spot_p10`; output `province, month, base, low, high, curve_date` (元/MWh, monthly mean, latest `curve_date` per province).
  - `contract_monthly(df: pd.DataFrame) -> pd.DataFrame` — from `exchange_monthly_metrics` (`province, report_month, contract_avg_price_yuan_mwh`) → `province, month, contract`.
  - Loaders (thin, DB): `load_spot_daily(engine) -> list[dict]`, `load_hourly_rt_monthly(engine) -> pd.DataFrame` (one `GROUP BY province, month` query returning `province, month, price, n_hours`), `load_mtm(engine) -> list[dict]`, `load_contract(engine) -> pd.DataFrame`.

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
import pandas as pd
from services.interconnector.prices import price_zone, monthly_rt_from_daily, choose_history, mtm_monthly

def _days(prov, n, p, dup=False):
    rows = [dict(report_date=date(2026, 5, d), province_cn=prov, rt_avg=p) for d in range(1, n + 1)]
    return rows + ([dict(report_date=date(2026, 5, 1), province_cn=prov, rt_avg=p + 0.1)] if dup else [])

def test_xilin_gol_priced_as_mengxi():
    assert price_zone("锡盟") == "蒙西" and price_zone("甘肃") == "甘肃"

def test_daily_units_dedupe_and_min_days():
    df = monthly_rt_from_daily(_days("上海", 12, 0.40, dup=True) + _days("浙江", 9, 0.30))
    sh = df[df.province == "上海"].iloc[0]
    assert sh.n_days == 12
    assert abs(sh.price - (0.45 + 0.40 * 11) / 12 * 1000) < 1e-6   # day 1 = mean(0.40, 0.50)
    assert "浙江" not in set(df.province)                          # 9 days < 10

def test_choose_history_prefers_more_months():
    daily = pd.DataFrame(dict(province=["浙江"] * 20, month=pd.date_range("2025-01-01", periods=20, freq="MS").date, price=300.0, n_days=25))
    hourly = pd.DataFrame(dict(province=["浙江"] * 6, month=pd.date_range("2026-05-01", periods=6, freq="MS").date, price=310.0, n_days=30))
    out = choose_history(daily, hourly)
    assert set(out.source) == {"spot_daily"} and len(out) == 20

def test_mtm_monthly_kwh_to_mwh_and_band():
    rows = [dict(province="上海", product=p, curve_date=date(2026, 4, 19), delivery_date=date(2026, 12, d), price_cny_kwh=v)
            for p, v in (("spot_base", 0.40), ("spot_m10", 0.36), ("spot_p10", 0.44)) for d in (1, 2)]
    r = mtm_monthly(rows).iloc[0]
    assert (r.base, r.low, r.high) == (400.0, 360.0, 440.0) and r.curve_date == date(2026, 4, 19)
```

- [ ] **Step 2: Run to verify failure** — `-m pytest tests/interconnector/test_prices.py -q`, Expected: ImportError.
- [ ] **Step 3: Implement `services/interconnector/prices.py`** per the Interfaces block (loaders use `pd.read_sql` with `text()`; `load_hourly_rt_monthly` filters `rt_price IS NOT NULL` and groups in SQL).
- [ ] **Step 4: Run to verify pass** — Expected: 4 passed.
- [ ] **Step 5: Commit** — `git commit -m "Interconnector: province monthly RT history, 景融 MtM and contract prices" -- services/interconnector/prices.py tests/interconnector/test_prices.py` (after `git add` of both).

### Task 3: Forecast — seasonal, curve assembly, horizons, basis, spread, bands

**Files:**
- Create: `services/interconnector/forecast.py`
- Test: `tests/interconnector/test_forecast.py`

**Interfaces:**
- Consumes: Task 2 frames (`history`: `province, month, price`; `mtm`: `province, month, base, low, high, curve_date`); Task 1 `corridor_monthly`; `libs.curves.curve.reference_curve`, `CURVE_COLUMNS`.
- Produces:
  - `seasonal(history: pd.DataFrame, province: str, months: list[date], lookback_years: int = 2) -> pd.DataFrame` — `CURVE_COLUMNS` rows, `tou_block="base"`, `source="spot_seasonal"`, price = mean of the same calendar month in the `lookback_years` years strictly before each target year.
  - `province_curve(history, mtm, province, months) -> pd.DataFrame` — `reference_curve(manual_rows, seasonal_rows)` where manual rows come from `mtm.base` (`source="manual"`).
  - `residuals(history, province) -> list[float]` — actual − seasonal expectation for every historical month that has one.
  - `horizons(as_of: date) -> dict[str, list[date]]` — keys `next_month` (month after `as_of`'s month), `boy` (`as_of` month … December), `next_year` (12 months of `as_of.year + 1`).
  - `horizon_value(curve: pd.DataFrame, months: list[date]) -> float | None` — equal-weighted mean of available months; None if none.
  - `band(p50: float | None, devs: list[float], min_n: int = 6) -> dict` — `{"p10","p50","p90","n","label"}`; `label="样本不足"` and p10/p90 None when `len(devs) < min_n`; `label="无预测"` when p50 is None.
  - `corridor_basis(corr: pd.DataFrame, recv_history: pd.DataFrame) -> dict` — `{"basis": float | None, "devs": list[float], "n": int}` over overlap months (landed − receiving RT).
  - `corridor_outlook(send, recv, as_of, history, mtm, corr) -> dict` — per horizon key: `{"recv": band, "send": band, "landed": band, "spread": band, "fee": float | None}`; spread = recv − send − fee with devs = paired `recv_resid − send_resid` by month; landed devs = all `r + b` for recv residuals r and basis devs b; sending/receiving provinces resolved through `prices.price_zone`.

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
import pandas as pd
from services.interconnector import forecast as fc

def _hist(prov, start, n, base, bump=0.0):
    m = pd.date_range(start, periods=n, freq="MS")
    return pd.DataFrame(dict(province=prov, month=m.date, price=[base + bump * (i % 12) for i in range(n)]))

H = pd.concat([_hist("上海", "2024-01-01", 35, 400.0, 5.0), _hist("甘肃", "2024-01-01", 35, 200.0, 2.0)])
EMPTY_MTM = pd.DataFrame(columns=["province", "month", "base", "low", "high", "curve_date"])

def test_seasonal_same_month_prior_two_years():
    r = fc.seasonal(H, "上海", [date(2027, 3, 1)])
    assert r.price_cny_mwh.iloc[0] == 410.0 and r.source.iloc[0] == "spot_seasonal"

def test_manual_mtm_beats_seasonal():
    mtm = pd.DataFrame(dict(province=["上海"], month=[date(2026, 12, 1)], base=[450.0], low=[405.0], high=[495.0], curve_date=[date(2026, 4, 19)]))
    c = fc.province_curve(H, mtm, "上海", [date(2026, 12, 1)])
    assert c.price_cny_mwh.iloc[0] == 450.0 and c.source.iloc[0] == "manual"

def test_horizons_on_dec_first():
    h = fc.horizons(date(2026, 12, 1))
    assert h["next_month"] == [date(2027, 1, 1)] and h["boy"] == [date(2026, 12, 1)] and len(h["next_year"]) == 12

def test_band_labels():
    assert fc.band(None, [1.0] * 10)["label"] == "无预测"
    b = fc.band(300.0, [1.0, -1.0])
    assert b["label"] == "样本不足" and b["p10"] is None and b["p50"] == 300.0

def test_unpriced_sender_gives_no_spread():
    corr = pd.DataFrame(columns=["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"])
    out = fc.corridor_outlook("西藏", "上海", date(2026, 12, 1), H, EMPTY_MTM, corr)
    assert out["next_month"]["send"]["label"] == "无预测"
    assert out["next_month"]["spread"]["p50"] is None and out["next_month"]["landed"]["label"] == "无基差"

def test_xilin_gol_uses_mengxi_history():
    h2 = pd.concat([H, _hist("蒙西", "2024-01-01", 35, 250.0)])
    out = fc.corridor_outlook("锡盟", "上海", date(2026, 12, 1), h2, EMPTY_MTM, pd.DataFrame(columns=["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"]))
    assert out["next_month"]["send"]["p50"] == 250.0
```

- [ ] **Step 2: Run to verify failure** — `-m pytest tests/interconnector/test_forecast.py -q`, Expected: ImportError.
- [ ] **Step 3: Implement `services/interconnector/forecast.py`** per Interfaces. Quantiles via `numpy.quantile(devs, [0.1, 0.9])` added to p50. A `landed` band without basis gets `label="无基差"` and p50 = receiving p50.
- [ ] **Step 4: Run to verify pass** — Expected: 6 passed.
- [ ] **Step 5: Commit** — `git commit -m "Interconnector: province curve, horizons, corridor basis/spread with empirical bands" -- services/interconnector/forecast.py tests/interconnector/test_forecast.py` (after `git add`).

### Task 4: Forward channel headroom

**Files:**
- Create: `services/interconnector/headroom.py`
- Test: `tests/interconnector/test_headroom.py`

**Interfaces:**
- Consumes: channel dicts (`name, gw`); Task 1 `channel_monthly`; derate dict `{channel_name: hours}` built by the tab's existing maintenance logic.
- Produces: `forward_headroom(channels: list[dict], chan_monthly: pd.DataFrame, derate_hours: dict[str, float], as_of: date) -> list[dict]` — keys `name, gw, delivered_gwh, contracted_fwd_gwh, best_util, capability_fwd_gwh, derate_gwh, remaining_gwh`. Delivered = months < `as_of` month; forward = `as_of` month … December; `best_util` = max over delivered months of `vol_gwh ÷ (gw × hours_in_month)`; `capability_fwd_gwh = gw × forward hours × best_util`; `remaining = max(0, capability − contracted_fwd − derate)`; `gw` 0/None or no delivered months → `best_util=None`, `remaining_gwh=None`.

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
import pandas as pd
from services.interconnector.headroom import forward_headroom

CM = pd.DataFrame(dict(channel=["祁韶"] * 3, month=[date(2026, 10, 1), date(2026, 11, 1), date(2026, 12, 1)], vol_gwh=[2000.0, 2976.0, 500.0]))

def test_forward_headroom():
    r = forward_headroom([dict(name="祁韶", gw=8.0)], CM, {"祁韶": 24.0}, date(2026, 12, 1))[0]
    assert abs(r["best_util"] - 2976.0 / (8.0 * 720)) < 1e-9          # Nov: 30 days
    assert abs(r["capability_fwd_gwh"] - 8.0 * 744 * r["best_util"]) < 1e-6
    assert r["delivered_gwh"] == 4976.0 and r["contracted_fwd_gwh"] == 500.0
    assert abs(r["remaining_gwh"] - (r["capability_fwd_gwh"] - 500.0 - 8.0 * 24)) < 1e-6

def test_zero_capacity_channel_does_not_divide_by_zero():
    r = forward_headroom([dict(name="X", gw=0.0)], CM.assign(channel="X"), {}, date(2026, 12, 1))[0]
    assert r["best_util"] is None and r["remaining_gwh"] is None
```

- [ ] **Step 2: Run to verify failure** — Expected: ImportError.
- [ ] **Step 3: Implement `forward_headroom`** in `services/interconnector/headroom.py`.
- [ ] **Step 4: Run to verify pass** — Expected: 2 passed.
- [ ] **Step 5: Commit** — `git commit -m "Interconnector: forward channel headroom from best historical utilisation" -- services/interconnector/headroom.py tests/interconnector/test_headroom.py` (after `git add`).

### Task 5: Grid snapshot reference data

**Files:**
- Create: `services/interconnector/grid_snapshot.py`
- Test: `tests/interconnector/test_grid_snapshot.py` (fixture: `tests/interconnector/fixtures/grid_snapshot_small.json` — a 3-project, 2-province excerpt in the real JSON shape)

**Interfaces:**
- Produces:
  - `SOURCE_URL = "https://china-grid-capacity-map.app.workbuddy.host/"`
  - `parse_snapshot(doc: dict) -> tuple[list[dict], list[dict]]` — projects (`name, alias, category, voltage, capacity_mw, length_km, start_prov, start_station, end_prov, end_station, status`; `capacity_mw` None when 0/blank) and province capacity rows (`province, gen_type, capacity_mw, project_count`). Reads `province_summaries[*].grid_types[*].top_projects` deduped by name, and `province_summaries[*].types`.
  - `vintage(doc: dict) -> dict[str, str]` — gen type → `YYYY-MM` parsed from `source_stamp` (e.g. `{"风电": "2026-02", "光伏": "2026-02", "燃煤": "2026-07", "水电": "2026-07", "燃气": "2026-09", "核电": "2026-09"}`).
  - `ensure_tables(conn) -> None` — `staging.grid_projects`, `staging.grid_province_capacity` (each with `source TEXT, snapshot_label TEXT, loaded_at TIMESTAMPTZ DEFAULT NOW()`; capacity table also `vintage TEXT`).
  - `replace_snapshot(conn, projects, capacity, vintages, label: str) -> tuple[int, int]` — full replace for that label.
  - `registry_crosscheck(projects: list[dict], channels: list[dict]) -> list[dict]` — rows `{project, issue}` with issue ∈ {`not in registry`, `capacity differs (snapshot X MW vs registry Y GW)`}; match on alias contained in channel name/formal or station names; read-only.

- [ ] **Step 1: Create the fixture** by copying 3 projects (one UHV DC with capacity, one UHV AC with capacity 0, one ±500 kV DC) and 2 province summaries from `data/nodal/网架图/中国网架装机离线页面_可分享/grid_data.json`, keeping their exact keys, plus the top-level `source_stamp`.
- [ ] **Step 2: Write the failing tests**

```python
import json
from pathlib import Path
from services.interconnector.grid_snapshot import parse_snapshot, vintage, registry_crosscheck

DOC = json.loads((Path(__file__).parent / "fixtures" / "grid_snapshot_small.json").read_text())

def test_parse_projects_and_capacity():
    projects, cap = parse_snapshot(DOC)
    assert len(projects) == 3 and len({p["name"] for p in projects}) == 3
    assert any(p["category"] == "特高压交流" and p["capacity_mw"] is None for p in projects)
    assert {r["gen_type"] for r in cap} >= {"燃煤", "风电", "光伏"}

def test_vintage_per_type():
    v = vintage(DOC)
    assert v["风电"] == "2026-02" and v["燃煤"] == "2026-07" and v["核电"] == "2026-09"

def test_crosscheck_flags_unregistered():
    projects, _ = parse_snapshot(DOC)
    assert all(r["issue"] == "not in registry" for r in registry_crosscheck(projects, []))
```

- [ ] **Step 3: Run to verify failure** — Expected: ImportError.
- [ ] **Step 4: Implement `services/interconnector/grid_snapshot.py`.**
- [ ] **Step 5: Run to verify pass** — Expected: 3 passed.
- [ ] **Step 6: Commit** — `git commit -m "Interconnector: grid/capacity snapshot reference tables + registry cross-check" -- services/interconnector/grid_snapshot.py tests/interconnector/test_grid_snapshot.py tests/interconnector/fixtures/grid_snapshot_small.json` (after `git add`).

### Task 6: Chart option builders

**Files:**
- Create: `services/interconnector/views.py`
- Test: `tests/interconnector/test_views.py`

**Interfaces:**
- Consumes: Task 1 `matrix_cells`; Task 3 `corridor_outlook` output; Task 4 rows; channel dicts; province capacity rows.
- Produces (all return plain dicts / plotly figures, no Streamlit calls):
  - `matrix_options(cells: list[dict], connected: set[tuple[str, str]], mode: str) -> dict` — ECharts heatmap; `mode` ∈ {`volume`, `landed`, `spread`}; rows = senders, columns = receivers; connected-but-untraded pairs rendered grey (`value` null + `itemStyle.color="#d1d5db"`); `cells=[]` and `connected=set()` → options with empty `series[0].data`.
  - `sankey_options(cells: list[dict], province: str, direction: str, top_n: int = 8) -> dict` — `direction="send"`: nodes `send_raw` → province → channels → receivers; `"recv"` mirrored; links beyond `top_n` grouped into `其他`; link value = traded GWh.
  - `headroom_options(rows: list[dict]) -> dict` — horizontal stacked bars delivered / remaining / derate, label `best_util` as %, rows with `remaining_gwh None` shown with label `无历史`.
  - `price_figure(history: dict[str, pd.DataFrame], outlook: dict, as_of: date) -> plotly.graph_objects.Figure` — solid history lines (`receiving`, `sending`, `landed`, plus dotted `contract` reference lines for both provinces when present), dashed P50 + shaded P10–P90 per horizon, vertical line at `as_of`; 景融 MtM drawn as its own line named `景融MtM (<curve_date>)`.
  - `capacity_mix_options(cap_rows: list[dict], vintages: dict, province: str) -> dict` — bar of capacity by type, title says `装机结构 (非交易电量结构)`; for `蒙西/蒙东/锡盟` reads `内蒙古` and titles it `内蒙古全区装机 (未分区)`.

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
from services.interconnector.views import matrix_options, sankey_options, capacity_mix_options

CELLS = [dict(send="甘肃", recv="上海", vol_gwh=120.0, land=390.0, sendp=260.0, fee=60.0, send_raws=["甘肃风光"])]

def test_matrix_grey_for_connected_untraded():
    o = matrix_options(CELLS, {("甘肃", "上海"), ("宁夏", "上海")}, "volume")
    greys = [d for d in o["series"][0]["data"] if isinstance(d, dict) and d.get("itemStyle", {}).get("color") == "#d1d5db"]
    assert len(greys) == 1

def test_matrix_empty():
    assert matrix_options([], set(), "spread")["series"][0]["data"] == []

def test_sankey_send_direction_nodes():
    names = {n["name"] for n in sankey_options(CELLS, "甘肃", "send")["series"][0]["data"]}
    assert {"甘肃风光", "甘肃", "上海"} <= names

def test_inner_mongolia_capacity_mix_label():
    o = capacity_mix_options([dict(province="内蒙古", gen_type="风电", capacity_mw=1.0)], {"风电": "2026-02"}, "锡盟")
    assert "内蒙古全区装机 (未分区)" in o["title"]["text"]
```

- [ ] **Step 2: Run to verify failure** — Expected: ImportError.
- [ ] **Step 3: Implement `services/interconnector/views.py`.** Sankey takes channels from each cell's `channels` list (Task 1); a pair with several channels splits its volume evenly across them.
- [ ] **Step 4: Run to verify pass** — Expected: 4 passed.
- [ ] **Step 5: Commit** — `git commit -m "Interconnector: matrix, Sankey, headroom, price and capacity-mix chart builders" -- services/interconnector/views.py tests/interconnector/test_views.py` (after `git add`).

### Task 7: Rewrite the tab into 总览 + 数据与假设

**Files:**
- Modify: `apps/spot-market/interconnector_tab.py` (whole `render`; existing section bodies move into functions, logic unchanged)
- Test: `apps/spot-market/tests/test_interconnector_tab_smoke.py`

**Interfaces:**
- Consumes: Tasks 1–6.
- Produces: `render(conn)` with `st.tabs(["总览", "数据与假设"])`.
  - 总览: national matrix (mode radio 成交量/落地价/价差; clicking a cell sets `st.session_state["ic_prov"]` and direction) → province selector + 送出/受入 radio → KPI strip (`st.metric` ×4: 成交量 YTD, VWAP, 剩余能力 BoY, 下月价差 P50 with P10–P90 as delta text) → two columns: Sankey + capacity mix (+ 2025 green share of traded volume from `data.green_premium(snapshot)` when the pair has 市场化绿电 rows) + a caption listing physically connected but untraded partners (registry + grid snapshot) | price chart → headroom bars + the existing topology map filtered to the province → expanders, in this order, each calling the moved old code: 通道明细, 交易浏览器, 年度裕度(旧), 基准 2025/2026, 检修窗口, 省间现货日报 (A5), MLT 结构/YoY/绿电溢价 (A4), 新能源中长期义务 (A2, read-only table), 价差回测 (S4), 下月电量堆栈 (S5).
  - 数据与假设: the three uploads + reseed (moved `_upload_section`), 政府间协议 editor (moved), MLT % and 机制占比 as ONE `st.data_editor` (columns 省份, MLT%, 机制占比%) saved via existing `set_pct_override` / `set_mech_share`, grid snapshot loader (button reads the JSON from `data/nodal/网架图/中国网架装机离线页面_可分享/grid_data.json` or an uploaded file → `grid_snapshot.replace_snapshot`) with its tables, vintages, source URL and the registry cross-check.
  - New cached loaders in the tab: `_price_history(_conn)`, `_mtm(_conn)`, `_contract(_conn)`, `_grid_capacity(_conn)` — all `st.cache_data(ttl=3600)` and cleared by `_clear_ic_caches()`.

- [ ] **Step 1: Write the smoke test** using `streamlit.testing.v1.AppTest.from_function`: the app function imports `interconnector_tab` and calls `render(object())`; before running, monkeypatch `pandas.read_sql` to return an empty `DataFrame`, and `services.interconnector.ingest.ensure_tables / upsert_channels / seed_agreements_if_empty / seed_mech_share_if_empty / get_agreements / get_maintenance / get_pct_overrides / get_mech_shares` to no-ops returning empty values:

```python
def test_tab_renders_on_empty_db(monkeypatch):
    at = AppTest.from_function(_app).run(timeout=60)
    assert not at.exception
    assert [t.label for t in at.tabs] == ["总览", "数据与假设"]
    assert any("尚未导入" in i.value for i in at.info)
```

- [ ] **Step 2: Run to verify failure** — `-m pytest apps/spot-market/tests/test_interconnector_tab_smoke.py -q`, Expected: FAIL (no tabs).
- [ ] **Step 3: Rewrite `render`** as above; keep every existing widget `key` for moved sections so session state survives.
- [ ] **Step 4: Run the smoke test and the whole interconnector suite** — `-m pytest apps/spot-market/tests/test_interconnector_tab_smoke.py tests/interconnector -q`, Expected: all pass.
- [ ] **Step 5: Local run against the replica** — `scripts/local_apps.sh up spot-market`, open the 跨区通道 tab: matrix shows 4 receiving columns with grey connected pairs; selecting 甘肃 (送出) shows Sankey, capacity mix with vintage, price chart with three horizons, headroom bars; selecting 上海 (受入) shows a forecast (not `无预测`); 数据与假设 loads the grid snapshot (72 projects, 34 provinces). Screenshot each and report anything empty.
- [ ] **Step 6: Commit** — `git commit -m "Interconnector tab: province cockpit + national matrix; data and assumptions sub-tab" -- apps/spot-market/interconnector_tab.py apps/spot-market/tests/test_interconnector_tab_smoke.py` (after `git add`).

### Task 8: Docs and handoff (no deploy)

**Files:**
- Modify: `MEMORY.md` (session summary only at session end), `knowledge/interconnectors/` README if present — otherwise skip.

- [ ] **Step 1:** Update the project memory note `project_interconnector_tab.md` with the new structure, data sources and units.
- [ ] **Step 2:** Prepare the deploy checklist (`/deploy` skill) for `bess-spot-markets` — image build/deploy waits for the owner's explicit "yes" (CLAUDE.md).
