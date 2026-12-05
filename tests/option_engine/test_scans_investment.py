# tests/option_engine/test_scans_investment.py
from services.option_engine.scout import scans_investment as si

def _snap(intrinsic, extrinsic, policy, total, capture_adj, province="蒙西", asset="bess", dur=2.0):
    return dict(province=province, asset_type=asset, duration_h=dur, asof_date="2026-10-26",
                intrinsic_yuan_kw=intrinsic, extrinsic_yuan_kw=extrinsic, policy_net_yuan_kw=policy,
                total_yuan_kw=total, capture_adj_yuan_kw=capture_adj,
                extrinsic_p10=None, extrinsic_p90=None, policy_json={}, mc_params={})

def test_permit_hunt_fires_only_on_optionality_gap():
    rows = [
        _snap(120.0, 50.0, 30.0, 200.0, 160.0),          # static (120+30)*8.5595=1283.9 ≥ capex 1200 → NOT a permit candidate (static clears)
        _snap(100.0, 60.0, 20.0, 180.0, 150.0, province="山西"),  # static 120*8.5595=1027.1 < 1200; full 150*8.5595=1283.9 ≥ 1200×1.05=1260 → CANDIDATE
        _snap(80.0, 30.0, 20.0, 130.0, 100.0, province="江苏"),   # static 100*8.5595=855.95 < 1200 AND full 855.95 < 1260 → no
    ]
    out = si.compute_permit_hunt(rows)
    assert [c["province"] for c in out] == ["山西"]
    assert out[0]["evidence"]["irr_uplift"] is not None

def test_underperformance_thresholds():
    rows = [
        {"scope": "nodal_agent", "model": "nodal_agent_v1", "province": "零碳46", "mean_capture_rate": 0.42,
         "delta_vs_champion": -0.18, "status": "candidate", "window_end": "2026-10-20"},
        {"scope": "nodal_agent", "model": "nodal_agent_v1", "province": "融水", "mean_capture_rate": 0.61,
         "delta_vs_champion": -0.02, "status": "candidate", "window_end": "2026-10-20"},
        {"scope": "bess_capture", "model": "ols_rt_time_v1", "province": "江苏", "mean_capture_rate": 0.48,
         "delta_vs_champion": 0.0, "status": "champion", "window_end": "2026-10-20"},
    ]
    out = si.compute_underperformance(rows)
    keys = {(c["evidence"]["scope"], c["evidence"]["province_or_plant"]) for c in out}
    assert ("nodal_agent", "零碳46") in keys          # fleet plant −18pp below champion
    assert ("bess_capture", "江苏") in keys           # weak monetization environment < 0.55
    assert ("nodal_agent", "融水") not in keys


# ---------------------------------------------------------------------------
# Task 4: IRR rank on owner assumptions
# ---------------------------------------------------------------------------
from shared import investment_assumptions as ia


def _asm(defaults=None, overrides=None, source="vault"):
    return {"defaults": {**ia.DEFAULTS, **(defaults or {})}, "overrides": overrides or {},
            "note_asof": None, "source": source}


def _cell(prov, asset="bess", dur=2.0, total=150.0, cap=None, asof="2026-12-04"):
    return dict(province=prov, asset_type=asset, duration_h=dur, asof_date=asof,
                intrinsic_yuan_kw=1.0, extrinsic_yuan_kw=1.0, policy_net_yuan_kw=1.0,
                total_yuan_kw=total, capture_adj_yuan_kw=cap, mc_params={})


def test_cell_irr_applies_opex_and_overrides():
    row = _cell("山东", cap=160.0)
    base = si.cell_irr(row, _asm())
    ov = si.cell_irr(row, _asm(overrides={"山东": {"capex_yuan_kwh_bess": 500}}))
    opex = si.cell_irr(row, _asm(defaults={"opex_pct_of_capex": 2}))
    assert base is not None and ov > base and opex < base


def test_cell_irr_falls_back_to_total_and_wind_capex():
    # Task 2: renewables need a volume (hours band) and value from intrinsic +
    # extrinsic + policy_net (= total, value_stack identity).
    r = {**_cell("山西", asset="wind", dur=0.0, total=500.0, cap=None),
         "intrinsic_yuan_kw": 499.0, "extrinsic_yuan_kw": 0.0, "mc_mean_volume_mwh_per_kw": 2.5}
    assert si.cell_irr(r, _asm()) is not None
    assert si.cell_irr(r, _asm(defaults={"capex_yuan_kw_wind": 4000})) > si.cell_irr(r, _asm())


def test_irr_rank_orders_and_flags_dropped():
    a = _asm()
    latest = [_cell("甲", cap=200.0), _cell("乙", cap=150.0), _cell("丙", cap=100.0)]
    previous = [_cell("甲", cap=190.0, asof="2026-11-27"), _cell("乙", cap=195.0, asof="2026-11-27"),
                _cell("丙", cap=100.0, asof="2026-11-27")]
    out = si.compute_irr_rank(latest, previous, a)
    assert [r["province"] for r in out["ranked"]] == ["甲", "乙", "丙"]
    assert [r["rank"] for r in out["ranked"]] == [1, 2, 3]
    assert out["ranked"][1]["rank_prev"] == 1 and out["ranked"][1]["irr_change_pp"] < 0
    hurdle = 0.08
    irr = {r["province"]: r["irr"] for r in out["ranked"]}
    assert irr["甲"] > irr["乙"] > irr["丙"]
    for d in out["dropped"]:
        assert d["irr_prev"] >= hurdle > (d["irr"] or -1)
    assert all(c["scan_key"] == "irr_rank" and c["kind"] == "permit" for c in out["candidates"])


def test_irr_rank_dropped_cell():
    a = _asm()
    # find a value below / above hurdle for 2h bess at 600: threshold annual ~ 1200/8.5595
    latest = [_cell("甲", cap=130.0)]
    previous = [_cell("甲", cap=160.0, asof="2026-11-27")]
    out = si.compute_irr_rank(latest, previous, a)
    assert [d["province"] for d in out["dropped"]] == ["甲"]
    assert out["candidates"] == []


def test_irr_rank_advice_margin():
    a = _asm()
    out = si.compute_irr_rank([_cell("高", cap=260.0), _cell("边", cap=145.0)], [], a)
    adv = {c["province"]: c["evidence"] for c in out["candidates"]}
    assert adv["高"]["advice"] == "跟进" and adv["高"]["margin_pp"] >= 3
    assert "边" in adv and adv["边"]["advice"] == "观察" and adv["边"]["margin_pp"] < 3
    assert adv["高"]["value_basis"] == "capture_adj"
    assert out["ranked"][0]["irr_prev"] is None


def test_irr_rank_uses_defaults_when_no_setting():
    class Eng:
        def connect(self):
            raise RuntimeError("no db")
    a = ia.load_from_db(Eng())
    assert a["source"] == "default"
    out = si.compute_irr_rank([_cell("甲", cap=200.0)], [], a)
    assert out["candidates"][0]["evidence"]["assumption_source"] == "default"
    assert out["candidates"][0]["evidence"]["hurdle"] == 0.08


def test_value_basis_total_when_capture_missing():
    out = si.compute_irr_rank([_cell("甲", total=200.0, cap=None)], [], _asm())
    assert out["ranked"][0]["value_basis"] == "total"


def test_permit_hunt_kwargs_from_assumptions(monkeypatch):
    from services.option_engine.scout import scout
    a = _asm(defaults={"capex_yuan_kwh_bess": 550, "capex_yuan_kw_solar": 5000,
                       "hurdle_rate_pct": 9, "asset_life_years": 20})
    plan = dict((n, k) for n, _f, k in scout._scan_plan("investment", None, a))
    assert plan["permit_hunt"] == {"capex_yuan_kwh_bess": 550.0, "capex_yuan_kw_renewable": 5000.0,
                                   "hurdle": 0.09, "life_years": 20}
    assert "irr_rank" in plan
    monkeypatch.setattr(scout, "_load_assumptions", lambda eng: a)
    seen = {}

    def _plan(s, p, asm=None):
        seen["a"] = asm
        return []
    monkeypatch.setattr(scout, "_scan_plan", _plan)
    scout.run_sweep(object(), "investment")
    assert seen["a"] is a


def test_missing_cell_with_prev_above_hurdle_is_unknown_not_dropped():
    bad = _cell("甲", total=None, cap=None)
    out = si.compute_irr_rank([bad], [_cell("甲", cap=200.0, asof="2026-11-27")], _asm())
    assert [u["province"] for u in out["unknown"]] == ["甲"]
    assert out["dropped"] == [] and out["ranked"][0]["irr_status"] == "missing"


def test_no_payback_cell_is_dropped():
    out = si.compute_irr_rank([_cell("甲", cap=5.0)],
                              [_cell("甲", cap=200.0, asof="2026-11-27")], _asm())
    assert [d["province"] for d in out["dropped"]] == ["甲"]
    assert out["dropped"][0]["irr_status"] == "no_payback"
    # opex above the annual value also means no payback
    r = si.cell_irr_status(_cell("甲", cap=100.0), _asm(defaults={"opex_pct_of_capex": 20}))
    assert r == (None, "no_payback")


def test_above_cap_never_dropped():
    r = {**_cell("甲", asset="solar", dur=0.0, cap=1e6), "mc_mean_volume_mwh_per_kw": 1.5}
    assert si.cell_irr_status(r, _asm()) == (None, "above_cap")
    out = si.compute_irr_rank([r], [{**_cell("甲", asset="solar", dur=0.0, cap=900.0,
                                             asof="2026-11-27"), "mc_mean_volume_mwh_per_kw": 1.5}],
                              _asm())
    assert out["dropped"] == [] and out["unknown"] == []


def test_cell_absent_from_previous_has_no_change_and_not_dropped():
    out = si.compute_irr_rank([_cell("甲", cap=130.0)], [], _asm())
    r = out["ranked"][0]
    assert r["irr_prev"] is None and r["irr_change_pp"] is None and r["rank_prev"] is None
    assert out["dropped"] == []


def test_read_cells_two_asof_sql_is_per_cell(monkeypatch):
    calls = []

    class Res:
        def mappings(self):
            return self
        def fetchall(self):
            return []

    class Conn:
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False
        def execute(self, q, params=None):
            calls.append((str(q), params))
            return Res()

    class Eng:
        def connect(self):
            return Conn()
    monkeypatch.setattr(si, "read_latest_cells", lambda e: [])
    assert si.read_cells_two_asof(Eng(), min_gap_days=7) == ([], [])
    sql, params = calls[-1]
    assert "GROUP BY province, asset_type, duration_h" in sql
    assert "s.asof_date <= c.max_asof - CAST(:gap AS integer)" in sql
    assert params == {"gap": 7}


def test_irr_rank_rank_change_alone_does_not_need_draft(monkeypatch):
    """Final review I-3: rank / week-on-week fields live in evidence["context"],
    so a candidate whose only change is its rank carries (real needs_draft,
    stubbed prior)."""
    from services.option_engine.scout import store, thesis
    a = _asm()
    week1 = si.compute_irr_rank([_cell("甲", cap=200.0)], [], a)["candidates"][0]
    # Next week: same cell value, but a new cell outranks it and a prior exists.
    week2 = si.compute_irr_rank(
        [_cell("乙", cap=300.0), _cell("甲", cap=200.0)],
        [_cell("甲", cap=180.0, asof="2026-11-27")], a)["candidates"]
    cand = next(c for c in week2 if c["province"] == "甲")
    assert cand["evidence"]["context"]["rank"] == 2
    assert cand["evidence"]["context"]["rank_prev"] == 1
    assert cand["evidence"]["context"]["irr_change_pp"] is not None
    for k in ("rank", "rank_prev", "rank_change", "irr_prev", "irr_change_pp"):
        assert k not in cand["evidence"]
    prior = {"id": 7, "evidence_json": week1["evidence"]}
    monkeypatch.setattr(store, "recent_same_signature", lambda eng, sig: prior)
    draft, got = thesis.needs_draft(object(), cand)
    assert draft is False and got is prior


# ---------------------------------------------------------------------------
# Task 2 (renewable volume + revenue): 机制 / 中长期 mix, full-load-hours band
# ---------------------------------------------------------------------------

def _ren(prov="蒙西", asset="wind", intr=800.0, extr=-20.0, pol=-10.0, vol=2.5,
         asof="2026-12-04"):
    """Consistent renewable cell: total = intrinsic + extrinsic + policy_net
    (value_stack), capture_adj None (batch: renewables carry no capture)."""
    return dict(province=prov, asset_type=asset, duration_h=0.0, asof_date=asof,
                intrinsic_yuan_kw=intr, extrinsic_yuan_kw=extr, policy_net_yuan_kw=pol,
                total_yuan_kw=intr + extr + pol, capture_adj_yuan_kw=None,
                mc_mean_volume_mwh_per_kw=vol,
                mc_params={"cf_source": "installed_capacity"})


def _wind_mix(prov="蒙西", ms=60, mp=350, ls=20, lp=300):
    return {prov: {"mechanism_volume_share_pct_wind": ms, "mechanism_price_yuan_mwh_wind": mp,
                   "mlt_share_pct_wind": ls, "mlt_price_yuan_mwh_wind": lp}}


def test_all_spot_reproduces_todays_annual_value():
    from apps.deal_structurer.screen_tab import implied_irr
    r = _ren()  # 2500 h, shares 0
    capex = ia.DEFAULTS["capex_yuan_kw_wind"]
    assert si.cell_irr_status(r, _asm()) == (implied_irr(r["total_yuan_kw"], capex, 15), "ok")


def test_wind_irr_uses_mechanism_and_mlt_mix():
    from apps.deal_structurer.screen_tab import implied_irr
    r = _ren(intr=800.0, extr=-20.0, pol=-10.0, vol=2.5)    # 2500 h
    spot_capture = (800.0 - 20.0) / 2.5                       # 312 ¥/MWh
    expected = 2.5 * (0.6 * 350 + 0.2 * 300 + 0.2 * spot_capture) + (-10.0)
    a = _asm(overrides=_wind_mix())
    capex = ia.DEFAULTS["capex_yuan_kw_wind"]
    assert si.cell_irr_status(r, a) == (implied_irr(expected, capex, 15), "ok")
    out = si.compute_irr_rank([r], [], a)
    row = out["ranked"][0]
    assert row["full_load_hours"] == 2500
    mix = row["revenue_mix"]
    assert mix == {"mechanism_pct": 60, "mechanism_price": 350, "mlt_pct": 20, "mlt_price": 300,
                   "spot_pct": 20, "spot_capture_yuan_mwh": spot_capture}
    # opex still comes off after the mix
    opex = si.cell_irr_status(r, _asm(defaults={"opex_pct_of_capex": 1}, overrides=_wind_mix()))
    assert opex[0] == implied_irr(expected - 0.01 * capex, capex, 15)


def test_mix_evidence_on_candidates():
    r = _ren(intr=900.0, extr=0.0, pol=0.0, vol=2.5)
    out = si.compute_irr_rank([r], [], _asm(overrides=_wind_mix(ms=50, mp=400, ls=0, lp=0)))
    ev = out["candidates"][0]["evidence"]
    assert ev["full_load_hours"] == 2500 and ev["revenue_mix"]["mechanism_pct"] == 50
    assert ev["value_basis"] == "revenue_mix"


def test_solar_never_reads_wind_keys():
    r = _ren(asset="solar", vol=1.5)  # 1500 h
    a = _asm(overrides=_wind_mix(prov="蒙西"))
    assert si.cell_irr_status(r, a) == si.cell_irr_status(r, _asm())
    assert si.compute_irr_rank([r], [], a)["ranked"][0]["revenue_mix"]["mechanism_pct"] == 0


def test_hours_out_of_band_unverified_not_ranked():
    low = _ren(prov="冀北", vol=0.0005)            # 0.5 h: installed in the wrong unit
    high_solar = _ren(prov="青海", asset="solar", vol=3.0)    # 3000 h > 2200
    edge = _ren(prov="甘肃", vol=0.99)              # 990 h < 1000
    ok = _ren(prov="蒙西", vol=3.8)                 # 3800 h: inclusive upper edge
    assert si.cell_irr_status(low, _asm()) == (None, "hours_unverified")
    assert si.cell_irr_status(high_solar, _asm()) == (None, "hours_unverified")
    assert si.cell_irr_status(ok, _asm())[1] == "ok"
    assert si.cell_irr_status(_ren(asset="solar", vol=0.7), _asm())[1] != "hours_unverified"   # 700 h inclusive
    assert si.cell_irr_status(_ren(asset="solar", vol=0.69), _asm())[1] == "hours_unverified"  # 690 h
    prev = [_ren(prov="冀北", vol=2.5, asof="2026-11-27")]   # was ranked above hurdle last week
    out = si.compute_irr_rank([low, high_solar, edge, ok], prev, _asm())
    assert [r["province"] for r in out["ranked"]] == ["蒙西"]
    assert out["dropped"] == [] and out["unknown"] == []
    hu = {h["province"]: h for h in out["hours_unverified"]}
    assert set(hu) == {"冀北", "青海", "甘肃"}
    assert hu["冀北"] == {"province": "冀北", "asset_type": "wind", "full_load_hours": 0.5,
                          "band": [1000, 3800], "reason": "band"}
    assert hu["青海"]["band"] == [700, 2200]


def test_renewable_missing_volume_is_missing():
    r = _ren()
    r["mc_mean_volume_mwh_per_kw"] = None
    assert si.cell_irr_status(r, _asm()) == (None, "missing")


def test_bess_unaffected():
    a = _asm(overrides=_wind_mix(prov="山东"))
    row = _cell("山东", cap=160.0)
    assert si.cell_irr_status(row, a) == si.cell_irr_status(row, _asm())
    out = si.compute_irr_rank([row], [], a)
    assert "full_load_hours" not in out["ranked"][0] and "revenue_mix" not in out["ranked"][0]
    assert out["ranked"][0]["value_basis"] == "capture_adj"
    assert "full_load_hours" not in out["candidates"][0]["evidence"]
    assert out["hours_unverified"] == []


def test_previous_without_cf_source_is_method_changed():
    """Pre-calibration previous (no cf_source): no previous, not a mover/dropped/unknown."""
    prev = [{**_ren(prov="蒙西", vol=2.5, asof="2026-11-27"), "mc_params": {}},
            {**_ren(prov="青海", asset="solar", vol=1.5, asof="2026-11-27"), "mc_params": "{}"}]
    latest = [_ren(prov="蒙西", vol=2.5), _ren(prov="青海", asset="solar", vol=1.5)]
    out = si.compute_irr_rank(latest, prev, _asm())
    assert sorted((m["province"], m["asset_type"]) for m in out["method_changed"]) == sorted(
        [("蒙西", "wind"), ("青海", "solar")])
    for r in out["ranked"]:
        assert r["irr_prev"] is None and r["irr_change_pp"] is None and r["rank_prev"] is None
    assert out["dropped"] == [] and out["unknown"] == []


def test_previous_with_cf_source_is_compared():
    prev = [_ren(prov="蒙西", vol=2.5, asof="2026-11-27")]
    out = si.compute_irr_rank([_ren(prov="蒙西", vol=2.5)], prev, _asm())
    assert out["method_changed"] == []
    assert out["ranked"][0]["irr_prev"] is not None


def test_parametric_profile_is_unverified_even_inside_band():
    """Generic CF profile (no usable output/installed data) is an assumption: never ranked."""
    gen = _ren(prov="贵州", vol=3.067)                       # 3067 h, inside the wind band
    gen["mc_params"] = {"cf_source": "parametric"}
    assert si.cell_irr_status(gen, _asm()) == (None, "hours_unverified")
    out = si.compute_irr_rank([gen, _ren(prov="蒙西", vol=2.2)], [], _asm())
    assert [r["province"] for r in out["ranked"]] == ["蒙西"]
    assert out["hours_unverified"][0]["province"] == "贵州"
    assert out["hours_unverified"][0]["reason"] == "parametric"
