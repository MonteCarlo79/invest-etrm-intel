"""GB system price reads go through SYSTEM_PRICE_SRC (Elexon SSP first, Modo fills gaps) — 2026-12-14.

The Modo live feed alone (intl_market.gb_system_price) had missing periods and stale live values:
2026-12-03 SP34 read £1,650 there vs £289 settled in gb_elexon_sp, and the weekly design review
took it as a real extreme.
"""
import pathlib

import pytest

from services.gb_knowledge.elexon_ops import SYSTEM_PRICE_SRC

ROOT = pathlib.Path(__file__).resolve().parents[2]
CONSUMERS = ["apps/gb-market/pricing_batch.py", "services/gb_knowledge/headless_agent.py"]


def test_source_prefers_elexon_and_keeps_modo_as_fallback():
    s = SYSTEM_PRICE_SRC
    assert s.startswith("(") and s.endswith(")")                     # usable as `FROM {SRC} sp`
    assert "COALESCE(e.system_sell_price, m.system_price) AS system_price" in s
    assert "FULL OUTER JOIN intl_market.gb_system_price" in s          # Modo-only periods survive
    for col in (" AS date", " AS settlement_period", " AS system_price"):
        assert col in s                                                # same column names as the old table


@pytest.mark.parametrize("rel", CONSUMERS)
def test_consumers_do_not_read_modo_table_directly(rel):
    src = (ROOT / rel).read_text(encoding="utf-8")
    assert "FROM intl_market.gb_system_price" not in src
    assert "{SYSTEM_PRICE_SRC} sp" in src
