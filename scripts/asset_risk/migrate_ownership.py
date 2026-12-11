"""Add and seed marketdata.rm_assets.ownership / agency_fee_cny_yr (idempotent, one transaction).

ownership: 'owned' (自持, we carry the merchant risk) | 'agency' (售后代交易: fixed fee, result is the
station owner's). Owner-confirmed 2026-12-11; 查干哈达 (asset 4) is owned although the 0507 workbook says 售后.
Rolls back unless exactly 5 agency / 12 owned / 0 unclassified.

Usage: PGURL=postgresql://... python scripts/asset_risk/migrate_ownership.py [--dry-run]
Rollback: ALTER TABLE marketdata.rm_assets DROP COLUMN IF EXISTS ownership, DROP COLUMN IF EXISTS agency_fee_cny_yr;
"""
from __future__ import annotations

import argparse
import os
import sys

from sqlalchemy import create_engine, text

AGENCY_FEES = {2: 1_500_000, 8: 750_000, 6: 750_000, 7: 750_000, 10: 1_200_000}   # rm_assets.id -> CNY/yr
OWNED_IDS = (1, 3, 4, 9, 11, 13, 16, 17, 18, 19, 20, 21)

DDL = (
    "ALTER TABLE marketdata.rm_assets ADD COLUMN IF NOT EXISTS ownership text",
    "ALTER TABLE marketdata.rm_assets ADD COLUMN IF NOT EXISTS agency_fee_cny_yr numeric(14,2)",
    "ALTER TABLE marketdata.rm_assets DROP CONSTRAINT IF EXISTS rm_assets_ownership_check",
    "ALTER TABLE marketdata.rm_assets ADD CONSTRAINT rm_assets_ownership_check CHECK (ownership IN ('owned','agency'))",
)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="print the plan, no writes")
    args = ap.parse_args()
    if args.dry_run:
        for s in DDL:
            print("[dry-run]", s)
        print(f"[dry-run] agency {AGENCY_FEES}; owned {OWNED_IDS}")
        return 0
    pgurl = os.environ.get("PGURL")
    if not pgurl:
        print("PGURL not set", file=sys.stderr)
        return 2
    eng = create_engine(pgurl)
    with eng.begin() as c:
        for s in DDL:
            c.execute(text(s))
        n_ag = sum(c.execute(text("UPDATE marketdata.rm_assets SET ownership='agency', agency_fee_cny_yr=:f WHERE id=:i"),
                             {"f": f, "i": i}).rowcount for i, f in AGENCY_FEES.items())
        n_ow = c.execute(text("UPDATE marketdata.rm_assets SET ownership='owned', agency_fee_cny_yr=NULL WHERE id = ANY(:ids)"),
                         {"ids": list(OWNED_IDS)}).rowcount
        counts = dict(c.execute(text("SELECT coalesce(ownership,'NULL'), count(*) FROM marketdata.rm_assets GROUP BY 1")).fetchall())
        print("updated agency", n_ag, "owned", n_ow, "| table counts", counts)
        assert (n_ag, n_ow) == (5, 12) and counts == {"agency": 5, "owned": 12}, "unexpected counts — rolled back"
    with eng.connect() as c:
        for r in c.execute(text("SELECT id, name, ownership, agency_fee_cny_yr FROM marketdata.rm_assets ORDER BY ownership, id")):
            print(tuple(r))
        print("fee total", c.execute(text("SELECT sum(agency_fee_cny_yr) FROM marketdata.rm_assets")).scalar())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
