"""Add/refresh the per-province daily price table in existing spot-market daily notes.

    python scripts/enrich_daily_notes.py --pg postgresql://postgres@localhost:5433/marketdata \
        --dir ~/Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/knowledge/spot_market/01_daily_reports

Read-only on the DB. Rewrites only the block between <!-- prices:start/end --> (idempotent).
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from services.knowledge_pool.markdown_notes import (  # noqa: E402
    fetch_daily_prices, insert_price_section, render_price_section,
)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg", default=os.environ.get("PGURL", ""))
    ap.add_argument("--dir", required=True)
    args = ap.parse_args()
    import psycopg2
    notes = sorted(p for p in Path(os.path.expanduser(args.dir)).glob("*.md")
                   if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.md", p.name))
    changed = with_prices = 0
    with psycopg2.connect(args.pg) as c, c.cursor() as cur:
        for p in notes:
            rows = fetch_daily_prices(cur, p.stem)
            with_prices += any(r[1] is not None for r in rows)
            old = p.read_text(encoding="utf-8")
            new = insert_price_section(old, render_price_section(rows))
            if new != old:
                p.write_text(new, encoding="utf-8")
                changed += 1
    print(f"{len(notes)} notes, {with_prices} with platform prices, {changed} rewritten")


if __name__ == "__main__":
    main()
