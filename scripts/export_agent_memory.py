"""Export dashboard agents' DB memories to reviewed vault notes knowledge/agents/<agent>.md.

    python scripts/export_agent_memory.py --pg postgresql://postgres@localhost:5433/marketdata \
        --out knowledge/agents

Read-only on the DB. Overwrites the notes, so run it only after committing any owner edits — or
merge by hand. See shared/agent_notes.py for how the agents read the notes.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.agent_notes import render_note  # noqa: E402

AGENTS = {  # note name -> (agent_memory.app, title)
    "strategist": ("spot_market", "Strategist（策略分析师）"),
    "quant": ("bess_map", "Quant（量化分析师）"),
    "trader": ("mengxi_trader", "Trader（蒙西交易员）"),
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg", default=os.environ.get("PGURL", ""))
    ap.add_argument("--out", default="knowledge/agents")
    args = ap.parse_args()
    import psycopg2
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(args.pg) as c, c.cursor() as cur:
        for name, (app, title) in AGENTS.items():
            cur.execute("SELECT id, category, subject, content FROM marketdata.agent_memory "
                        "WHERE active AND app = %s ORDER BY category, id", (app,))
            rows = cur.fetchall()
            (out / f"{name}.md").write_text(render_note(name, title, rows, date.today().isoformat()),
                                            encoding="utf-8")
            print(f"{name}: {len(rows)} memories -> {out / (name + '.md')}")


if __name__ == "__main__":
    main()
