# services/mengxi_nodal/mnp96_fill.py
"""v6 materializer for marketdata.md_mengxi_nodal_price_96_filled.

v6 (2026-11-29): frame fix. Every version up to v5 treated the exchange
table's `datetime` as UTC and rendered it to CST, so the whole table sat
8 h AHEAD of the true slot (a lag-correlation probe against the exchange's
own cleared price, md_id_cleared_energy, put the filled series at -31 slots
in every month Feb-Nov 2026). The v5 docstring premise ("the exchange table
is UTC-day-aligned") was wrong: md_rt_nodal_price data_date D holds
datetime D 00:00 .. D 23:45 as naive CST wall clock, in the same stamp
convention as md_id_cleared_energy.

Output frame (unchanged contract, now actually true): metric_time is the
naive CST START of the 15-min slot; time_order_96 = 1 + slot index within
the CST day, derived from metric_time. Book frame: an exchange row stamped
T is the slot starting T + 15 min, so

    exchange  metric_time = datetime + 15 min           (data_date D-1, D)
    fengxing  metric_time = CST wall of metric_time + 15 min
              (Fengxing stores true instants in the same stamp convention;
              probe lag matched md_rt Jun-Nov 2026)

Per CST day D: exchange rows whose metric_time falls in D always win;
Fengxing tops up the (node, metric_time) slots the exchange did not deliver
for D. Each day is DELETE + rebuilt, so re-runs are idempotent.

Usage: python services/mengxi_nodal/mnp96_fill.py [START END]
       (YYYY-MM-DD; default: the last 7 days ending yesterday)

Deployed copy: EventBridge rule bess-platform-mnp96-fill-daily (23:40 UTC)
embeds THIS FILE gzip+base64 in its container override. After editing,
re-encode and put-targets — this file is the record, AWS the copy.
"""
import os
import sys
import time
from datetime import date, timedelta

from sqlalchemy import create_engine, text

LOOKBACK_DAYS = int(os.environ.get("MNP96_LOOKBACK_DAYS", "7"))

_SLOT = ("(EXTRACT(hour FROM {t})::int * 4 "
         "+ EXTRACT(minute FROM {t})::int / 15 + 1)::smallint")

FILL_SQL = f"""
INSERT INTO marketdata.md_mengxi_nodal_price_96_filled
    (node_name, metric_time, time_order_96, avg_node_price)
SELECT node_name, mt, {_SLOT.format(t="mt")}, price FROM (
    SELECT node_name,
           datetime + INTERVAL '15 minutes' AS mt,
           node_price::numeric(12,4) AS price
    FROM marketdata.md_rt_nodal_price
    WHERE data_date BETWEEN :dminus AND :d
) x
WHERE mt >= CAST(:d AS timestamp) AND mt < CAST(:d AS timestamp) + INTERVAL '1 day'
UNION ALL
SELECT f.node_name, f.mt, {_SLOT.format(t="f.mt")}, f.price FROM (
    SELECT node_name,
           (metric_time AT TIME ZONE 'Asia/Shanghai') + INTERVAL '15 minutes' AS mt,
           avg_node_price::numeric(12,4) AS price
    FROM marketdata.md_shanxi_nodal_price_96
    WHERE market_name = '蒙西'
      AND metric_time >= (CAST(:d AS timestamp) - INTERVAL '1 hour') AT TIME ZONE 'Asia/Shanghai'
      AND metric_time < (CAST(:d AS timestamp) + INTERVAL '1 day') AT TIME ZONE 'Asia/Shanghai'
) f
WHERE f.mt >= CAST(:d AS timestamp) AND f.mt < CAST(:d AS timestamp) + INTERVAL '1 day'
  -- exchange wins: point lookup on ix_rtnp_date_node_dt. (A CTE anti-join
  -- was mis-estimated at ~1.5k rows vs ~149k and ran as a nested loop for
  -- 20+ min/day.) The exchange row for slot mt is stamped mt - 15 min.
  AND NOT EXISTS (
      SELECT 1 FROM marketdata.md_rt_nodal_price r
      WHERE r.data_date BETWEEN :dminus AND :d
        AND r.node_name = f.node_name
        AND r.datetime = f.mt - INTERVAL '15 minutes')
ON CONFLICT (node_name, metric_time) DO NOTHING
"""

DDL = """
CREATE TABLE IF NOT EXISTS marketdata.md_mengxi_nodal_price_96_filled (
    node_name      TEXT      NOT NULL,
    metric_time    TIMESTAMP NOT NULL,
    time_order_96  SMALLINT  NOT NULL,
    avg_node_price NUMERIC(12,4),
    inserted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (node_name, metric_time)
);
CREATE INDEX IF NOT EXISTS ix_mnp96f_time
    ON marketdata.md_mengxi_nodal_price_96_filled (metric_time);
"""

COUNT_SQL = ("SELECT COUNT(*) FROM marketdata.md_mengxi_nodal_price_96_filled "
             "WHERE metric_time >= CAST(:d AS timestamp) "
             "AND metric_time < CAST(:d AS timestamp) + INTERVAL '1 day'")


def main() -> int:
    if len(sys.argv) == 3:
        start = date.fromisoformat(sys.argv[1])
        end = date.fromisoformat(sys.argv[2])
    else:
        # Rolling window (2026-11-16): exchange rows land ~1 day late and Fengxing ~2 days,
        # so a yesterday-only run filled 0 rows or a partial day and never revisited it.
        # Each day is DELETE+rebuilt, so re-filling the window is idempotent.
        end = date.today() - timedelta(days=1)
        start = end - timedelta(days=LOOKBACK_DAYS - 1)

    e = create_engine(os.environ["PGURL"])
    with e.begin() as conn:
        for stmt in DDL.split(";"):
            if stmt.strip():
                conn.execute(text(stmt))

    day = start
    while day <= end:
        t0 = time.time()
        params = {"d": day, "dminus": day - timedelta(days=1)}
        with e.begin() as conn:
            conn.execute(text(
                "DELETE FROM marketdata.md_mengxi_nodal_price_96_filled "
                "WHERE metric_time >= CAST(:d AS timestamp) "
                "AND metric_time < CAST(:d AS timestamp) + INTERVAL '1 day'"),
                {"d": day})
            res = conn.execute(text(FILL_SQL), params)
            n = conn.execute(text(COUNT_SQL), {"d": day}).scalar()
        print(f"{day}: +{res.rowcount} rows (day total {n}) in {round(time.time() - t0, 1)}s", flush=True)
        day += timedelta(days=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
