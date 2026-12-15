"""滨州 capture loader (2026-12-15): a capture folder (downloaded files + chat store) → rows for
the four marketdata tables, plus the self-contained ECS writer that loads them. Owner 2026-12-15:
Codex captures the 滨州储能对接群 group; Claude Code loads the capture into RDS.

Capture folder contract (formats as written by branch feat/binzhou-capture's fetcher and chat reader):
    manifest.jsonl  one line per downloaded file: {name, size, sender, row_date, seq, downloaded_at, path}
                    (path relative to the folder; seq = the n-th download of that name/size/sender/day)
    files/…         the downloaded workbooks
    chat.json       {message_id: {id, time (ISO +08:00), sender, kind, text, file_name, file_size, recalled}}

Every downloaded file is matched to the chat message that posted it (name, size, sender,
post date; the n-th same-key download takes the n-th message), which gives its posted_at and
hence its trading day (results.trading_day). Unmatched or recalled posts are never stored
under a guessed day. When a result is re-posted for the same trading day, the latest post
replaces the earlier rows. Bid rows come from bids.derive over the chat and the declared
status files.

    python -m services.shandong_storage.payload --root DIR [--since YYYY-MM-DD] [--ship]
Without --ship it only prints the bid rows and per-table counts. With --ship the writer replaces,
per table, every row from the window start on: the earliest trading day in the capture unless
--since is given, so a capture of recent days never clears older ones.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import tempfile
from datetime import date, datetime
from pathlib import Path

from services.shandong_storage import bids as bid_rules
from services.shandong_storage import results

logger = logging.getLogger(__name__)

TABLES = {"da": "shandong_storage_da_clear_96", "id_plan": "shandong_storage_id_plan_96",
          "fm": "shandong_storage_freq_clear_h", "bids": "shandong_storage_bid_daily"}
COLUMNS = {
    "da": ["asset_code", "trading_day", "component", "slot", "time_label", "mw", "mwh", "price", "label",
           "on_off", "source_file", "posted_at"],
    "id_plan": ["asset_code", "trading_day", "minute_of_day", "time_label", "plan_mw", "source_file", "posted_at"],
    "fm": ["asset_code", "trading_day", "market", "component", "hour", "won", "price", "source_file", "posted_at"],
    "bids": ["asset_code", "trading_day", "bid_date", "mode", "charge", "discharge", "efficiency", "freq_bid",
             "freq_price", "status_24h", "status_source", "submitted_at", "cutoff", "cutoff_provisional",
             "unlisted_sender", "effective_message_ids", "messages", "raw_text"],
}
_CASTS = {"trading_day": "DATE", "bid_date": "DATE", "posted_at": "TIMESTAMPTZ", "submitted_at": "TIMESTAMPTZ",
          "status_24h": "JSONB", "effective_message_ids": "JSONB", "messages": "JSONB"}
_JSON = ("status_24h", "effective_message_ids", "messages")

DDL = """
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_da_clear_96 (
    asset_code   TEXT NOT NULL,
    trading_day  DATE NOT NULL,
    component    TEXT NOT NULL,
    slot         SMALLINT NOT NULL,
    time_label   TEXT NOT NULL,
    mw           DOUBLE PRECISION,
    mwh          DOUBLE PRECISION,
    price        DOUBLE PRECISION,
    label        TEXT,
    on_off       TEXT,
    source_file  TEXT NOT NULL,
    posted_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, component, slot)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_id_plan_96 (
    asset_code    TEXT NOT NULL,
    trading_day   DATE NOT NULL,
    minute_of_day SMALLINT NOT NULL,
    time_label    TEXT NOT NULL,
    plan_mw       DOUBLE PRECISION,
    source_file   TEXT NOT NULL,
    posted_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, minute_of_day)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_freq_clear_h (
    asset_code   TEXT NOT NULL,
    trading_day  DATE NOT NULL,
    market       TEXT NOT NULL,
    component    TEXT NOT NULL,
    hour         SMALLINT NOT NULL,
    won          BOOLEAN NOT NULL,
    price        DOUBLE PRECISION,
    source_file  TEXT NOT NULL,
    posted_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, market, component, hour)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_bid_daily (
    asset_code            TEXT NOT NULL,
    trading_day           DATE NOT NULL,
    bid_date              DATE NOT NULL,
    mode                  TEXT,
    charge                DOUBLE PRECISION,
    discharge             DOUBLE PRECISION,
    efficiency            DOUBLE PRECISION,
    freq_bid              BOOLEAN NOT NULL,
    freq_price            DOUBLE PRECISION,
    status_24h            JSONB,
    status_source         TEXT,
    submitted_at          TIMESTAMPTZ,
    cutoff                TEXT NOT NULL,
    cutoff_provisional    BOOLEAN NOT NULL,
    unlisted_sender       BOOLEAN NOT NULL,
    effective_message_ids JSONB NOT NULL,
    messages              JSONB NOT NULL,
    raw_text              TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_code, trading_day)
);
"""


def _size(s: str) -> tuple[float, str] | None:
    """'39 KB' (Files tab) and '39.0 KB' (chat) are the same size."""
    m = re.match(r"^\s*([\d.]+)\s*([KMG]?B)\s*$", s or "")
    return (round(float(m[1]), 1), m[2]) if m else None


def _who(s: str) -> str:
    return re.sub(r"\s+", "", s or "")


def match_files(manifest: list[dict], messages: list[dict]) -> list[dict]:
    """Each manifest entry plus message_id/posted_at of the chat message that posted it, or
    `unmatched`. The seq-th download of a (name, size, sender, date) key takes the seq-th such
    message by id (the last one, flagged seq_overflow, when there are fewer)."""
    files = sorted((m for m in messages if m.get("kind") == "file"), key=lambda m: int(m["id"]))
    out = []
    for e in manifest:
        cands = [m for m in files if m["file_name"] == e["name"] and _size(m["file_size"]) == _size(e["size"])
                 and _who(m["sender"]) == _who(e["sender"])
                 and datetime.fromisoformat(m["time"]).date().isoformat() == e["row_date"]]
        if not cands:
            out.append({**e, "unmatched": True})
            continue
        overflow = e.get("seq", 0) >= len(cands)
        m = cands[-1] if overflow else cands[e.get("seq", 0)]
        out.append({**e, "message_id": m["id"], "posted_at": m["time"], "sender_chat": m["sender"],
                    "recalled": bool(m.get("recalled")), "seq_overflow": overflow})
    return out


def _read_manifest(root: Path) -> list[dict]:
    f = root / "manifest.jsonl"
    if not f.exists():
        return []
    return [json.loads(ln) for ln in f.read_text(encoding="utf-8").splitlines() if ln.strip()]


def build(root: Path, since: date | None = None) -> dict:
    """Rows for da / id_plan / fm / bids (trading_day >= since when given) and stats."""
    root = Path(root)
    chat = root / "chat.json"
    store = json.loads(chat.read_text(encoding="utf-8")) if chat.exists() else {}
    messages = [store[i] for i in sorted(store, key=int)]
    manifest = _read_manifest(root)
    stats = {"files": len(manifest), "messages": len(messages), "matched": 0, "unmatched": 0, "recalled": 0,
             "seq_overflow": 0, "other": 0, "parse_failed": 0, "superseded": 0}
    latest: dict[tuple, tuple[str, list[dict]]] = {}   # (table, trading_day[, market]) → (posted_at, rows)
    statuses = []
    for e in match_files(manifest, messages):
        if e.get("unmatched"):
            stats["unmatched"] += 1
            logger.warning("shandong payload: %s (%s, %s) has no chat message - not stored",
                           e["name"], e["row_date"], e["sender"])
            continue
        if e["recalled"]:
            stats["recalled"] += 1
            logger.warning("shandong payload: %s (%s, %s) was recalled in the chat - not stored",
                           e["name"], e["row_date"], e["sender"])
            continue
        stats["matched"] += 1
        stats["seq_overflow"] += e["seq_overflow"]
        kind = results.kind_of(e["name"])
        if kind is None:
            stats["other"] += 1
            continue
        posted = datetime.fromisoformat(e["posted_at"])
        td = results.trading_day(kind, posted).isoformat()
        try:
            rows = results.read_rows(root / e["path"])
            if kind in ("status", "status_default"):
                states = results.parse_status(rows)
                if states is None:
                    raise ValueError("not 24 hourly states")
                statuses.append({"posted_at": e["posted_at"], "sender": e["sender_chat"], "kind": kind,
                                 "states": states, "message_id": e["message_id"]})
                continue
            parsed = {"da": results.parse_da, "id_plan": results.parse_id_plan,
                      "fm_da": results.parse_fm, "fm_id": results.parse_fm}[kind](rows)
            if not parsed:
                raise ValueError("no complete rows")
        except Exception as ex:
            stats["parse_failed"] += 1
            logger.warning("shandong payload: %s (%s) not parsed: %s", e["name"], e["posted_at"], ex)
            continue
        table = "fm" if kind.startswith("fm") else kind
        extra = {"trading_day": td, "source_file": e["name"], "posted_at": e["posted_at"]}
        if table == "fm":
            extra["market"] = kind[3:]
        key = (table, td, extra.get("market"))
        rows = [{c: {**r, **extra}.get(c) for c in COLUMNS[table]} for r in parsed]
        if key in latest:
            stats["superseded"] += 1
            if latest[key][0] > e["posted_at"]:
                continue
        latest[key] = (e["posted_at"], rows)
    out = {t: [] for t in TABLES}
    for (table, td, _), (_, rows) in sorted(latest.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2] or "")):
        out[table].extend(rows)
    for r in bid_rules.derive(messages, statuses):
        out["bids"].append({c: (json.dumps(r[c], ensure_ascii=False) if c in _JSON and r[c] is not None else r[c])
                            for c in COLUMNS["bids"]})
    if since is not None:
        out = {t: [r for r in rows if r["trading_day"] >= since.isoformat()] for t, rows in out.items()}
    for t in ("da", "id_plan", "fm", "bids"):
        stats[f"{t}_days"] = len({r["trading_day"] for r in out[t]})
    days = [r["trading_day"] for rows in out.values() for r in rows]
    window = since.isoformat() if since else (min(days) if days else None)
    return {**out, "since": window, "stats": stats}


def _insert_sql(name: str) -> str:
    cols = COLUMNS[name]
    vals = ", ".join(f"CAST(:{c} AS {_CASTS[c]})" if c in _CASTS else f":{c}" for c in cols)
    return f"INSERT INTO marketdata.{TABLES[name]} ({', '.join(cols)}) VALUES ({vals})"


def writer_script(bucket: str, key: str) -> str:
    """ECS one-off writer: create the tables if missing; then, for each table with rows, replace the
    shipped window (trading_day >= since) per asset and insert — one transaction. A table with no
    rows is left alone. Needs only json/boto3/sqlalchemy; kept small for RunTask's 8192-character
    overrides limit (whitespace-compacted DDL)."""
    delete = "DELETE FROM marketdata.{} WHERE asset_code = :asset_code AND trading_day >= CAST(:since AS DATE)"
    spec = {name: (delete.format(TABLES[name]), _insert_sql(name)) for name in TABLES}
    return f"""import json, os, boto3
from sqlalchemy import create_engine, text
body = json.loads(boto3.client('s3', region_name='ap-southeast-1').get_object(Bucket={bucket!r}, Key={key!r})['Body'].read())
since = body.get('since') or '2000-01-01'
with create_engine(os.environ['PGURL']).begin() as c:
    for s in {" ".join(DDL.split())!r}.split(';'):
        if s.strip():
            c.execute(text(s))
    for name, (delete, insert) in {spec!r}.items():
        rows = body.get(name) or []
        for a in sorted({{r['asset_code'] for r in rows}}):
            c.execute(text(delete), {{'asset_code': a, 'since': since}})
        for i in range(0, len(rows), 5000):
            c.execute(text(insert), rows[i:i + 5000])
        print(name, len(rows), 'rows', flush=True)
print('DONE', flush=True)
"""


def ship(p: dict, tag: str) -> str | None:
    """Upload the rows to S3 and launch the ECS writer, through the existing wecom_nominations
    S3 + ECS path. Returns the S3 key, or None when there is nothing to load."""
    if not any(p[k] for k in TABLES):
        return None
    from services.wecom_nominations import run_daily
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump({"since": p["since"], **{k: p[k] for k in TABLES}}, fh, ensure_ascii=False, default=str)
    key = f"{run_daily.S3_KEY_PREFIX}shandong_storage_{tag}.json"
    run_daily._s3_put(fh.name, key)
    run_daily._launch_writer(writer_script(run_daily.BUCKET, key))
    return key


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Load a 滨州 capture folder (preview unless --ship).")
    ap.add_argument("--root", required=True, type=Path)
    ap.add_argument("--since", type=date.fromisoformat)
    ap.add_argument("--ship", action="store_true", help="upload to S3 and launch the ECS writer")
    args = ap.parse_args(argv)
    p = build(args.root, args.since)
    for r in p["bids"]:
        print(r["bid_date"], "→", r["trading_day"], r["mode"] or "-", f"charge={r['charge']} discharge={r['discharge']}",
              f"eff={r['efficiency']} fm={r['freq_price']}", f"status={r['status_source']}",
              f"submitted={r['submitted_at']}", "UNLISTED" if r["unlisted_sender"] else "")
    for name, table in TABLES.items():
        days = sorted({r["trading_day"] for r in p[name]})
        print(f"{table}: {len(p[name])} rows, {len(days)} days {days[0] if days else ''}…{days[-1] if days else ''}")
    for td in sorted({r["trading_day"] for r in p["da"]}):
        net = [r for r in p["da"] if r["trading_day"] == td and r["component"] == "net"]
        print(f"  da {td}: net Σmwh {sum(r['mwh'] or 0 for r in net):.2f}  price {min(r['price'] for r in net)}…"
              f"{max(r['price'] for r in net)}  ({net[0]['source_file']} @ {net[0]['posted_at']})")
    print("window from", p["since"], "| stats", json.dumps(p["stats"], ensure_ascii=False))
    if args.ship:
        print("shipped", ship(p, datetime.now().strftime("%Y-%m-%d-%H%M%S")))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
