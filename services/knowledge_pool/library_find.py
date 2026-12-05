"""Where did it get filed? Query the vault ledger joined to the KB docs table."""
from __future__ import annotations


def find(pg_url: str, query: str, days: int = 30, limit: int = 10) -> str:
    empty = f"没有找到相关入库记录（近 {days} 天）。"
    terms = (query or "").split()
    if not terms or not pg_url:
        return empty
    import psycopg2
    where = " AND ".join("(d.title ILIKE %s OR d.file_name ILIKE %s)" for _ in terms)
    params: list = []
    for t in terms:
        params += [f"%{t}%", f"%{t}%"]
    params += [int(days), int(limit)]
    sql = (
        "SELECT COALESCE(NULLIF(d.title, ''), d.file_name), d.file_name, n.path, n.channel, n.written_at "
        "FROM staging.vault_notes n JOIN staging.spot_knowledge_docs d ON d.id = n.doc_id "
        f"WHERE {where} AND n.written_at >= NOW() - (%s * INTERVAL '1 day') "
        "ORDER BY n.written_at DESC LIMIT %s"
    )
    conn = None
    try:
        conn = psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                                connect_timeout=5)
        cur = conn.cursor()
        try:
            cur.execute(sql, params)
            rows = cur.fetchall()
        finally:
            cur.close()
        conn.rollback()
    finally:
        if conn is not None:
            conn.close()
    if not rows:
        return empty
    return "\n".join(
        f"• {title} → {path}（{channel}，{written_at.strftime('%Y-%m-%d')}）"
        for title, _fn, path, channel, written_at in rows
    )
