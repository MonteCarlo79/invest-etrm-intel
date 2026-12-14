# -*- coding: utf-8 -*-
"""COPY ... FROM STDIN that works on psycopg2 (copy_expert) and psycopg3 (cursor.copy)."""
from __future__ import annotations


def copy_from_csv(cur, sql: str, buf) -> None:
    """Run a ``COPY ... FROM STDIN`` statement feeding it the text buffer ``buf``."""
    if hasattr(cur, "copy_expert"):  # psycopg2
        cur.copy_expert(sql, buf)
        return
    with cur.copy(sql) as cp:  # psycopg3
        cp.write(buf.read())
