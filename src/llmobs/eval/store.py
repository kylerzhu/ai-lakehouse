"""评测结果的 Postgres 读写。连接参数来自环境变量，端口只在本机开放。"""

from __future__ import annotations

import os
from typing import Any

import psycopg
from psycopg import sql


def connect() -> psycopg.Connection[Any]:
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.environ.get("POSTGRES_PORT", "5433")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )


def insert_rows(con: psycopg.Connection[Any], table: str, rows: list[dict[str, Any]]) -> None:
    """按字典的键写入 ops.<table>，不提交，由调用方控制事务。"""
    if not rows:
        return
    cols = list(rows[0])
    stmt = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier("ops", table),
        sql.SQL(", ").join(map(sql.Identifier, cols)),
        sql.SQL(", ").join(map(sql.Placeholder, cols)),
    )
    with con.cursor() as cur:
        cur.executemany(stmt, rows)
