"""Agent 的三个只读工具：list_tables、describe_table、run_sql。每次调用由 @traced_tool 产出一个 span。

只读由两层保证：以 mode=ro 打开文件；authorizer 只放行查询类操作（拒绝 DDL/DML、ATTACH、PRAGMA）。
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from llmobs.instrumentation.tools import traced_tool

MAX_ROWS = 50
MAX_CELL = 200
QUERY_TIMEOUT_S = 10.0
_READ_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    sqlite3.SQLITE_RECURSIVE,
}


def _authorize(action: int, arg1: str | None, arg2: str | None, *_: Any) -> int:
    if action == sqlite3.SQLITE_FUNCTION and (arg2 or "").lower() == "load_extension":
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK if action in _READ_ACTIONS else sqlite3.SQLITE_DENY


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _render(columns: list[str], rows: list[tuple[Any, ...]], truncated: bool) -> str:
    def cell(v: Any) -> str:
        s = "NULL" if v is None else str(v).replace("\t", " ").replace("\n", " ")
        return s if len(s) <= MAX_CELL else s[:MAX_CELL] + "…"

    lines = ["\t".join(columns), *("\t".join(cell(v) for v in r) for r in rows)]
    if truncated:
        lines.append(f"（只显示前 {len(rows)} 行，还有更多）")
    elif not rows:
        lines.append("（0 行）")
    return "\n".join(lines)


class Database:
    def __init__(self, path: str | Path, timeout_s: float = QUERY_TIMEOUT_S) -> None:
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(f"数据库不存在：{self.path}")
        self.timeout_s = timeout_s

    def query(
        self, sql: str, params: tuple[Any, ...] = (), limit: int | None = None
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        """执行一条只读 SQL。超时抛 TimeoutError，其他错误抛 sqlite3.Error。"""
        con = sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro", uri=True)
        try:
            con.text_factory = lambda b: b.decode("utf-8", "replace")
            con.set_authorizer(_authorize)
            deadline = time.monotonic() + self.timeout_s
            con.set_progress_handler(lambda: time.monotonic() > deadline, 10_000)
            try:
                cur = con.execute(sql, params)
                rows = cur.fetchall() if limit is None else cur.fetchmany(limit)
            except sqlite3.OperationalError as e:
                if "interrupted" in str(e):
                    raise TimeoutError(f"查询超过 {self.timeout_s:g} 秒") from e
                raise
            return [d[0] for d in cur.description or []], rows
        finally:
            con.close()

    def tables(self) -> list[str]:
        sql = "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        return [r[0] for r in self.query(sql)[1]]


def make_tools(db: Database) -> dict[str, Callable[..., str]]:
    @traced_tool
    def list_tables() -> str:
        return "\n".join(db.tables())

    @traced_tool
    def describe_table(table: str) -> str:
        match = next((t for t in db.tables() if t.lower() == table.lower()), None)
        if match is None:
            raise ValueError(f"没有这张表：{table}。可用的表：{', '.join(db.tables())}")
        ddl = db.query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", (match,))[1][0][0]
        columns, rows = db.query(f"SELECT * FROM {_quote(match)} LIMIT 3")
        return f"{ddl}\n\n示例数据：\n{_render(columns, rows, False)}"

    @traced_tool
    def run_sql(sql: str) -> str:
        columns, rows = db.query(sql, limit=MAX_ROWS + 1)
        return _render(columns, rows[:MAX_ROWS], len(rows) > MAX_ROWS)

    return {"list_tables": list_tables, "describe_table": describe_table, "run_sql": run_sql}


def _spec(name: str, description: str, **props: str) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {k: {"type": "string", "description": v} for k, v in props.items()},
                "required": list(props),
            },
        },
    }


TOOL_SPECS = [
    _spec("list_tables", "列出数据库中的所有表"),
    _spec("describe_table", "查看一张表的建表语句和 3 行示例数据", table="表名"),
    _spec("run_sql", f"执行一条只读的 SQLite SELECT，最多返回 {MAX_ROWS} 行", sql="SQL 语句"),
]
