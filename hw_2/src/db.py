"""Тонкая обёртка над PostgresHook: вставка пачек строк и чтение SQL-файлов."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Iterable, Sequence

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json, execute_values

from src.config import DWH_CONN_ID, REPO_ROOT

SQL_DIR = Path(REPO_ROOT) / "sql"


def get_hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=DWH_CONN_ID)


def read_sql(relative_path: str) -> str:
    """Прочитать SQL-файл из каталога sql/ репозитория."""
    return (SQL_DIR / relative_path).read_text(encoding="utf-8")


def record_hash(payload: dict) -> str:
    """Стабильный хеш записи источника (для сравнения версий)."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.md5(canonical.encode("utf-8")).hexdigest()


def insert_rows(table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> int:
    """Вставить строки одной пачкой через execute_values (jsonb -> psycopg2.Json)."""
    rows = list(rows)
    if not rows:
        return 0
    hook = get_hook()
    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            execute_values(
                cursor,
                f"insert into {table} ({', '.join(columns)}) values %s",
                rows,
                page_size=500,
            )
        conn.commit()
    finally:
        conn.close()
    return len(rows)


def to_json(payload: dict) -> Json:
    return Json(payload)
