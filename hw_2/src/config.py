"""Настройки пайплайна (читаются из переменных окружения контейнера Airflow)."""

from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

# Подключение к хранилищу (Airflow Connection, см. README и .env.example).
DWH_CONN_ID = os.getenv("DWH_CONN_ID", "dwh_postgres")

# Каталог снимков источника.
SNAPSHOT_DIR = Path(os.getenv("SOURCE_SNAPSHOT_DIR", str(REPO_ROOT / "sample_data" / "snapshots")))

# Размер страницы при выгрузке из источника.
PAGE_SIZE = int(os.getenv("SOURCE_PAGE_SIZE", "50"))

# Датасет в таблице прогресса ctl.watermark.
DATASET = os.getenv("DWH_DATASET", "orders_snapshot")
