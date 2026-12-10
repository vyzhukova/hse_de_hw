"""HW2: пайплайн заказов интернет-магазина в Apache Airflow.

Цепочка задач:

    resolve_batch     -> выбрать пакет (снимок источника) и batch_id
    extract_snapshot  -> постранично выгрузить источник в STG.raw (jsonb, append-only)
    validate_batch    -> проверки качества, clean-слой и карантин (гейт)
    dbt_run_staging   -> dbt: типизация и дедупликация (stg.stg_orders/stg_customers)
    dbt_run_dds       -> dbt: инкрементальный merge в DDS по ключу + сравнению хешей
    dbt_snapshot      -> dbt snapshot: SCD2 история клиентов
    dbt_run_scd2_view -> dbt: представление с признаком актуальной версии
    dbt_test          -> dbt test: контрактные тесты и проверки истории
    log_layer_counts  -> контрольные цифры по слоям (в лог, для evidence)
    advance_watermark -> сдвиг прогресса загрузки (только после успеха)
"""

from __future__ import annotations

import itertools
import logging
import os
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from src.config import DATASET, PAGE_SIZE, SNAPSHOT_DIR
from src.db import get_hook, insert_rows, record_hash, to_json
from src.quality import run_quality_gate
from src.source_client import SnapshotSource

log = logging.getLogger(__name__)

DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_BIN = os.getenv("DBT_BIN", "/opt/dbt-venv/bin/dbt")

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
}

DAG_DOC = """
### Пайплайн заказов: STG -> DDS

Источник — постраничный снимок `orders`/`customers` (mock API, файлы в `sample_data/snapshots`).
Один запуск DAG обрабатывает один пакет (`snapshot_ts`).

* **STG.raw** (`stg.raw_orders`, `stg.raw_customers`) — сырые строки пакета в `jsonb`, append-only,
  ключ `(snapshot_ts, source_row_number)`. Повторная загрузка пакета перезаписывает его.
* **STG.clean** (`stg.raw_orders_clean`, `stg.raw_customers_clean`) — строки, прошедшие проверки;
  карантин — `stg.quarantine_orders` / `stg.quarantine_customers`.
* **DDS** (`dds.dds_orders`, `dds.dds_customers`) — типизированное актуальное состояние,
  инкрементальный merge по бизнес-ключу с фильтром по хешу строки.
* **DDS.История** (`dds.customers_history`) — SCD2 по клиентам (dbt snapshot),
  `dds.dds_customer_scd2` — версии с флагом `is_current`.

Прогресс загрузки — `ctl.watermark` (датасет `orders_snapshot`).
"""


def _parse_ts(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


@dag(
    dag_id="dwh_orders_pipeline",
    description="HW2: инкрементальная загрузка заказов STG -> DDS, dbt, SCD2, качество данных",
    schedule=None,
    start_date=datetime(2024, 6, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["hw2", "dwh", "orders"],
    doc_md=DAG_DOC,
    params={
        "snapshot_ts": Param(
            default="",
            type="string",
            description="Время снимка источника (ISO 8601). Пусто — взять следующий пакет после watermark.",
        ),
        "source_file": Param(
            default="",
            type="string",
            description="Имя файла снимка (например snapshot_2024-06-04_bad.json). Пусто — по snapshot_ts.",
        ),
        "page_size": Param(default=PAGE_SIZE, type="integer", minimum=1),
    },
)
def dwh_orders_pipeline():

    @task
    def resolve_batch(**context) -> dict:
        """Определить пакет к обработке и зафиксировать границу инкремента."""
        params = context["params"]
        hook = get_hook()
        row = hook.get_first(
            "select last_snapshot_ts, last_batch_id from ctl.watermark where dataset = %s",
            parameters=(DATASET,),
        )
        watermark = row[0] if row else datetime(2000, 1, 1, tzinfo=timezone.utc)
        source = SnapshotSource(SNAPSHOT_DIR)

        requested_ts = params.get("snapshot_ts") or None
        source_file = params.get("source_file") or None
        if requested_ts:
            snapshot = source.resolve(_parse_ts(requested_ts), source_file)
            mode = "manual"
        else:
            snapshot = source.next_after(watermark)
            if snapshot is None:
                raise AirflowSkipException(f"новых снимков после {watermark.isoformat()} нет")
            mode = "auto"

        batch = {
            "batch_id": f"orders_snapshot__{snapshot.snapshot_ts:%Y%m%dT%H%M%S}Z",
            "snapshot_ts": snapshot.snapshot_ts.isoformat(),
            "source_file": snapshot.path.name,
            "mode": mode,
            "page_size": int(params.get("page_size") or PAGE_SIZE),
            "watermark_before": watermark.isoformat(),
            "source_rows": {
                "customers": len(snapshot.customers),
                "orders": len(snapshot.orders),
            },
        }
        log.info("Пакет к обработке: %s", batch)
        return batch

    @task
    def extract_snapshot(batch: dict) -> dict:
        """Постраничная выгрузка источника в слой STG.raw."""
        source = SnapshotSource(SNAPSHOT_DIR)
        hook = get_hook()
        snapshot_ts = _parse_ts(batch["snapshot_ts"])

        # идемпотентность: пакет перезаписывается целиком
        hook.run("delete from stg.raw_orders where snapshot_ts = %s", parameters=(snapshot_ts,))
        hook.run("delete from stg.raw_customers where snapshot_ts = %s", parameters=(snapshot_ts,))

        counters = {"orders": itertools.count(), "customers": itertools.count()}
        rows = {"orders": [], "customers": []}
        pages = 0

        for page in source.iter_pages(snapshot_ts, batch["source_file"], batch["page_size"]):
            pages += 1
            for payload in page.rows:
                key = payload.get("order_id") if page.entity == "orders" else payload.get("customer_id")
                rows[page.entity].append(
                    (
                        snapshot_ts,
                        next(counters[page.entity]),
                        batch["batch_id"],
                        key,
                        to_json(payload),
                        record_hash(payload),
                    )
                )
            log.info("страница %s: сущность=%s, строк=%s", page.page, page.entity, len(page.rows))

        columns = ("snapshot_ts", "source_row_number", "batch_id", "record_key", "payload", "row_hash")
        inserted_orders = insert_rows("stg.raw_orders", columns, rows["orders"])
        inserted_customers = insert_rows("stg.raw_customers", columns, rows["customers"])

        stats = {
            "batch_id": batch["batch_id"],
            "snapshot_ts": batch["snapshot_ts"],
            "pages": pages,
            "orders_loaded": inserted_orders,
            "customers_loaded": inserted_customers,
        }
        log.info("Выгружено в STG.raw: %s", stats)
        return stats

    @task
    def validate_batch(batch: dict) -> dict:
        """Проверки качества: clean-слой, карантин, падение задачи при critical."""
        return run_quality_gate(batch)

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} run --profiles-dir {DBT_DIR} --select staging",
    )

    dbt_run_dds = BashOperator(
        task_id="dbt_run_dds",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} run --profiles-dir {DBT_DIR} --select dds",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_customers",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} snapshot --profiles-dir {DBT_DIR}",
    )

    dbt_scd2_view = BashOperator(
        task_id="dbt_run_scd2_view",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} run --profiles-dir {DBT_DIR} --select scd2",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} test --profiles-dir {DBT_DIR}",
    )

    @task
    def log_layer_counts() -> dict:
        """Контрольные цифры по слоям — попадают в лог задачи (evidence)."""
        hook = get_hook()
        queries = {
            "stg.raw_orders": "select count(*) from stg.raw_orders",
            "stg.raw_orders_clean": "select count(*) from stg.raw_orders_clean",
            "stg.raw_customers": "select count(*) from stg.raw_customers",
            "stg.quarantine_orders": "select count(*) from stg.quarantine_orders",
            "dds.dds_orders": "select count(*) from dds.dds_orders",
            "dds.dds_customers": "select count(*) from dds.dds_customers",
            "dds.customers_history": "select count(*) from dds.customers_history",
        }
        counts = {name: hook.get_first(sql)[0] for name, sql in queries.items()}
        duplicates = hook.get_first(
            "select count(*) from (select order_id from dds.dds_orders group by 1 having count(*) > 1) dup"
        )[0]
        counts["dds.dds_orders_duplicate_keys"] = duplicates
        log.info("Итог по слоям: %s", counts)
        return counts

    @task
    def advance_watermark(batch: dict, report: dict, counts: dict) -> dict:
        """Сдвинуть прогресс загрузки. Выполняется только после успешных проверок."""
        hook = get_hook()
        snapshot_ts = _parse_ts(batch["snapshot_ts"])
        hook.run(
            """
            insert into ctl.watermark (dataset, last_snapshot_ts, last_batch_id, updated_at)
            values (%s, %s, %s, now())
            on conflict (dataset) do update
               set last_snapshot_ts = greatest(ctl.watermark.last_snapshot_ts, excluded.last_snapshot_ts),
                   last_batch_id = case
                       when excluded.last_snapshot_ts >= ctl.watermark.last_snapshot_ts
                       then excluded.last_batch_id
                       else ctl.watermark.last_batch_id
                   end,
                   updated_at = now()
            """,
            parameters=(DATASET, snapshot_ts, batch["batch_id"]),
        )
        summary = {
            "batch_id": batch["batch_id"],
            "snapshot_ts": batch["snapshot_ts"],
            "orders_loaded": batch["source_rows"]["orders"],
            "orders_quarantined": report["orders"]["quarantined"],
            "dds_orders": counts["dds.dds_orders"],
            "dds_orders_duplicate_keys": counts["dds.dds_orders_duplicate_keys"],
        }
        log.info("Watermark сдвинут, итог запуска: %s", summary)
        return summary

    batch = resolve_batch()
    extracted = extract_snapshot(batch)
    validated = validate_batch(batch)
    counts = log_layer_counts()

    extracted >> validated >> dbt_run_staging
    dbt_run_staging >> dbt_run_dds >> dbt_snapshot >> dbt_scd2_view >> dbt_test >> counts
    advance_watermark(batch, validated, counts)


dwh_orders_pipeline()
