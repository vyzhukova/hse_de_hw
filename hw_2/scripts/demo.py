#!/usr/bin/env python3
"""Полный демонстрационный прогон ДЗ2 с сохранением evidence.

Сценарий (каждый шаг — отдельный запуск DAG):

  01  batch 1 (2024-06-01)  -> первая загрузка
  02  batch 2 (2024-06-02)  -> новые и изменённые записи
  03  batch 2 (повтор)      -> повторный запуск того же пакета, дублей быть не должно
  04  batch 3 (2024-06-03)  -> ещё один пакет, мягкие дефекты уходят в карантин
  05  batch 4_bad           -> намеренное нарушение: задача проверок должна упасть
  06  batch 4_fixed         -> повторная обработка того же пакета после исправления

После каждого запуска снимается контрольный отчёт по слоям.

Запуск (нужен работающий `docker compose up -d`):

    python scripts/demo.py
"""

from __future__ import annotations

import csv
import os
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from trigger_run import DAG_ID, AirflowApi, load_env  # noqa: E402

EVIDENCE = REPO_ROOT / "evidence"
SUMMARY_CSV = EVIDENCE / "summary.csv"
SUMMARY_COLUMNS = [
    "step",
    "dag_state",
    "watermark",
    "stg_raw_orders",
    "stg_clean_orders",
    "dds_orders",
    "dds_order_duplicates",
    "dds_customers",
    "scd2_versions",
    "quarantine_orders",
    "quarantine_customers",
]

STEPS = [
    ("01_batch1", ["--snapshot-ts", "2024-06-01T12:00:00+00:00"], "success"),
    ("02_batch2", ["--snapshot-ts", "2024-06-02T12:00:00+00:00"], "success"),
    ("03_batch2_rerun", ["--snapshot-ts", "2024-06-02T12:00:00+00:00"], "success"),
    ("04_batch3", ["--snapshot-ts", "2024-06-03T12:00:00+00:00"], "success"),
    (
        "05_batch4_bad",
        ["--snapshot-ts", "2024-06-04T12:00:00+00:00", "--source-file", "snapshot_2024-06-04_bad.json"],
        "failed",
    ),
    (
        "06_batch4_fixed",
        ["--snapshot-ts", "2024-06-04T12:00:00+00:00", "--source-file", "snapshot_2024-06-04_fixed.json"],
        "success",
    ),
]


def build_api() -> AirflowApi:
    env = {**load_env(REPO_ROOT / ".env"), **os.environ}
    return AirflowApi(
        env.get("AIRFLOW_BASE_URL", "http://localhost:8080"),
        env.get("AIRFLOW_ADMIN_USER", "admin"),
        env.get("AIRFLOW_ADMIN_PASSWORD", "admin"),
    )


def wait_for_dag(api: AirflowApi, timeout: int = 600, poll: int = 5) -> None:
    """Дождаться, пока webserver поднимется, а планировщик распарсит DAG."""
    deadline = time.time() + timeout
    last_error = ""
    attempt = 0
    while time.time() < deadline:
        attempt += 1
        try:
            api.json("GET", f"/api/v1/dags/{DAG_ID}")
            api.json("PATCH", f"/api/v1/dags/{DAG_ID}", {"is_paused": False})
            return
        except RuntimeError as error:  # DAG ещё не распарсен или webserver поднимается
            last_error = str(error)
            if attempt % 6 == 1:
                print(f"  ... ждём Airflow и DAG (попытка {attempt}): {last_error[:140]}")
            time.sleep(poll)
    raise RuntimeError(f"DAG {DAG_ID} не появился за {timeout} c. Последняя ошибка: {last_error}")


def run_psql(sql_args: list[str]) -> str:
    command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "dwh-db",
        "psql",
        "-U",
        "dwh",
        "-d",
        "dwh",
        "-v",
        "ON_ERROR_STOP=1",
        *sql_args,
    ]
    # psql внутри контейнера отдаёт UTF-8; задаём кодировку явно, чтобы Windows
    # не превратил русские заголовки в mojibake в сохранённых отчётах.
    result = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, text=True, encoding="utf-8")
    if result.returncode != 0:
        raise RuntimeError(f"psql завершился с ошибкой: {result.stderr.strip()}")
    return result.stdout


def main() -> int:
    EVIDENCE.mkdir(exist_ok=True)
    log_path = EVIDENCE / "demo_run.log"
    rows: list[dict[str, str]] = []
    failures: list[str] = []

    api = build_api()
    print("Ожидаю DAG в Airflow...")
    wait_for_dag(api)
    print("DAG доступен, начинаю сценарий.\n")

    with log_path.open("w", encoding="utf-8") as log:
        for label, args, expected in STEPS:
            command = [sys.executable, str(REPO_ROOT / "scripts" / "trigger_run.py"), *args, "--label", label]
            log.write(f"\n{'=' * 78}\n$ {' '.join(command)}\n{'=' * 78}\n")
            log.flush()

            result = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, text=True)
            log.write(result.stdout)
            log.write(result.stderr)
            log.flush()

            state = "success" if result.returncode == 0 else "failed"
            print(f"{label:<20} -> {state} (ожидалось: {expected})")
            if state != expected:
                failures.append(f"{label}: ожидалось {expected}, получено {state}")

            target = EVIDENCE / "runs" / label
            target.mkdir(parents=True, exist_ok=True)
            try:
                state_report = run_psql(["-f", "/sql/verify/state_report.sql"])
            except RuntimeError as error:
                state_report = f"отчёт по слоям недоступен: {error}"
                print(f"{'':<20}   отчёт по слоям недоступен: {error}")
            (target / "state_report.txt").write_text(state_report, encoding="utf-8")

            row = {column: "" for column in SUMMARY_COLUMNS[2:]}
            row["step"] = label
            row["dag_state"] = state
            try:
                summary = run_psql(["-t", "-A", "-F", "|", "-f", "/sql/verify/summary.sql"]).strip()
                values = [value.strip() for value in summary.split("|")]
                if len(values) == len(SUMMARY_COLUMNS) - 2:
                    row.update(dict(zip(SUMMARY_COLUMNS[2:], values)))
                else:
                    print(f"{'':<20}   неожиданный формат summary: {summary!r}")
            except RuntimeError as error:
                print(f"{'':<20}   summary недоступен: {error}")
            rows.append(row)
            print(f"{'':<20}   watermark={row.get('watermark')} dds_orders={row.get('dds_orders')} "
                  f"scd2={row.get('scd2_versions')} quarantine={row.get('quarantine_orders')}")

    with SUMMARY_CSV.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=SUMMARY_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    try:
        final_report = run_psql(["-f", "/sql/verify/state_report.sql"])
    except RuntimeError as error:
        final_report = f"итоговый отчёт недоступен: {error}"
    (EVIDENCE / "final_state_report.txt").write_text(final_report, encoding="utf-8")

    print(f"\nEvidence: {EVIDENCE}")
    if failures:
        print("Расхождения со сценарием:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("Все шаги отработали как ожидалось.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
