#!/usr/bin/env python3
"""Запустить DAG через REST API Airflow и сохранить evidence.

Скрипт использует только стандартную библиотеку, поэтому работает
и на хосте (Windows/Linux), и внутри контейнера.

Примеры:

    # пакет от 2024-06-02 (первый запуск)
    python scripts/trigger_run.py --snapshot-ts 2024-06-02T12:00:00+00:00 --label snapshot_2_run1

    # повтор того же пакета (проверка идемпотентности)
    python scripts/trigger_run.py --snapshot-ts 2024-06-02T12:00:00+00:00 --label snapshot_2_run2

    # намеренно битый пакет (проверки качества должны упасть)
    python scripts/trigger_run.py --snapshot-ts 2024-06-04T12:00:00+00:00 \
        --source-file snapshot_2024-06-04_bad.json --label snapshot_4_bad

Результат: evidence/runs/<label>/summary.json и по файлу на задачу с логом.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DAG_ID = "dwh_orders_pipeline"
TERMINAL_STATES = {"success", "failed", "upstream_failed"}


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip()
    return values


class AirflowApi:
    def __init__(self, base_url: str, user: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}", "Content-Type": "application/json"}

    def call(self, method: str, path: str, payload: dict | None = None, accept: str = "application/json") -> str:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        request = urllib.request.Request(
            self.base_url + path,
            data=data,
            method=method,
            headers={**self.headers, "Accept": accept},
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as error:  # noqa: PERF203 - нужен текст ошибки API
            body = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"{method} {path} -> HTTP {error.code}: {body}") from error
        except (urllib.error.URLError, OSError) as error:
            # веб-сервер ещё поднимается / соединение оборвалось — вызывающий код повторит запрос
            raise RuntimeError(f"{method} {path} -> Airflow API недоступен: {error}") from error

    def json(self, method: str, path: str, payload: dict | None = None) -> dict:
        body = self.call(method, path, payload)
        return json.loads(body) if body.strip() else {}


def wait_for_run(api: AirflowApi, run_id: str, timeout: int, poll: int = 5) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = api.json("GET", f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}")
        if run.get("state") in TERMINAL_STATES:
            return run
        time.sleep(poll)
    return api.json("GET", f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}")


def _task_id(instance: dict) -> str:
    """REST API Airflow отдаёт snake_case (task_id), но подстрахуемся."""
    return instance.get("task_id") or instance.get("taskId") or "unknown_task"


def collect_task_instances(api: AirflowApi, run_id: str) -> list[dict]:
    response = api.json(
        "GET",
        f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances?limit=200",
    )
    instances = response.get("task_instances", [])
    return sorted(
        instances,
        key=lambda item: (item.get("start_date") or item.get("startDate") or "", _task_id(item)),
    )


def save_logs(api: AirflowApi, run_id: str, instances: list[dict], target: Path) -> None:
    target.mkdir(parents=True, exist_ok=True)
    for instance in instances:
        task_id = _task_id(instance)
        try_number = instance.get("try_number") or instance.get("tryNumber") or 1
        path = (
            f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances/"
            f"{task_id}/logs/{try_number}"
        )
        try:
            log_text = api.call("GET", path, accept="text/plain")
        except RuntimeError as error:
            log_text = f"лог недоступен: {error}"
        (target / f"{task_id}.log").write_text(log_text, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--snapshot-ts", required=True, help="время снимка источника (ISO 8601)")
    parser.add_argument("--source-file", default=None, help="имя файла снимка (для битого/исправленного пакета)")
    parser.add_argument("--label", required=True, help="метка прогона для каталога evidence/runs/<label>")
    parser.add_argument("--base-url", default="http://localhost:8080", help="адрес Airflow API")
    parser.add_argument("--timeout", type=int, default=900, help="ожидание завершения, секунды")
    parser.add_argument("--no-wait", action="store_true", help="не ждать завершения")
    args = parser.parse_args()

    env = {**load_env(REPO_ROOT / ".env"), **os.environ}
    api = AirflowApi(
        args.base_url,
        env.get("AIRFLOW_ADMIN_USER", "admin"),
        env.get("AIRFLOW_ADMIN_PASSWORD", "admin"),
    )

    conf: dict[str, str] = {"snapshot_ts": args.snapshot_ts}
    if args.source_file:
        conf["source_file"] = args.source_file
    run_id = f"hw2__{args.label}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"

    run = api.json("POST", f"/api/v1/dags/{DAG_ID}/dagRuns", {"dag_run_id": run_id, "conf": conf})
    print(f"Запущен DAG {DAG_ID}: dag_run_id={run['dag_run_id']}, conf={conf}")

    if args.no_wait:
        return 0

    run = wait_for_run(api, run_id, args.timeout)
    instances = collect_task_instances(api, run_id)
    evidence_dir = REPO_ROOT / "evidence" / "runs" / args.label
    save_logs(api, run_id, instances, evidence_dir)

    summary = {
        "label": args.label,
        "dag_run_id": run_id,
        "conf": conf,
        "state": run.get("state"),
        "start_date": run.get("start_date") or run.get("startDate"),
        "end_date": run.get("end_date") or run.get("endDate"),
        "tasks": [
            {
                "task_id": _task_id(item),
                "state": item.get("state"),
                "try_number": item.get("try_number") or item.get("tryNumber"),
                "duration": item.get("duration"),
            }
            for item in instances
        ],
    }
    (evidence_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    print(f"Состояние запуска: {run.get('state')}")
    for item in summary["tasks"]:
        print(f"  {item['task_id']:<28} {str(item['state']):<16} попытка={item['try_number']}")
    print(f"Evidence: {evidence_dir}")

    return 0 if run.get("state") == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
