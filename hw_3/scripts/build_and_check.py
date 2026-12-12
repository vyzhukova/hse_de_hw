#!/usr/bin/env python3
"""Create/refresh the HW3 mart twice, verify it, and save query evidence."""

from __future__ import annotations

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_DIR = ROOT / "hw_2"
EVIDENCE = ROOT / "hw_3" / "evidence"
PSQL = ["docker", "compose", "exec", "-T", "dwh-db", "psql", "-U", "dwh", "-d", "dwh", "-v", "ON_ERROR_STOP=1"]


def run(args: list[str], *, capture: bool = False) -> str:
    result = subprocess.run(
        args,
        cwd=COMPOSE_DIR,
        check=False,
        capture_output=capture,
        text=True,
        encoding="utf-8",
    )
    if result.returncode:
        raise RuntimeError(result.stderr if capture else f"Command failed: {' '.join(args)}")
    return result.stdout if capture else ""


def scalar(sql: str) -> str:
    return run(PSQL + ["-t", "-A", "-c", sql], capture=True).strip()


def main() -> None:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    run(["docker", "compose", "up", "-d", "--build", "hw3-dashboard"])

    before = scalar("select count(*) || '|' || count(distinct order_id) || '|' || coalesce(sum(amount),0) from dm.v_orders_analytics")
    run(["docker", "compose", "run", "--rm", "hw3-mart-bootstrap"])
    after = scalar("select count(*) || '|' || count(distinct order_id) || '|' || coalesce(sum(amount),0) from dm.v_orders_analytics")
    if before != after:
        raise RuntimeError(f"Повторное создание витрины изменило итог: {before!r} -> {after!r}")

    verification = run(PSQL + ["-f", "/hw3/sql/verify_mart.sql"], capture=True)
    sample = run(
        PSQL + ["-c", "select order_id, order_date, status, amount, currency, customer_city from dm.v_orders_analytics order by order_date, order_id limit 12"],
        capture=True,
    )
    reconciliation = run(
        PSQL + ["-c", "select m.currency, count(distinct m.order_id) as mart_orders, sum(m.amount)::numeric(14,2) as mart_order_amount, (select sum(d.amount)::numeric(14,2) from dds.dds_orders d where d.is_deleted is not true and d.currency=m.currency) as dds_order_amount from dm.v_orders_analytics m group by m.currency order by m.currency"],
        capture=True,
    )

    (EVIDENCE / "verification.txt").write_text(verification, encoding="utf-8")
    (EVIDENCE / "mart_sample.txt").write_text(sample, encoding="utf-8")
    (EVIDENCE / "bi_reconciliation.txt").write_text(reconciliation, encoding="utf-8")
    (EVIDENCE / "refresh_repeat.txt").write_text(f"before count|unique|amount: {before}\nafter  count|unique|amount: {after}\n", encoding="utf-8")
    print("Витрина обновлена и проверена.")
    print(f"До/после повторного обновления: {before} / {after}")
    print(f"Evidence: {EVIDENCE}")
    print("Dashboard: http://localhost:8501")


if __name__ == "__main__":
    main()
