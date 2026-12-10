"""Проверки качества данных на границе STG.

Правила применяются к каждому загруженному пакету **до** обновления DDS:

* `critical` — грубое нарушение целостности пакета. Строка уходит в карантин,
  пакет не публикуется в слой `clean`, задача Airflow падает (`AirflowException`),
  прогресс (watermark) не двигается.
* `soft` — дефект отдельной записи. Строка уходит в карантин, остальные строки
  пакета продолжают путь в DDS.

Карантин — таблицы `stg.quarantine_orders` / `stg.quarantine_customers`
(по строке на каждое нарушенное правило).
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Sequence

from airflow.exceptions import AirflowException
from psycopg2.extras import Json, execute_values

from src.db import get_hook

log = logging.getLogger(__name__)

CRITICAL = "critical"
SOFT = "soft"


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str
    description: str


ORDER_RULES: tuple[Rule, ...] = (
    Rule("order_id_not_null", CRITICAL, "order_id обязателен"),
    Rule("order_id_unique_in_batch", CRITICAL, "order_id уникален внутри пакета"),
    Rule("customer_id_not_null", CRITICAL, "заказ ссылается на клиента"),
    Rule("amount_not_negative", CRITICAL, "сумма заказа — число >= 0"),
    Rule("status_allowed", SOFT, "статус есть в справочнике ctl.ref_order_status"),
    Rule("currency_allowed", SOFT, "валюта есть в справочнике ctl.ref_currency"),
)

CUSTOMER_RULES: tuple[Rule, ...] = (
    Rule("customer_id_not_null", CRITICAL, "customer_id обязателен"),
    Rule("customer_id_unique_in_batch", CRITICAL, "customer_id уникален внутри пакета"),
    Rule("email_format", SOFT, "e-mail содержит @ и домен"),
)

RULES_BY_ENTITY: dict[str, tuple[Rule, ...]] = {
    "orders": ORDER_RULES,
    "customers": CUSTOMER_RULES,
}

# Куда писать результаты проверки каждого слоя-источника.
TARGETS: dict[str, dict[str, str]] = {
    "orders": {
        "raw": "stg.raw_orders",
        "clean": "stg.raw_orders_clean",
        "quarantine": "stg.quarantine_orders",
    },
    "customers": {
        "raw": "stg.raw_customers",
        "clean": "stg.raw_customers_clean",
        "quarantine": "stg.quarantine_customers",
    },
}


def _as_ts(value: str | datetime) -> datetime:
    return datetime.fromisoformat(value) if isinstance(value, str) else value


@dataclass
class CheckOutcome:
    """Результат проверки одной сущности в одном пакете."""

    entity: str
    total: int
    violations: dict[int, list[str]] = field(default_factory=dict)
    rule_hits: Counter = field(default_factory=Counter)

    @property
    def quarantined(self) -> int:
        return len(self.violations)

    @property
    def clean(self) -> int:
        return self.total - self.quarantined

    @property
    def critical_rules(self) -> list[str]:
        severity = {rule.name: rule.severity for rule in RULES_BY_ENTITY[self.entity]}
        return sorted({name for names in self.violations.values() for name in names
                       if severity[name] == CRITICAL})

    def as_dict(self) -> dict[str, Any]:
        return {
            "entity": self.entity,
            "total": self.total,
            "clean": self.clean,
            "quarantined": self.quarantined,
            "rule_hits": dict(sorted(self.rule_hits.items())),
            "critical_rules": self.critical_rules,
        }


def _evaluate(entity: str, rows: Sequence[dict], extra_checks) -> CheckOutcome:
    outcome = CheckOutcome(entity=entity, total=len(rows))
    key_counts = Counter(row["record_key"] for row in rows if row["record_key"])
    for index, row in enumerate(rows):
        found = extra_checks(row, key_counts)
        if found:
            outcome.violations[index] = found
            outcome.rule_hits.update(found)
    return outcome


def evaluate_orders(
    rows: Sequence[dict],
    allowed_statuses: set[str],
    allowed_currencies: set[str],
) -> CheckOutcome:
    def checks(row: dict, key_counts: Counter) -> list[str]:
        payload = row["payload"]
        found: list[str] = []
        if not row["record_key"]:
            found.append("order_id_not_null")
        elif key_counts[row["record_key"]] > 1:
            found.append("order_id_unique_in_batch")
        if not payload.get("customer_id"):
            found.append("customer_id_not_null")
        amount = payload.get("amount")
        if not isinstance(amount, (int, float)) or isinstance(amount, bool) or amount < 0:
            found.append("amount_not_negative")
        if str(payload.get("status", "")).strip().upper() not in allowed_statuses:
            found.append("status_allowed")
        if str(payload.get("currency", "")).strip().upper() not in allowed_currencies:
            found.append("currency_allowed")
        return found

    return _evaluate("orders", rows, checks)


def evaluate_customers(rows: Sequence[dict]) -> CheckOutcome:
    def checks(row: dict, key_counts: Counter) -> list[str]:
        payload = row["payload"]
        found: list[str] = []
        if not row["record_key"]:
            found.append("customer_id_not_null")
        elif key_counts[row["record_key"]] > 1:
            found.append("customer_id_unique_in_batch")
        email = str(payload.get("email", "")).strip()
        local, _, domain = email.partition("@")
        if not (local and domain and "." in domain):
            found.append("email_format")
        return found

    return _evaluate("customers", rows, checks)


def _load_raw(hook, table: str, snapshot_ts: datetime) -> list[dict]:
    records = hook.get_records(
        f"select source_row_number, record_key, payload, row_hash from {table} "
        "where snapshot_ts = %s order by source_row_number",
        parameters=(snapshot_ts,),
    )
    return [
        {
            "source_row_number": row[0],
            "record_key": row[1],
            "payload": row[2],
            "row_hash": row[3],
        }
        for row in records
    ]


def _publish(entity: str, batch: dict, rows: Sequence[dict], outcome: CheckOutcome) -> None:
    """Идемпотентно записать пакет: карантин + clean-слой."""
    target = TARGETS[entity]
    severity = {rule.name: rule.severity for rule in RULES_BY_ENTITY[entity]}
    snapshot_ts = _as_ts(batch["snapshot_ts"])
    hook = get_hook()  # отдельное подключение на публикацию
    quarantine_rows = [
        (
            snapshot_ts,
            batch["batch_id"],
            rows[index]["record_key"],
            rule_name,
            severity[rule_name],
            Json(rows[index]["payload"]),
        )
        for index, rules in outcome.violations.items()
        for rule_name in rules
    ]
    clean_rows = [
        (
            snapshot_ts,
            batch["batch_id"],
            rows[index]["source_row_number"],
            rows[index]["record_key"],
            Json(rows[index]["payload"]),
            rows[index]["row_hash"],
        )
        for index in range(len(rows))
        if index not in outcome.violations
    ]

    # при критическом нарушении пакет целиком не публикуется в clean-слой:
    # иначе часть отклонённого пакета попадёт в DDS следующим успешным запуском
    if outcome.critical_rules:
        log.warning(
            "%s: пакет %s отклонён (%s), clean-слой не обновляется",
            entity,
            batch["batch_id"],
            ", ".join(outcome.critical_rules),
        )
        clean_rows = []

    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            # повторная обработка пакета не должна накапливать строки
            cursor.execute(f"delete from {target['quarantine']} where snapshot_ts = %s", (snapshot_ts,))
            cursor.execute(f"delete from {target['clean']} where snapshot_ts = %s", (snapshot_ts,))
            if quarantine_rows:
                execute_values(
                    cursor,
                    f"insert into {target['quarantine']} "
                    "(snapshot_ts, batch_id, record_key, rule_name, severity, payload) values %s",
                    quarantine_rows,
                )
            if clean_rows:
                execute_values(
                    cursor,
                    f"insert into {target['clean']} "
                    "(snapshot_ts, batch_id, source_row_number, record_key, payload, row_hash) values %s",
                    clean_rows,
                )
        conn.commit()
    finally:
        conn.close()

    log.info(
        "%s: всего=%s, clean=%s, карантин=%s, сработавшие правила=%s",
        entity,
        outcome.total,
        len(clean_rows),
        outcome.quarantined,
        dict(outcome.rule_hits),
    )


def run_quality_gate(batch: dict) -> dict:
    """Две проверки (заказы и клиенты) + запись clean/карантина + отчёт."""
    hook = get_hook()
    snapshot_ts = _as_ts(batch["snapshot_ts"])

    allowed_statuses = {row[0] for row in hook.get_records("select code from ctl.ref_order_status")}
    allowed_currencies = {row[0] for row in hook.get_records("select code from ctl.ref_currency")}

    raw = {
        "orders": _load_raw(hook, TARGETS["orders"]["raw"], snapshot_ts),
        "customers": _load_raw(hook, TARGETS["customers"]["raw"], snapshot_ts),
    }
    outcomes = {
        "orders": evaluate_orders(raw["orders"], allowed_statuses, allowed_currencies),
        "customers": evaluate_customers(raw["customers"]),
    }
    for entity, outcome in outcomes.items():
        _publish(entity, batch, raw[entity], outcome)

    report = {
        "batch_id": batch["batch_id"],
        "snapshot_ts": batch["snapshot_ts"],
        "orders": outcomes["orders"].as_dict(),
        "customers": outcomes["customers"].as_dict(),
    }

    critical = outcomes["orders"].critical_rules + outcomes["customers"].critical_rules
    if critical:
        raise AirflowException(
            "Проверки качества не пройдены, пакет не опубликован в DDS. "
            f"Критические правила: {sorted(set(critical))}. Отчёт: {json.dumps(report, ensure_ascii=False)}"
        )
    return report
