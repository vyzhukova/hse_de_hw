"""Генератор снимков источника (mock orders API).

Источник эмулирует постраничный REST API интернет-магазина: раз в сутки
доступен *полный текущий срез* справочника клиентов и заказов на момент
`snapshot_ts`. Пайплайн забирает срез постранично и выделяет изменения
сравнением ключей и хешей (см. README, раздел «Способ загрузки»).

Скрипт детерминирован (фиксированный seed), поэтому снимки в sample_data
воспроизводятся побайтово.

Запуск:
    python src/generate_data.py
"""

from __future__ import annotations

import itertools
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

SNAPSHOT_DIR = Path(__file__).resolve().parents[1] / "sample_data" / "snapshots"

BASE_TS = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)
PAGE_SIZE = 50
SEED = 20240601

CITIES = [
    "Москва",
    "Санкт-Петербург",
    "Казань",
    "Новосибирск",
    "Екатеринбург",
    "Нижний Новгород",
]
STATUSES = ["NEW", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
CURRENCIES = ["RUB", "RUB", "RUB", "RUB", "USD", "EUR"]


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat()


def _seed_customers(rng: random.Random, count: int) -> dict[str, dict]:
    customers: dict[str, dict] = {}
    for idx in range(1, count + 1):
        customer_id = f"C{idx:04d}"
        customers[customer_id] = {
            "customer_id": customer_id,
            "full_name": f"Customer {idx:03d}",
            "email": f"customer{idx:03d}@example.com",
            "city": rng.choice(CITIES),
            "updated_at": _iso(BASE_TS - timedelta(days=rng.randint(30, 400))),
        }
    return customers


def _seed_orders(
    rng: random.Random,
    customers: dict[str, dict],
    counter: itertools.count,
    count: int,
    snapshot_ts: datetime,
) -> dict[str, dict]:
    orders: dict[str, dict] = {}
    customer_ids = sorted(customers)
    for _ in range(count):
        order_id = f"ORD-{next(counter)}"
        order_date = snapshot_ts - timedelta(
            days=rng.randint(0, 45), hours=rng.randint(1, 23), minutes=rng.randint(0, 59)
        )
        updated_at = min(
            snapshot_ts - timedelta(minutes=rng.randint(5, 600)),
            order_date + timedelta(hours=rng.randint(1, 48)),
        )
        orders[order_id] = {
            "order_id": order_id,
            "customer_id": rng.choice(customer_ids),
            "order_date": _iso(order_date),
            "status": rng.choice(STATUSES),
            "amount": round(rng.uniform(150, 45_000), 2),
            "currency": rng.choice(CURRENCIES),
            "updated_at": _iso(updated_at),
            "is_deleted": False,
        }
    return orders


def _snapshot(snapshot_ts: datetime, customers: dict, orders: dict) -> dict:
    return {
        "source": "mock-orders-api",
        "snapshot_ts": _iso(snapshot_ts),
        "page_size": PAGE_SIZE,
        "customers": [customers[key] for key in sorted(customers)],
        "orders": [orders[key] for key in sorted(orders)],
    }


def _dump(name: str, payload: dict) -> None:
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    path = SNAPSHOT_DIR / name
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        f"{path.name}: customers={len(payload['customers'])}, "
        f"orders={len(payload['orders'])}, snapshot_ts={payload['snapshot_ts']}"
    )


def build() -> None:
    rng = random.Random(SEED)
    counter = itertools.count(100001)

    ts1 = BASE_TS
    customers = _seed_customers(rng, 60)
    orders = _seed_orders(rng, customers, counter, 200, ts1)
    _dump("snapshot_2024-06-01.json", _snapshot(ts1, customers, orders))

    # --- пакет 2: два новых клиента, два изменения, новые и изменённые заказы
    ts2 = ts1 + timedelta(days=1)
    for idx in (61, 62):
        customer_id = f"C{idx:04d}"
        customers[customer_id] = {
            "customer_id": customer_id,
            "full_name": f"Customer {idx:03d}",
            "email": f"customer{idx:03d}@example.com",
            "city": rng.choice(CITIES),
            "updated_at": _iso(ts2 - timedelta(hours=rng.randint(1, 12))),
        }
    customers["C0003"]["city"] = "Владивосток"
    customers["C0003"]["updated_at"] = _iso(ts2 - timedelta(hours=6))
    customers["C0011"]["email"] = "c0011.new@example.com"
    customers["C0011"]["updated_at"] = _iso(ts2 - timedelta(hours=4))

    orders.update(_seed_orders(rng, customers, counter, 18, ts2))
    for order_id in sorted(orders)[:5]:
        if orders[order_id]["status"] in {"NEW", "PAID"}:
            orders[order_id]["status"] = "SHIPPED"
            orders[order_id]["updated_at"] = _iso(ts2 - timedelta(hours=3))

    # «опоздавшие» записи: источник присылает более старую версию строки.
    # DDS обязан проигнорировать такую версию (updated_at меньше сохранённого).
    late_ids = [oid for oid in sorted(orders) if oid.startswith("ORD-1000")]
    for order_id in late_ids[:2]:
        previous_updated_at = datetime.fromisoformat(orders[order_id]["updated_at"])
        orders[order_id]["amount"] = round(orders[order_id]["amount"] * 0.5, 2)
        orders[order_id]["updated_at"] = _iso(previous_updated_at - timedelta(hours=2))

    # мягкий дефект: статус вне справочника -> карантин, пакет продолжается
    soft_order_id = f"ORD-{next(counter)}"
    orders[soft_order_id] = {
        "order_id": soft_order_id,
        "customer_id": "C0002",
        "order_date": _iso(ts2 - timedelta(hours=10)),
        "status": "PENDING_REVIEW",
        "amount": 1_990.00,
        "currency": "RUB",
        "updated_at": _iso(ts2 - timedelta(hours=9)),
        "is_deleted": False,
    }
    _dump("snapshot_2024-06-02.json", _snapshot(ts2, customers, orders))

    # --- пакет 3: новый клиент, изменение e-mail, мягкий дефект e-mail,
    #     новые заказы, смена статусов и одно логическое удаление заказа
    ts3 = ts2 + timedelta(days=1)
    customer_id = "C0063"
    customers[customer_id] = {
        "customer_id": customer_id,
        "full_name": "Customer 063",
        "email": "customer063@example.com",
        "city": "Самара",
        "updated_at": _iso(ts3 - timedelta(hours=11)),
    }
    customers["C0005"]["email"] = "c0005.new@example.com"
    customers["C0005"]["updated_at"] = _iso(ts3 - timedelta(hours=7))
    customers["C0007"]["email"] = "invalid-email"
    customers["C0007"]["updated_at"] = _iso(ts3 - timedelta(hours=5))

    orders.update(_seed_orders(rng, customers, counter, 15, ts3))
    for order_id in sorted(orders)[10:13]:
        orders[order_id]["status"] = "DELIVERED"
        orders[order_id]["updated_at"] = _iso(ts3 - timedelta(hours=2))

    # «удаление» в источнике: заказ не исчезает из среза, а помечается is_deleted
    deleted_order_id = sorted(orders)[20]
    orders[deleted_order_id]["is_deleted"] = True
    orders[deleted_order_id]["status"] = "CANCELLED"
    orders[deleted_order_id]["updated_at"] = _iso(ts3 - timedelta(hours=1))

    # мягкий дефект из пакета 2 исправлен источником
    orders[soft_order_id]["status"] = "PAID"
    orders[soft_order_id]["updated_at"] = _iso(ts3 - timedelta(minutes=30))
    _dump("snapshot_2024-06-03.json", _snapshot(ts3, customers, orders))

    # --- пакет 4 (намеренно битый): дубль ключа, пустой customer_id,
    #     отрицательная сумма. Нужен для демонстрации проверок качества.
    ts4 = ts3 + timedelta(days=1)
    broken = {key: dict(value) for key, value in orders.items()}
    broken.update(_seed_orders(rng, customers, counter, 4, ts4))

    duplicate_source = broken[sorted(broken)[30]]
    duplicate = dict(duplicate_source)
    duplicate["amount"] = round(duplicate["amount"] + 100, 2)
    duplicate["updated_at"] = _iso(ts4 - timedelta(hours=2))
    duplicate_id = duplicate["order_id"]
    broken[f"{duplicate_id}-DUP"] = duplicate  # одинаковый order_id внутри пакета

    null_customer_id = f"ORD-{next(counter)}"
    broken[null_customer_id] = {
        "order_id": null_customer_id,
        "customer_id": None,
        "order_date": _iso(ts4 - timedelta(hours=8)),
        "status": "NEW",
        "amount": 3_200.00,
        "currency": "RUB",
        "updated_at": _iso(ts4 - timedelta(hours=7)),
        "is_deleted": False,
    }
    negative_amount_id = f"ORD-{next(counter)}"
    broken[negative_amount_id] = {
        "order_id": negative_amount_id,
        "customer_id": "C0001",
        "order_date": _iso(ts4 - timedelta(hours=6)),
        "status": "NEW",
        "amount": -50.00,
        "currency": "RUB",
        "updated_at": _iso(ts4 - timedelta(hours=5)),
        "is_deleted": False,
    }
    _dump("snapshot_2024-06-04_bad.json", _snapshot(ts4, customers, broken))

    # --- тот же пакет после исправления источника: только легитимные заказы
    fixed = {key: dict(value) for key, value in orders.items()}
    fixed_rng = random.Random(SEED + 1)
    fixed.update(_seed_orders(fixed_rng, customers, counter, 5, ts4))
    _dump("snapshot_2024-06-04_fixed.json", _snapshot(ts4, customers, fixed))


if __name__ == "__main__":
    build()
