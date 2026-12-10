#!/usr/bin/env python3
"""Сгенерировать .env со случайными паролями и ключом Fernet.

    python scripts/gen_env.py            # создать .env
    python scripts/gen_env.py --force    # перезаписать существующий .env
"""

from __future__ import annotations

import argparse
import base64
import os
import secrets
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = REPO_ROOT / ".env"

TEMPLATE = """\
# Сгенерировано scripts/gen_env.py. Файл в git не попадает.
AIRFLOW_DB_PASSWORD={airflow_db_password}
DWH_PASSWORD={dwh_password}
AIRFLOW_FERNET_KEY={fernet_key}
AIRFLOW_ADMIN_USER={admin_user}
AIRFLOW_ADMIN_PASSWORD={admin_password}
AIRFLOW_ADMIN_EMAIL={admin_email}
AIRFLOW_UID=50000
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="перезаписать существующий .env")
    args = parser.parse_args()

    if ENV_PATH.exists() and not args.force:
        print(f"{ENV_PATH} уже существует. Используйте --force, чтобы перезаписать.")
        return 1

    ENV_PATH.write_text(
        TEMPLATE.format(
            airflow_db_password=secrets.token_urlsafe(18),
            dwh_password=secrets.token_urlsafe(18),
            fernet_key=base64.urlsafe_b64encode(os.urandom(32)).decode(),
            admin_user="admin",
            admin_password=secrets.token_urlsafe(12),
            admin_email="admin@example.com",
        ),
        encoding="utf-8",
    )
    print(f"Создан {ENV_PATH}. Пароль администратора Airflow — в AIRFLOW_ADMIN_PASSWORD.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
