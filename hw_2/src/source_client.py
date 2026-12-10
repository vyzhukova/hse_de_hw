"""Клиент источника: эмуляция постраничного REST API снимков.

В учебном стенде данные лежат файлами в `sample_data/snapshots`. Клиент
повторяет контракт реального API:

    GET /orders?snapshot_ts=2024-06-02T12:00:00Z&page=2   -> {"items": [...], "page": 2}
    GET /customers?snapshot_ts=2024-06-02T12:00:00Z&page=1

Если появится настоящий HTTP-источник, достаточно заменить `_read_snapshot`
на HTTP-вызов: остальной пайплайн (извлечение, слои, проверки) не меняется.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Sequence

EXCLUDED_SUFFIXES = ("_bad", "_fixed")


@dataclass(frozen=True)
class SnapshotFile:
    """Один снимок источника: файл + его `snapshot_ts`."""

    path: Path
    snapshot_ts: datetime
    payload: dict

    @property
    def customers(self) -> Sequence[dict]:
        return self.payload.get("customers", [])

    @property
    def orders(self) -> Sequence[dict]:
        return self.payload.get("orders", [])


@dataclass(frozen=True)
class SourcePage:
    """Страница ответа источника."""

    entity: str
    page: int
    rows: Sequence[dict]
    snapshot_ts: datetime


def _parse_ts(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class SnapshotSource:
    """Доступ к снимкам источника."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    # --- каталог снимков -------------------------------------------------
    def _read(self, path: Path) -> SnapshotFile:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return SnapshotFile(path=path, snapshot_ts=_parse_ts(payload["snapshot_ts"]), payload=payload)

    def _all(self) -> list[SnapshotFile]:
        if not self.directory.exists():
            raise FileNotFoundError(f"каталог снимков не найден: {self.directory}")
        return [self._read(path) for path in sorted(self.directory.glob("snapshot_*.json"))]

    def available(self, include_special: bool = False) -> list[SnapshotFile]:
        return [
            snapshot
            for snapshot in self._all()
            if include_special or not snapshot.path.stem.endswith(EXCLUDED_SUFFIXES)
        ]

    def resolve(self, snapshot_ts: datetime, file_name: str | None = None) -> SnapshotFile:
        """Найти снимок по времени (и, при необходимости, по имени файла)."""
        if file_name:
            path = self.directory / file_name
            if not path.exists():
                raise FileNotFoundError(f"файл источника не найден: {path}")
            snapshot = self._read(path)
            if snapshot.snapshot_ts != snapshot_ts:
                raise ValueError(
                    f"snapshot_ts файла {file_name} = {snapshot.snapshot_ts}, "
                    f"а в запуске указан {snapshot_ts}"
                )
            return snapshot

        candidates = [item for item in self.available() if item.snapshot_ts == snapshot_ts]
        if not candidates:
            raise FileNotFoundError(f"нет снимка источника на {snapshot_ts:%Y-%m-%dT%H:%M:%S%z}")
        return candidates[0]

    def next_after(self, watermark: datetime) -> SnapshotFile | None:
        """Следующий пакет строго позже watermark (для планового запуска)."""
        upcoming = [item for item in self.available() if item.snapshot_ts > watermark]
        return min(upcoming, key=lambda item: item.snapshot_ts) if upcoming else None

    # --- выгрузка --------------------------------------------------------
    def iter_pages(
        self,
        snapshot_ts: datetime,
        file_name: str | None = None,
        page_size: int = 50,
    ) -> Iterator[SourcePage]:
        """Постранично отдать снимок: сначала клиенты, потом заказы."""
        snapshot = self.resolve(snapshot_ts, file_name)
        for entity, rows in (("customers", snapshot.customers), ("orders", snapshot.orders)):
            for offset in range(0, len(rows), page_size):
                yield SourcePage(
                    entity=entity,
                    page=offset // page_size + 1,
                    rows=rows[offset : offset + page_size],
                    snapshot_ts=snapshot.snapshot_ts,
                )
