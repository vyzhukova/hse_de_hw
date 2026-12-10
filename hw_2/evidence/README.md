# Evidence — доказательства запусков

Каталог заполняется автоматически скриптом `scripts/demo.py` (после `docker compose up -d`).
Удалять из репозитория не нужно: это и есть подтверждения для сдачи.

## Что появится

```text
evidence/
  summary.csv                  # по строке на каждый запуск: состояние, watermark, счётчики, дубли, SCD2, карантин
  demo_run.log                 # консольный вывод всех запусков
  final_state_report.txt       # итоговый срез всех слоёв
  runs/
    01_batch1/
      summary.json             # dag_run_id, conf, состояние, задачи, номера попыток
      <task_id>.log            # логи каждой задачи
      state_report.txt         # срез слоёв сразу после запуска
    02_batch2/
    03_batch2_rerun/
    04_batch3/
    05_batch4_bad/
    06_batch4_fixed/
```

## Что показывает сценарий

| Шаг | Проверяемый критерий |
|---|---|
| 01 `batch1` | первая загрузка: STG.raw -> clean -> DDS -> SCD2 |
| 02 `batch2` | инкремент: новые и изменённые строки (22 заказа, 4 клиента) |
| 03 `batch2_rerun` | повторный запуск на тех же данных: `dds_orders` не меняется, дублей 0 |
| 04 `batch3` | ещё один пакет: мягкий дефект уходит в карантин, `dbt_test` PASS |
| 05 `batch4_bad` | намеренное нарушение: `validate_batch` FAILED, пакет не попал в DDS |
| 06 `batch4_fixed` | повторная обработка того же `snapshot_ts` после исправления |

## Что добрать скриншотами (UI http://localhost:8080)

1. Graph DAG `dwh_orders_pipeline` — все задачи `success` (после шага 04).
2. Grid — два запуска с `snapshot_ts = 2024-06-02` подряд.
3. Лог `validate_batch` шага 05 — `AirflowException` с критическими правилами.
4. Лог `dbt_run_dds` шага 03 — повтор не обновил ни одной строки.
5. `runs/05_batch4_bad/state_report.txt` — 4 записи в карантине, DDS не изменился.

Скриншоты положите в `evidence/screenshots/` (например `01_graph.png`, `02_grid.png`,
`03_quality_failed.png`, `04_rerun_no_changes.png`).
