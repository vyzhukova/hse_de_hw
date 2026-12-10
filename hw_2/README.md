# ДЗ2. Хранилище и оркестрация пайплайна заказов в Apache Airflow

Учебный проект: пайплайн заказов интернет-магазина в Apache Airflow с двумя слоями
хранилища (STG -> DDS), инкрементальной загрузкой, SCD2-историей клиентов на dbt,
проверками качества данных и повторяемым запуском.

- **Основная часть:** DAG, слои, перенос данных, инкремент, повторный запуск,
  воспроизводимость, проверки качества.
- **Дополнительно:** SCD2 (dbt snapshot) и dbt-модели с зависимостями и запуском из DAG.

Репозиторий курса: `hw-1/` — первое ДЗ, `hw_2/` — это решение (ДЗ2).

---

## 1. Связь с ДЗ1 и обоснование замены

**ДЗ1:** <https://github.com/vyzhukova/hse_de_hw/tree/main/hw-1> — ETL-пайплайн
`DummyJSON /products → PostgreSQL` в Jupyter Notebook (pandas + requests + psycopg2),
схема `etl`, таблица `etl.products` (9 полей + `loaded_at`), загрузка 194 товаров
через `INSERT ... ON CONFLICT (id) DO UPDATE`, проверка количества и уникальности.
В разделе «Что дальше» ДЗ1 сам сформулировал следующие шаги: оркестрация в Airflow
и инкрементальная загрузка. ДЗ2 закрывает именно эти пункты.

Что сохранено и что изменено:

| В ДЗ1 | В ДЗ2 | Почему |
|---|---|---|
| DummyJSON `/products`: статичный каталог из 194 товаров, без `updated_at`, без удалений и без истории версий | версионированные снимки заказов (`sample_data/snapshots`, эмуляция постраничного API) | на статичном каталоге невозможно честно показать инкремент, опоздавшие записи, удаления и SCD2 — а это ключевые критерии ДЗ2. Плюс снимки фиксированы в git: прогон воспроизводим без сети |
| Jupyter Notebook + pandas, один скрипт | Airflow DAG (TaskFlow + BashOperator) и dbt-модели | цель ДЗ2 — декомпозиция, зависимости, повторные попытки и слои |
| одна таблица `etl.products`, `ON CONFLICT DO UPDATE` | `STG.raw` / `STG.clean` / карантин + `DDS` + SCD2, incremental merge по ключу и хешу `row_hash` | нужны слои, инкрементальная загрузка и проверки качества |
| Docker Compose с одним PostgreSQL | Airflow (LocalExecutor) + два PostgreSQL + bootstrap | нужен планировщик и отдельная БД хранилища |

Стек остаётся родственным ДЗ1: PostgreSQL, Docker Compose, psycopg2, Python.
Данные полностью синтетические (`Customer 001`, `ORD-100001`, `@example.com`),
персональных данных и секретов в репозитории нет.

---

## 2. Задача и источник

**Задача:** раз в сутки забирать срез заказов и клиентов интернет-магазина,
складывать сырые данные в STG, обновлять актуальное состояние в DDS, вести
SCD2-историю клиентов и не пропускать в DDS некорректные записи.

**Источник** — эмуляция постраничного REST API (клиент `src/source_client.py`):

```
GET /customers?snapshot_ts=2024-06-02T12:00:00Z&page=1
GET /orders?snapshot_ts=2024-06-02T12:00:00Z&page=1
```

Каждый снимок — **полный текущий срез** на момент `snapshot_ts` (так работают многие
корпоративные API: отдают состояние целиком, постранично). В учебном стенде снимки
лежат файлами в `sample_data/snapshots/` и генерируются детерминированно:

```bash
python src/generate_data.py     # пересоздаст sample_data/snapshots (seed фиксирован)
```

| Файл | snapshot_ts | Клиенты | Заказы | Что демонстрирует |
|---|---|---:|---:|---|
| `snapshot_2024-06-01.json` | 2024-06-01 12:00 | 60 | 200 | первая загрузка |
| `snapshot_2024-06-02.json` | 2024-06-02 12:00 | 62 | 219 | новые строки, изменения статусов, 2 «опоздавшие» записи, 1 мягкий дефект статуса |
| `snapshot_2024-06-03.json` | 2024-06-03 12:00 | 63 | 234 | новые заказы, изменение e-mail, логическое удаление заказа, мягкий дефект e-mail |
| `snapshot_2024-06-04_bad.json` | 2024-06-04 12:00 | 63 | 241 | **намеренное нарушение**: дубль ключа, пустой `customer_id`, отрицательная сумма |
| `snapshot_2024-06-04_fixed.json` | 2024-06-04 12:00 | 63 | 239 | тот же пакет после «исправления источника» |

Снимки фиксированы в git, поэтому прогон воспроизводится без сети и без доступа к API.

---

## 3. Схема движения данных

```mermaid
flowchart LR
    SRC["Источник<br/>snapshot_ts + paging"] -->|extract_snapshot<br/>постранично| RAW["STG.raw<br/>raw_orders / raw_customers<br/>jsonb, append-only"]
    RAW -->|validate_batch<br/>правила critical/soft| CLEAN["STG.clean<br/>raw_orders_clean / raw_customers_clean"]
    RAW -->|validate_batch| Q["Карантин<br/>quarantine_orders / quarantine_customers"]
    CLEAN -->|dbt: stg_orders / stg_customers<br/>типизация + дедупликация| STG["STG view<br/>последняя версия строки"]
    STG -->|dbt: dds_orders / dds_customers<br/>incremental merge по хешу| DDS["DDS<br/>актуальное состояние"]
    DDS -->|dbt snapshot| HIST["DDS.customers_history<br/>SCD2"]
    HIST -->|dbt: dds_customer_scd2| VIEW["DDS view<br/>valid_from/valid_to/is_current"]
    DDS -->|dbt test| GATE["Проверки контракта"]
    CLEAN -->|log_layer_counts<br/>advance_watermark| WM["ctl.watermark<br/>прогресс загрузки"]
```

Та же схема в терминах задач Airflow:

```
resolve_batch -> extract_snapshot -> validate_batch -> dbt_run_staging -> dbt_run_dds
   -> dbt_snapshot_customers -> dbt_run_scd2_view -> dbt_test -> log_layer_counts
   -> advance_watermark
```

---

## 4. Проектирование слоёв

### 4.1 STG — исходный слой (схема `stg`)

Назначение: сохранить данные источника «как есть», с отметкой пакета, и отделить
валидированные строки от мусора. Гранулярность — **строка пакета**.

| Таблица | Поля (тип) | Ключ | Обновление |
|---|---|---|---|
| `stg.raw_orders` | `snapshot_ts timestamptz`, `source_row_number int`, `batch_id text`, `record_key text` (order_id), `payload jsonb`, `row_hash text`, `ingested_at timestamptz` | PK `(snapshot_ts, source_row_number)`; индекс `record_key` | append-only: пакет добавляется целиком; повторная загрузка пакета перезаписывает его (`delete` + `insert` в одной задаче) |
| `stg.raw_customers` | то же для клиентов | PK `(snapshot_ts, source_row_number)` | то же |
| `stg.raw_orders_clean` | `snapshot_ts`, `source_row_number`, `batch_id`, `record_key`, `payload jsonb`, `row_hash`, `validated_at` | PK `(snapshot_ts, record_key)` | перезаписывается по пакету при каждой (пере)обработке |
| `stg.raw_customers_clean` | то же | PK `(snapshot_ts, record_key)` | то же |
| `stg.quarantine_orders` | `quarantine_id bigserial`, `snapshot_ts`, `batch_id`, `record_key`, `rule_name`, `severity`, `payload jsonb`, `quarantined_at` | PK `quarantine_id` | по строке на каждое нарушенное правило; пакет перезаписывается |
| `stg.quarantine_customers` | то же | PK `quarantine_id` | то же |

Особенности:

* `payload` хранится в `jsonb` без потерь: если правило изменится, данные можно
  переразобрать, не обращаясь к источнику.
* `row_hash = md5(canonical json)` — технический хеш строки источника, используется
  для идемпотентности и сравнения версий.
* `record_key` в `raw_*` допускает `NULL`: битые строки должны доехать до проверок,
  а не упасть на ограничении.

### 4.2 STG-представления (dbt, схема `stg`)

| Модель | Материализация | Гранулярность | Назначение |
|---|---|---|---|
| `stg.stg_orders` | view | 1 строка на `order_id` | типизация (cast), нормализация (`upper/trim`), выбор актуальной версии: `row_number() over (partition by order_id order by updated_at desc, snapshot_ts desc)` |
| `stg.stg_customers` | view | 1 строка на `customer_id` | то же для клиентов |

Именно здесь реализована обработка **опоздавших записей**: версия с меньшим
`updated_at` никогда не вытесняет более свежую (см. п. 6.3).

### 4.3 DDS — очищенный/типизированный слой (схема `dds`)

Назначение: актуальное состояние сущностей для аналитики, без дублей.
Гранулярность — **одна строка на бизнес-ключ**.

| Таблица | Поля (тип) | Ключ | Обновление |
|---|---|---|---|
| `dds.dds_orders` | `order_id text`, `customer_id text`, `order_date timestamptz`, `status text`, `amount numeric(14,2)`, `currency text`, `updated_at timestamptz`, `is_deleted boolean`, `row_hash text`, `last_snapshot_ts timestamptz`, `loaded_at timestamptz` | PK/уникальный `order_id` (dbt `unique_key`) | инкрементально: `delete+insert` только для новых/изменённых строк (фильтр `not exists` по `row_hash`) |
| `dds.dds_customers` | `customer_id`, `full_name`, `email`, `city`, `updated_at`, `row_hash`, `last_snapshot_ts`, `loaded_at` | `customer_id` | так же |
| `dds.customers_history` | `customer_id`, `full_name`, `email`, `city`, `updated_at`, `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to` | `dbt_scd_id` | dbt snapshot: закрывает прежнюю версию и добавляет новую при изменении атрибутов |
| `dds.dds_customer_scd2` | `customer_id`, `full_name`, `email`, `city`, `updated_at`, `valid_from`, `valid_to`, `is_current` | view | читает `customers_history`, добавляет признак актуальности |

Ограничения целостности: `dds_orders.customer_id` ссылается на `dds.dds_customers`
(проверяется dbt-тестом `relationships`), значения `status` — из справочника
`ctl.ref_order_status`, `currency` — из `ctl.ref_currency`.

Слой витрин (DM/mart) в этом задании не создаётся — он будет в ДЗ3.

---

## 5. DAG и декомпозиция

DAG: `dags/dwh_orders_pipeline.py`, `dag_id = dwh_orders_pipeline`, расписание
`None` (запуск вручную/из скрипта — так воспроизводимее для проверки), `max_active_runs=1`,
`retries=2` с экспоненциальной задержкой и `max_retry_delay=5m`.

| Задача | Тип | Что делает |
|---|---|---|
| `resolve_batch` | TaskFlow | читает `ctl.watermark`, выбирает пакет (`snapshot_ts` из параметров или следующий после watermark), формирует `batch_id` |
| `extract_snapshot` | TaskFlow | постранично выгружает источник, пишет `stg.raw_orders` / `stg.raw_customers` (jsonb + hash), возвращает статистику (страницы, строки) |
| `validate_batch` | TaskFlow | правила качества, публикация `stg.*_clean`, запись карантина; при `critical` — `AirflowException` |
| `dbt_run_staging` | BashOperator | `dbt run --select staging` (типизация и дедупликация) |
| `dbt_run_dds` | BashOperator | `dbt run --select dds` (инкрементальный merge) |
| `dbt_snapshot_customers` | BashOperator | `dbt snapshot` (SCD2 по клиентам) |
| `dbt_run_scd2_view` | BashOperator | `dbt run --select scd2` (view с `is_current`) |
| `dbt_test` | BashOperator | `dbt test` (уникальность, not null, допустимые значения, связи, инварианты SCD2) |
| `log_layer_counts` | TaskFlow | считает строки по слоям и дубли ключей — цифры попадают в лог задачи |
| `advance_watermark` | TaskFlow | сдвигает `ctl.watermark` только после успешных проверок |

Зависимости заданы явно (`extracted >> validated >> dbt_run_staging >> ... >> advance_watermark`),
получение данных и преобразования разнесены по разным задачам — один оператор
пайплайн не скрывает.

Параметры запуска (`dag_run.conf` / форма Trigger DAG w/ config):

| Параметр | Тип | Назначение |
|---|---|---|
| `snapshot_ts` | строка ISO 8601 или пусто | какой снимок обработать; пусто — следующий после watermark |
| `source_file` | строка или пусто | конкретный файл снимка (для `_bad` / `_fixed` пакетов) |
| `page_size` | int | размер страницы при выгрузке (по умолчанию 50) |

---

## 6. Способ загрузки: инкрементальная загрузка (2 балла)

### 6.1 Ключ, граница отбора, хранение прогресса

| Что | Где реализовано |
|---|---|
| **Ключ** | `order_id` (заказы), `customer_id` (клиенты) |
| **Граница отбора** | `snapshot_ts` пакета: обрабатывается один снимок за запуск; следующий пакет выбирается как минимальный `snapshot_ts > watermark` |
| **Хранение прогресса** | таблица `ctl.watermark` (`dataset = 'orders_snapshot'`, `last_snapshot_ts`, `last_batch_id`, `updated_at`); обновляется задачей `advance_watermark` только при успехе |
| **Применение изменений** | `dds.dds_orders` / `dds.dds_customers`: dbt incremental `delete+insert` с `unique_key` и фильтром `where not exists (... and t.row_hash = p.row_hash)` — в DDS попадают только новые или реально изменившиеся строки |
| **Дедупликация источника** | `stg.stg_orders` / `stg.stg_customers`: `row_number()` по ключу, актуальная версия по `updated_at` |
| **Идемпотентность пакета** | `stg.raw_*`, `stg.*_clean`, `stg.quarantine_*` перезаписываются по `snapshot_ts` (`delete` + `insert`) |

Инкремент реализован **в двух местах**: накопление пакетов в STG (append-only история
снимков) и инкрементальный merge в DDS по ключу и хешу. Полной перезаписи DDS нет.

### 6.2 Два разных пакета и повтор

Сценарий (полностью автоматизирован в `scripts/demo.py`, цифры — ожидаемые):

| Шаг | Пакет | DDS orders | DDS customers | SCD2 версии | Карантин заказов | Изменено в DDS |
|---|---|---:|---:|---:|---:|---:|
| 01 | 2024-06-01 | 200 | 60 | 60 | 0 | 200 (первичная) |
| 02 | 2024-06-02 | 218 | 62 | 64 | 1 | 22 заказа, 4 клиента |
| 03 | **повтор 2024-06-02** | **218** | **62** | **64** | 1 | **0** |
| 04 | 2024-06-03 | 234 | 63 | 66 | 1 | 20 заказов, 2 клиента |
| 05 | 2024-06-04 `_bad` | 234 (не изменился) | 63 | 66 | 5 | 0 (задача упала) |
| 06 | 2024-06-04 `_fixed` | 239 | 63 | 66 | 1 | 5 заказов |

Шаг 03 — это и есть «повтор одного из пакетов» из п. 4: DDS не получает ни одной
новой строки, SCD2 не создаёт новых версий, число строк остаётся 218/62/64.

### 6.3 Обновления, опоздавшие записи и удаления

* **Обновления.** Источник отдаёт полный срез, поэтому изменение видно как новая
  версия строки с более поздним `updated_at`. STG выбирает версию с максимальным
  `updated_at`, DDS обновляет строку только если изменился `row_hash`
  (сравнение ключей/хешей — допустимый способ выделения изменений по условию задания).
* **Опоздавшие записи.** В пакете `2024-06-02` две строки присланы с `updated_at`
  *старее* уже сохранённой версии (поздняя коррекция). Такие строки сохраняются в
  `stg.raw_*` (история не теряется), но проигрывают в `row_number()` и не попадают
  в DDS — более свежая версия не перетирается. Проверка: сумма этих двух заказов
  в `dds.dds_orders` остаётся прежней.
* **Удаления.** Заказы и клиенты в источнике не удаляются физически: удаление
  приходит как `is_deleted = true` (пакет `2024-06-03`, один заказ). Флаг
  протаскивается в `dds.dds_orders.is_deleted`, строка сохраняется для истории и
  отчётности. Для клиентов физических удалений нет, поэтому в SCD2 не требуется
  обработка hard delete (при необходимости включается `hard_deletes` в dbt snapshot).
* **Append-only источник.** Источник append-only не является: это срез состояния,
  поэтому используется сравнение ключей и хешей, а не «только новые строки».

---

## 7. Повторный запуск (идемпотентность)

Запускается тот же пакет с теми же параметрами:

```bash
# первый запуск
python scripts/trigger_run.py --snapshot-ts 2024-06-02T12:00:00+00:00 --label snapshot_2_run1
# повтор на тех же входных данных
python scripts/trigger_run.py --snapshot-ts 2024-06-02T12:00:00+00:00 --label snapshot_2_run2
```

Фиксированный вход: файл `sample_data/snapshots/snapshot_2024-06-02.json`,
`batch_id = orders_snapshot__20240602T120000Z`, `snapshot_ts = 2024-06-02T12:00:00+00:00`,
`page_size = 50`.

Проверки до/после (см. `evidence/summary.csv` и `evidence/runs/*/state_report.txt`):

| Показатель | До повтора (шаг 02) | После повтора (шаг 03) |
|---|---:|---:|
| `dds.dds_orders` | 218 | 218 |
| дубли `order_id` в DDS | 0 | 0 |
| `dds.dds_customers` | 62 | 62 |
| версий SCD2 | 64 | 64 |
| записей в DDS, изменённых повтором | — | 0 (`dbt_run_dds`: `DELETE 0` / `INSERT 0 0`) |
| watermark | 2024-06-02 | 2024-06-02 |

Почему дублей нет:

1. `stg.raw_*` перезаписываются по `snapshot_ts` (`delete` + `insert`), а не дописываются;
2. `stg.*_clean` и карантин перезаписываются так же;
3. `dds_*` — incremental `delete+insert` по `unique_key` и фильтр `row_hash`, поэтому
   повторный merge либо не находит изменений, либо заменяет строку, а не добавляет;
4. dbt snapshot не создаёт новую версию, если `updated_at` не изменился.

Дополнительно повтор подтверждается шагом 06: пакет `2024-06-04`, который до этого
упал на проверках, переобрабатывается и заменяет свои строки (в `stg.raw_orders`
остаётся 239 строк, а не 241 + 239).

---

## 8. Проверки качества данных

### 8.1 Правила на границе STG (`src/quality.py`)

| Правило | Сущность | Уровень | Что проверяет |
|---|---|---|---|
| `order_id_not_null` | заказы | critical | `order_id` заполнен |
| `order_id_unique_in_batch` | заказы | critical | нет дублей `order_id` внутри пакета |
| `customer_id_not_null` | заказы | critical | заказ ссылается на клиента |
| `amount_not_negative` | заказы | critical | сумма — число `>= 0` |
| `status_allowed` | заказы | soft | статус есть в `ctl.ref_order_status` |
| `currency_allowed` | заказы | soft | валюта есть в `ctl.ref_currency` |
| `customer_id_not_null` / `customer_id_unique_in_batch` | клиенты | critical | ключ клиента |
| `email_format` | клиенты | soft | e-mail содержит `@` и домен |

Поведение:

* **critical** — строка пишется в карантин, пакет **не публикуется** в `stg.*_clean`,
  задача `validate_batch` падает с `AirflowException` (DAG в состоянии `failed`),
  `advance_watermark` не выполняется — прогресс не теряется, пакет можно переобработать.
* **soft** — строка пишется в карантин, остальные строки пакета идут дальше.

Карантин: `stg.quarantine_orders`, `stg.quarantine_customers` — по строке на каждое
нарушенное правило (видно, сколько записей и по какому правилу отбраковано).

### 8.2 Контрактные проверки dbt (`dbt test`)

* `unique` и `not_null` по `order_id` / `customer_id`;
* `relationships`: `dds_orders.customer_id` -> `dds_customers.customer_id`;
* `accepted_values` для `status`;
* `not_null` для `amount`, `updated_at`, `email`, `valid_from`, `valid_to`, `is_current`;
* сингулярные тесты: `assert_order_amount_not_negative`,
  `assert_one_current_customer_version`, `assert_customer_versions_do_not_overlap`.

Проверки выполняются при каждом запуске DAG (`dbt_test`), критическое нарушение
роняет задачу.

### 8.3 Демонстрация: успех и намеренное нарушение

* **Успех:** шаги 01–04 сценария — `dbt_test` PASS, в логе `validate_batch`
  `карантин=0` (batch 1) и `карантин=1` по мягкому правилу `status_allowed` (batch 2).
* **Нарушение:** `snapshot_2024-06-04_bad.json` — 4 строки заказов с критическими
  нарушениями (`order_id_unique_in_batch` ×2, `customer_id_not_null`, `amount_not_negative`).
  Ожидаемый результат: `validate_batch` FAILED, DAG `failed`, в
  `stg.quarantine_orders` появляются 4 строки, `dds.dds_orders` остаётся 234
  (пакет не попал в DDS), watermark не сдвигается.
* **Восстановление:** тот же `snapshot_ts` с исправленным файлом — пакет
  переобрабатывается, карантин по этому пакету очищается, DDS доходит до 239 строк.

---

## 9. SCD2 по клиентам (дополнительно, dbt snapshot)

* Сущность: клиент, бизнес-ключ `customer_id`.
* История: `dds.customers_history` (dbt snapshot), представление `dds.dds_customer_scd2`
  с полями `valid_from`, `valid_to`, `is_current`.
* Границы истории задаёт `updated_at` из источника (`strategy='timestamp'`):
  новая версия получает `dbt_valid_from = updated_at`, прежняя — `dbt_valid_to = updated_at`
  новой версии. Время загрузки (`loaded_at`) историю не двигает — иначе повторный
  прогон создавал бы версии.
* Инварианты (проверяются dbt-тестами): не более одной актуальной версии на клиента,
  интервалы не пересекаются.
* Удаления: клиенты не удаляются физически, поэтому hard delete не обрабатывается
  (обоснование в п. 6.3).

Демонстрация (шаги 01–03):

| Клиент | Версия | Город | valid_from | valid_to | is_current |
|---|---|---|---|---|---|
| C0003 | 1 | Москва | 2023-07-08 12:00 | 2024-06-02 06:00 | false |
| C0003 | 2 | Владивосток | 2024-06-02 06:00 | — (9999-12-31) | true |

Повтор пакета `2024-06-02` (шаг 03) не создаёт третью версию: `updated_at` не изменился,
dbt snapshot видит только прежнюю запись.

---

## 10. dbt (дополнительно)

| Модель | Слой | Материализация | Зависимости |
|---|---|---|---|
| `stg_orders` | stg | view | `source('stg','raw_orders_clean')` |
| `stg_customers` | stg | view | `source('stg','raw_customers_clean')` |
| `dds_orders` | dds | incremental (`delete+insert`) | `ref('stg_orders')` |
| `dds_customers` | dds | incremental (`delete+insert`) | `ref('stg_customers')` |
| `dds_customer_scd2` | dds | view | `source('dds_snapshots','customers_history')` |
| `customers_history` | dds | snapshot | `ref('dds_customers')` |

Запуск из DAG: отдельные `BashOperator` на `dbt run --select staging`, `--select dds`,
`dbt snapshot`, `--select scd2`, `dbt test`. dbt установлен в отдельное окружение
`/opt/dbt-venv` внутри образа Airflow, чтобы не менять зависимости Airflow.

Версии зафиксированы: `dbt-core==1.11.17` и `dbt-postgres==1.11.0`. Пин обязателен:
`dbt-postgres` допускает `dbt-core>=1.8`, и без него pip ставит dbt 1.12+ (dbt-oss),
где postgres-адаптер ещё экспериментальный. Сборка образа проверяет версию
(`assert v.__version__.startswith('1.11.')`) и печатает `dbt --version`.

Выбор материализаций: staging — `view` (дешёвая типизация поверх накопленных пакетов),
DDS — `incremental delete+insert` (обновление только изменённых строк),
история — snapshot (SCD2).

---

## 11. Запуск

Требования: Docker Desktop / Docker Engine + Compose v2, свободный порт `8080`
(веб-интерфейс Airflow). PostgreSQL хранилища наружу не публикуется — к нему
подключаемся через `docker compose exec` (см. п. 11.1).

```bash
# 1. окружение: пароли и ключ Fernet
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env
#    или сгенерировать случайные секреты:
python scripts/gen_env.py

#    Linux/macOS: чтобы контейнеры писали в примонтированные каталоги, укажите свой UID
#    sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env

# 2. собрать образ (Airflow + dbt) и поднять стенд
docker compose up -d --build

# 3. дождаться, пока Airflow поднимется
docker compose ps
docker compose logs -f airflow-scheduler      # ждём "Scheduler started"

# 4. убедиться, что DAG доступен (и снять с паузы, если нужно)
docker compose exec -T airflow-scheduler airflow dags list
docker compose exec -T airflow-scheduler airflow dags unpause dwh_orders_pipeline

# 5. полный демонстрационный прогон (6 запусков + отчёты в evidence/)
python scripts/demo.py
```

Веб-интерфейс: <http://localhost:8080>, логин/пароль — `AIRFLOW_ADMIN_USER` /
`AIRFLOW_ADMIN_PASSWORD` из `.env`.

Ручной запуск одного пакета (в т.ч. из UI: **Trigger DAG w/ config**):

```bash
python scripts/trigger_run.py --snapshot-ts 2024-06-01T12:00:00+00:00 --label batch1
```

Остановка и полная очистка (включая данные хранилища):

```bash
docker compose down            # остановить
docker compose down -v         # остановить и удалить volume'ы (чистый старт)
```

### 11.1 Команды чтения каждого слоя

```bash
# прогресс загрузки
docker compose exec -T dwh-db psql -U dwh -d dwh -c "select * from ctl.watermark;"

# STG.raw: загруженные пакеты
docker compose exec -T dwh-db psql -U dwh -d dwh -c \
  "select snapshot_ts, batch_id, count(*) from stg.raw_orders group by 1,2 order by 1;"

# STG.clean
docker compose exec -T dwh-db psql -U dwh -d dwh -c \
  "select snapshot_ts, count(*) from stg.raw_orders_clean group by 1 order by 1;"

# карантин
docker compose exec -T dwh-db psql -U dwh -d dwh -c \
  "select rule_name, severity, count(*) from stg.quarantine_orders group by 1,2 order by 1;"

# DDS
docker compose exec -T dwh-db psql -U dwh -d dwh -c \
  "select count(*) as rows, count(distinct order_id) as keys from dds.dds_orders;"

# SCD2
docker compose exec -T dwh-db psql -U dwh -d dwh -c \
  "select * from dds.dds_customer_scd2 where customer_id = 'C0003' order by valid_from;"

# полный отчёт по всем слоям (используется в evidence)
docker compose exec -T dwh-db psql -U dwh -d dwh -f /sql/verify/state_report.sql
```

---

## 12. Evidence

| Файл | Что внутри |
|---|---|
| `evidence/summary.csv` | по строке на каждый запуск: состояние DAG, watermark, число строк по слоям, дубли ключа, версии SCD2, карантин |
| `evidence/runs/<label>/summary.json` | `dag_run_id`, conf, состояние, список задач, номера попыток |
| `evidence/runs/<label>/<task_id>.log` | логи задач (в т.ч. `validate_batch` с отчётом правил, `dbt_run_dds` с числом обновлённых строк, `dbt_test` с PASS) |
| `evidence/runs/<label>/state_report.txt` | срез всех слоёв сразу после запуска |
| `evidence/demo_run.log` | консольный вывод всех запусков |
| `evidence/final_state_report.txt` | итоговое состояние после сценария |

Скриншоты для сдачи (снимаются в UI после `python scripts/demo.py`):

1. **Graph** DAG `dwh_orders_pipeline` — все задачи `success`.
2. **Grid** — два запуска `snapshot_2` подряд (`02_batch2`, `03_batch2_rerun`).
3. Лог `validate_batch` шага 05 — `AirflowException` и список критических правил.
4. Лог `dbt_run_dds` шага 03 — `0` обновлённых строк при повторе.
5. `state_report.txt` шага 05 — 4 строки в карантине, DDS не изменился.

---

## 13. Структура репозитория

```text
hw_2/
  README.md
  .env.example            # безопасный шаблон окружения (без реальных секретов)
  .gitignore
  .dockerignore
  docker-compose.yml      # Airflow (LocalExecutor) + 2 PostgreSQL + bootstrap
  Dockerfile              # Airflow 2.9.3 + отдельный venv с dbt
  requirements.txt        # dbt-core 1.11.17 + dbt-postgres 1.11.0 (ставятся в /opt/dbt-venv)
  dags/
    dwh_orders_pipeline.py
  src/
    config.py             # настройки из окружения
    source_client.py      # клиент источника (эмуляция постраничного API)
    db.py                 # PostgresHook, вставка пачек, хеш записи
    quality.py            # правила качества, clean-слой, карантин
    generate_data.py      # детерминированный генератор снимков
  sql/
    bootstrap/            # схемы, таблицы, справочники, watermark
    verify/               # отчёты для evidence
  dbt/
    dbt_project.yml
    profiles.yml          # подключение через переменные окружения
    models/staging/       # stg_orders, stg_customers
    models/dds/           # dds_orders, dds_customers + тесты
    models/scd2/          # dds_customer_scd2
    snapshots/            # customers_history (SCD2)
    tests/                # сингулярные проверки
  sample_data/snapshots/  # фиксированные снимки источника
  scripts/
    gen_env.py            # генерация .env со случайными секретами
    trigger_run.py        # запуск DAG через REST API + сбор логов
    demo.py               # полный сценарий с evidence
  evidence/               # создаётся прогоном demo.py
```

---

## 14. Если что-то пошло не так

| Симптом | Причина / решение |
|---|---|
| `required variable DWH_PASSWORD is missing a value: set DWH_PASSWORD in .env` | не создан `.env`: `cp .env.example .env` (или `python scripts/gen_env.py`) |
| DAG в состоянии `import error` | `docker compose exec -T airflow-scheduler airflow dags list-import-errors`; чаще всего не поднялся `PYTHONPATH` или не собрался образ |
| `failed to solve: image "hw2-airflow:2.9.3": already exists` | старая версия `docker-compose.yml`, где `build` был у нескольких сервисов. В актуальной версии сборка только у `airflow-webserver`; либо соберите образ отдельно: `docker compose build && docker compose up -d` |
| `dbt: command not found` | образ собран не из `Dockerfile`: `docker compose build --no-cache airflow-webserver` |
| `permission denied` при записи в `/opt/airflow/logs` или `dbt/target` (Linux) | в `.env` поставить `AIRFLOW_UID=$(id -u)` |
| порт `8080` занят | изменить маппинг в `docker-compose.yml` (например, `8081:8080`) |
| `ports are not available: ... bind: An attempt was made to access a socket in a way forbidden by its access permissions` | порт занят или зарезервирован Windows (часто это PostgreSQL из ДЗ1 на `5433`). Хранилищу host-порт не нужен — маппинг убран; при необходимости раскомментируйте его в `docker-compose.yml` и выберите другой порт |
| шаг 01 падает на `validate_batch` | не выполнился bootstrap: `docker compose logs dwh-bootstrap`, затем `docker compose up -d dwh-bootstrap` |
| нужно начать с чистого листа | `docker compose down -v`, затем снова `docker compose up -d` |

Логи задач также лежат на диске: `logs/dag_id=dwh_orders_pipeline/...`.

## 15. Ограничения и что дальше

* Слой витрин (DM/mart) не создаётся — по условию ДЗ2 он не требуется.
* Airflow запускается в LocalExecutor на одном хосте: для продакшена нужен
  Celery/Kubernetes executor, внешние секреты (Vault/Secrets Backend) и отдельный
  пользователь БД только на чтение источника.
* Намеренно битый пакет оставляет строки в `stg.raw_orders` (сырой слой append-only);
  это ожидаемо — история сырья не удаляется, а DDS защищён проверками.
* Дальнейшие шаги (ДЗ3): витрины на dbt (`dm_*`), регулярное расписание, алерты
  по падению проверок, мониторинг свежести.
