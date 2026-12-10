-- Таблицы слоя STG и служебные таблицы управления загрузкой.
-- Скрипт идемпотентен: выполняется при каждом `docker compose up`.

-- ---------------------------------------------------------------------------
-- Служебные таблицы
-- ---------------------------------------------------------------------------
create table if not exists ctl.watermark (
    dataset          text        primary key,
    last_snapshot_ts timestamptz not null,
    last_batch_id    text,
    updated_at       timestamptz not null default now()
);

create table if not exists ctl.ref_order_status (
    code text primary key
);

create table if not exists ctl.ref_currency (
    code text primary key
);

-- ---------------------------------------------------------------------------
-- STG.raw: сырые строки пакета как есть (jsonb), append-only
-- ---------------------------------------------------------------------------
create table if not exists stg.raw_orders (
    snapshot_ts       timestamptz not null,
    source_row_number integer     not null,
    batch_id          text        not null,
    record_key        text,
    payload           jsonb       not null,
    row_hash          text        not null,
    ingested_at       timestamptz not null default now(),
    primary key (snapshot_ts, source_row_number)
);
create index if not exists ix_raw_orders_key on stg.raw_orders (record_key);

create table if not exists stg.raw_customers (
    snapshot_ts       timestamptz not null,
    source_row_number integer     not null,
    batch_id          text        not null,
    record_key        text,
    payload           jsonb       not null,
    row_hash          text        not null,
    ingested_at       timestamptz not null default now(),
    primary key (snapshot_ts, source_row_number)
);
create index if not exists ix_raw_customers_key on stg.raw_customers (record_key);

-- ---------------------------------------------------------------------------
-- STG.clean: строки пакета, прошедшие проверки качества
-- ---------------------------------------------------------------------------
create table if not exists stg.raw_orders_clean (
    snapshot_ts       timestamptz not null,
    source_row_number integer     not null,
    batch_id          text        not null,
    record_key        text        not null,
    payload           jsonb       not null,
    row_hash          text        not null,
    validated_at      timestamptz not null default now(),
    primary key (snapshot_ts, record_key)
);

create table if not exists stg.raw_customers_clean (
    snapshot_ts       timestamptz not null,
    source_row_number integer     not null,
    batch_id          text        not null,
    record_key        text        not null,
    payload           jsonb       not null,
    row_hash          text        not null,
    validated_at      timestamptz not null default now(),
    primary key (snapshot_ts, record_key)
);

-- ---------------------------------------------------------------------------
-- Карантин: по строке на каждое нарушенное правило
-- ---------------------------------------------------------------------------
create table if not exists stg.quarantine_orders (
    quarantine_id  bigserial   primary key,
    snapshot_ts    timestamptz not null,
    batch_id       text        not null,
    record_key     text,
    rule_name      text        not null,
    severity       text        not null,
    payload        jsonb       not null,
    quarantined_at timestamptz not null default now()
);
create index if not exists ix_quarantine_orders_ts on stg.quarantine_orders (snapshot_ts);

create table if not exists stg.quarantine_customers (
    quarantine_id  bigserial   primary key,
    snapshot_ts    timestamptz not null,
    batch_id       text        not null,
    record_key     text,
    rule_name      text        not null,
    severity       text        not null,
    payload        jsonb       not null,
    quarantined_at timestamptz not null default now()
);
create index if not exists ix_quarantine_customers_ts on stg.quarantine_customers (snapshot_ts);
