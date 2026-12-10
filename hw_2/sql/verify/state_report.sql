-- Отчёт о состоянии всех слоёв. Запуск:
--   docker compose exec -T dwh-db psql -U dwh -d dwh -f /sql/verify/state_report.sql
-- Используется в evidence после каждого запуска DAG.

\echo '=== 1. Прогресс загрузки (ctl.watermark) ==='
select dataset, last_snapshot_ts, last_batch_id, updated_at
from ctl.watermark
order by dataset;

\echo '=== 2. STG.raw: загруженные пакеты ==='
select snapshot_ts,
       batch_id,
       count(*)                                as rows,
       count(distinct record_key)              as distinct_keys
from stg.raw_orders
group by snapshot_ts, batch_id
order by snapshot_ts;

\echo '=== 3. STG.clean: пакеты после проверок ==='
select snapshot_ts, batch_id, count(*) as rows
from stg.raw_orders_clean
group by snapshot_ts, batch_id
order by snapshot_ts;

\echo '=== 4. Карантин: правила и количество строк ==='
select rule_name, severity, count(*) as rows, count(distinct snapshot_ts) as batches
from stg.quarantine_orders
group by rule_name, severity
order by rule_name;

select rule_name, severity, count(*) as rows
from stg.quarantine_customers
group by rule_name, severity
order by rule_name;

\echo '=== 5. DDS: объём и уникальность ключа ==='
select 'dds_orders' as table_name,
       count(*)                            as rows,
       count(distinct order_id)            as distinct_keys,
       count(*) - count(distinct order_id) as duplicate_keys
from dds.dds_orders
union all
select 'dds_customers',
       count(*),
       count(distinct customer_id),
       count(*) - count(distinct customer_id)
from dds.dds_customers;

\echo '=== 6. DDS: проверка дублей по ключу (должно быть 0 строк) ==='
select order_id, count(*) as versions
from dds.dds_orders
group by order_id
having count(*) > 1;

\echo '=== 7. SCD2: версии клиента C0003 (история изменений) ==='
select customer_id, full_name, city, valid_from, valid_to, is_current
from dds.dds_customer_scd2
where customer_id = 'C0003'
order by valid_from;

\echo '=== 8. SCD2: инварианты (должно быть 0 строк в каждом запросе) ==='
select customer_id, count(*) as current_versions
from dds.dds_customer_scd2
where is_current
group by customer_id
having count(*) > 1;

select customer_id, count(*) as versions
from dds.dds_customer_scd2
group by customer_id
order by versions desc
limit 5;
