-- Одна строка с контрольными цифрами (для evidence/summary.csv).
-- Запуск: docker compose exec -T dwh-db psql -U dwh -d dwh -t -A -F '|' -f /sql/verify/summary.sql

select
    (select last_snapshot_ts from ctl.watermark where dataset = 'orders_snapshot')                as watermark,
    (select count(*) from stg.raw_orders)                                                          as stg_raw_orders,
    (select count(*) from stg.raw_orders_clean)                                                    as stg_clean_orders,
    (select count(*) from dds.dds_orders)                                                          as dds_orders,
    (select count(*) from (
        select order_id from dds.dds_orders group by order_id having count(*) > 1
    ) duplicates)                                                                                  as dds_order_duplicates,
    (select count(*) from dds.dds_customers)                                                       as dds_customers,
    (select count(*) from dds.customers_history)                                                   as scd2_versions,
    (select count(*) from stg.quarantine_orders)                                                   as quarantine_orders,
    (select count(*) from stg.quarantine_customers)                                                as quarantine_customers;
