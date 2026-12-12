-- HW3: orders analytics mart.
-- Grain: one row per non-deleted order. Re-running this file replaces the view,
-- so it cannot accumulate duplicate rows.
create schema if not exists dm;

create or replace view dm.v_orders_analytics as
select
    o.order_id,
    o.customer_id,
    o.order_date,
    date_trunc('month', o.order_date at time zone 'UTC')::date as order_month,
    o.status,
    o.amount::numeric(14, 2) as amount,
    o.currency,
    c.city as customer_city,
    o.last_snapshot_ts as source_snapshot_ts
from dds.dds_orders as o
left join dds.dds_customers as c using (customer_id)
where o.is_deleted is not true;
