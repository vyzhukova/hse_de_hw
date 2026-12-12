-- HW3 checks: grain, required fields, and independent amount/count reconciliation.
do $$
declare
    mart_rows bigint;
    unique_orders bigint;
    null_keys bigint;
    source_rows bigint;
    source_total numeric;
    mart_total numeric;
    currency_code text;
begin
    select count(*), count(distinct order_id), count(*) filter (where order_id is null)
      into mart_rows, unique_orders, null_keys
      from dm.v_orders_analytics;

    if mart_rows <> unique_orders then
        raise exception 'Mart grain violated: rows %, unique order_id %', mart_rows, unique_orders;
    end if;
    if null_keys <> 0 then
        raise exception 'Mart contains % null order_id values', null_keys;
    end if;

    select count(*) into source_rows
      from dds.dds_orders
     where is_deleted is not true;
    if mart_rows <> source_rows then
        raise exception 'Mart/source row count mismatch: mart %, DDS %', mart_rows, source_rows;
    end if;

    for currency_code in select distinct currency from dm.v_orders_analytics loop
        select coalesce(sum(amount), 0) into source_total
          from dds.dds_orders
         where is_deleted is not true and currency = currency_code;
        select coalesce(sum(amount), 0) into mart_total
          from dm.v_orders_analytics
         where currency = currency_code;
        if source_total <> mart_total then
            raise exception 'Amount mismatch for %: mart %, DDS %', currency_code, mart_total, source_total;
        end if;
    end loop;
end $$;

select
    count(*) as mart_rows,
    count(distinct order_id) as unique_orders,
    count(*) filter (where customer_city is null) as orders_without_city
from dm.v_orders_analytics;

select currency, count(*) as orders, sum(amount)::numeric(14,2) as order_amount,
       avg(amount)::numeric(14,2) as average_order_value
from dm.v_orders_analytics
group by currency
order by currency;

select order_month, currency, count(*) as orders, sum(amount)::numeric(14,2) as order_amount
from dm.v_orders_analytics
group by order_month, currency
order by order_month, currency;
