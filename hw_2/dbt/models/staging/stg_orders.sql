{{ config(materialized='view') }}

{#
  STG -> типизированное и дедуплицированное представление заказов.
  Из накопленных пакетов выбирается актуальная версия строки:
  максимальный updated_at, при равенстве — более поздний пакет.
  Так обрабатываются опоздавшие записи: версия с меньшим updated_at
  никогда не перетирает более свежую.
#}

with typed as (

    select
        c.batch_id,
        c.snapshot_ts,
        c.record_key                              as order_id,
        nullif(trim(c.payload ->> 'customer_id'), '') as customer_id,
        (c.payload ->> 'order_date')::timestamptz as order_date,
        upper(trim(c.payload ->> 'status'))       as status,
        round((c.payload ->> 'amount')::numeric, 2) as amount,
        upper(coalesce(nullif(trim(c.payload ->> 'currency'), ''), 'RUB')) as currency,
        (c.payload ->> 'updated_at')::timestamptz as updated_at,
        coalesce((c.payload ->> 'is_deleted')::boolean, false) as is_deleted,
        c.row_hash                                as payload_hash
    from {{ source('stg', 'raw_orders_clean') }} c

),

ranked as (

    select
        t.*,
        row_number() over (
            partition by t.order_id
            order by t.updated_at desc nulls last, t.snapshot_ts desc
        ) as rn
    from typed t

)

select
    batch_id,
    snapshot_ts,
    order_id,
    customer_id,
    order_date,
    status,
    amount,
    currency,
    updated_at,
    is_deleted,
    payload_hash
from ranked
where rn = 1
