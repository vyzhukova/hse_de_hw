{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='order_id',
    on_schema_change='sync_all_columns'
) }}

{#
  DDS: актуальное состояние заказа (одна строка на order_id).
  Инкремент: в таблицу попадают только строки, которых нет
  или у которых изменился хеш бизнес-атрибутов (row_hash).
  delete+insert по unique_key не даёт накапливать дубли при повторе пакета.
#}

with prepared as (

    select
        order_id,
        customer_id,
        order_date,
        status,
        amount,
        currency,
        updated_at,
        is_deleted,
        md5(concat_ws('|',
            coalesce(customer_id, ''),
            coalesce(order_date::text, ''),
            coalesce(status, ''),
            coalesce(amount::text, ''),
            coalesce(currency, ''),
            coalesce(updated_at::text, ''),
            is_deleted::text
        )) as row_hash,
        snapshot_ts   as last_snapshot_ts,
        now()         as loaded_at
    from {{ ref('stg_orders') }}

)

select * from prepared p

{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.order_id = p.order_id
      and t.row_hash = p.row_hash
)
{% endif %}
