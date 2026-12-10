{% snapshot customers_snapshot %}

{#
  SCD2 по клиентам.
  * бизнес-ключ: customer_id
  * граница истории: updated_at из источника (dbt strategy = timestamp)
  * удаления: клиенты в источнике не удаляются физически (только меняют атрибуты),
    поэтому hard delete не обрабатывается; при необходимости достаточно
    добавить hard_deletes='new_record' (dbt >= 1.9).
#}

{{ config(
    target_schema='dds',
    target_table='customers_history',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at'
) }}

select
    customer_id,
    full_name,
    email,
    city,
    updated_at
from {{ ref('dds_customers') }}

{% endsnapshot %}
