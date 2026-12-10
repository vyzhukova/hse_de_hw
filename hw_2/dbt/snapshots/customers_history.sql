{% snapshot customers_history %}

{#
  SCD2 по клиентам.
  * бизнес-ключ: customer_id
  * граница истории: updated_at из источника (strategy = timestamp)
  * имя отношения = имя snapshot-блока, поэтому в БД это dds.customers_history
  * удаления: клиенты не удаляются физически, поэтому hard delete не обрабатывается
#}

{{ config(
    target_schema='dds',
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
