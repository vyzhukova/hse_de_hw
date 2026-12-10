{{ config(materialized='view') }}

{#
  SCD2-история клиентов, построенная dbt snapshot (dds.customers_history).
  Представление приводит технические поля snapshot к бизнес-контракту:
  valid_from / valid_to / is_current.
#}

select
    customer_id,
    full_name,
    email,
    city,
    dbt_updated_at                             as updated_at,
    dbt_valid_from                             as valid_from,
    coalesce(dbt_valid_to, '9999-12-31T00:00:00+00:00'::timestamptz) as valid_to,
    (dbt_valid_to is null)                     as is_current,
    dbt_scd_id                                 as version_id
from {{ source('dds_snapshots', 'customers_history') }}
