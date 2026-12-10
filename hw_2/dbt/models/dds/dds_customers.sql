{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='customer_id',
    on_schema_change='sync_all_columns'
) }}

with prepared as (

    select
        customer_id,
        full_name,
        email,
        city,
        updated_at,
        md5(concat_ws('|',
            coalesce(full_name, ''),
            coalesce(email, ''),
            coalesce(city, ''),
            coalesce(updated_at::text, '')
        )) as row_hash,
        snapshot_ts as last_snapshot_ts,
        now()       as loaded_at
    from {{ ref('stg_customers') }}

)

select * from prepared p

{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.customer_id = p.customer_id
      and t.row_hash = p.row_hash
)
{% endif %}
