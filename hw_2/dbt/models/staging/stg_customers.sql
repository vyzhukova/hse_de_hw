{{ config(materialized='view') }}

with typed as (

    select
        c.batch_id,
        c.snapshot_ts,
        c.record_key                          as customer_id,
        trim(c.payload ->> 'full_name')       as full_name,
        lower(trim(c.payload ->> 'email'))    as email,
        trim(c.payload ->> 'city')            as city,
        (c.payload ->> 'updated_at')::timestamptz as updated_at,
        c.row_hash                            as payload_hash
    from {{ source('stg', 'raw_customers_clean') }} c

),

ranked as (

    select
        t.*,
        row_number() over (
            partition by t.customer_id
            order by t.updated_at desc nulls last, t.snapshot_ts desc
        ) as rn
    from typed t

)

select
    batch_id,
    snapshot_ts,
    customer_id,
    full_name,
    email,
    city,
    updated_at,
    payload_hash
from ranked
where rn = 1
