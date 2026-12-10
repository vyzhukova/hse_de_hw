-- Проверка SCD2: интервалы действия версий клиента не пересекаются.

with versions as (

    select
        customer_id,
        valid_from,
        valid_to,
        lag(valid_to) over (partition by customer_id order by valid_from) as previous_valid_to
    from {{ ref('dds_customer_scd2') }}

)

select
    customer_id,
    valid_from,
    previous_valid_to
from versions
where previous_valid_to is not null
  and valid_from < previous_valid_to
