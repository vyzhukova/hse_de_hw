-- Проверка SCD2: у клиента не может быть больше одной актуальной версии.

select
    customer_id,
    count(*) as current_versions
from {{ ref('dds_customer_scd2') }}
where is_current
group by customer_id
having count(*) > 1
