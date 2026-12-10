-- Проверка: в DDS нет заказов с отрицательной суммой.
-- Возвращает строки-нарушения; пустой результат = тест пройден.

select
    order_id,
    amount
from {{ ref('dds_orders') }}
where amount < 0
