-- Справочники и начальное значение прогресса загрузки.

insert into ctl.ref_order_status (code) values
    ('NEW'), ('PAID'), ('SHIPPED'), ('DELIVERED'), ('CANCELLED'), ('RETURNED')
on conflict (code) do nothing;

insert into ctl.ref_currency (code) values
    ('RUB'), ('USD'), ('EUR')
on conflict (code) do nothing;

-- watermark ставим до первого снимка источника (2024-06-01)
insert into ctl.watermark (dataset, last_snapshot_ts, last_batch_id)
values ('orders_snapshot', '2024-05-31T00:00:00+00:00', null)
on conflict (dataset) do nothing;
