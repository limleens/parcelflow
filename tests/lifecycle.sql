select * from {{ ref('fct_orders') }}
where paid_at < ordered_at or paid_idr <> order_idr or delivered_at < paid_at
or (delivered_at is not null and paid_at is null)
