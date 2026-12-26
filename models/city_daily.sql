select (ordered_at at time zone 'Asia/Jakarta')::date as order_day,city,
count(*) as orders,count(paid_at) as paid,count(delivered_at) as delivered,
sum(coalesce(paid_idr,0)) as paid_idr,
round(100.0*count(*) filter (where hours_to_delivery<=48)/nullif(count(delivered_at),0),2) as within_48h_pct
from {{ ref('fct_orders') }} join {{ ref('dim_city') }} using(city_key)
group by 1,2
