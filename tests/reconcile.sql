select 1 where (select count(*) from {{ ref('fct_orders') }}) <>
(select count(*) from public.events where kind='ordered')
or (select sum(paid_idr) from {{ ref('city_daily') }}) is distinct from
(select coalesce(sum(paid_idr),0) from {{ ref('fct_orders') }})
