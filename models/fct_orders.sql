select order_id,md5(city) as city_key,ordered_at,paid_at,delivered_at,order_idr,paid_idr,
extract(epoch from delivered_at-ordered_at)/3600 as hours_to_delivery
from public.live_orders where ordered_at is not null
