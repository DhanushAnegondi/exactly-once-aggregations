select 'notional_bounds' as rule_id, product_id, window_start, volume, notional, low_price, high_price
from serve.agg_1m
where notional < volume * low_price or notional > volume * high_price
order by product_id, window_start
