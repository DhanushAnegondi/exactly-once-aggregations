select 'scale_overflow' as rule_id, product_id, window_start, volume, notional
from serve.agg_1m
where scale(volume) > 8 or scale(notional) > 16
order by product_id, window_start
