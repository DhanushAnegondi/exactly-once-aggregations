select 'ohlc_bounds' as rule_id, product_id, window_start, open_price, high_price, low_price, close_price
from serve.agg_1m
where open_price not between low_price and high_price
   or close_price not between low_price and high_price
order by product_id, window_start
