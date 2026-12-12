select 'window_contiguity' as rule_id, product_id, window_start, trade_count, first_trade_id, last_trade_id
from serve.agg_1m
where trade_count <> last_trade_id - first_trade_id + 1
order by product_id, window_start
