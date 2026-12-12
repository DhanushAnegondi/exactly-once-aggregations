with ordered as (
  select product_id, window_start, first_trade_id,
         lag(last_trade_id) over (partition by product_id order by window_start) as previous_last_trade_id
  from serve.agg_1m
)
select 'trade_id_gap' as rule_id, product_id, window_start, first_trade_id, previous_last_trade_id
from ordered
where first_trade_id <> previous_last_trade_id + 1
order by product_id, window_start
