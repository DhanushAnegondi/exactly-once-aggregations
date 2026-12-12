select 'correction_lost' as rule_id, d.run_id, d.product_id, d.window_start, d.kind
from ops.recon_diff d
left join serve.agg_1m a on a.product_id = d.product_id and a.window_start = d.window_start
where d.kind in ('missing_in_stream', 'stream_behind')
  and (d.batch_row is null
       or a.product_id is null
       or a.trade_count < (d.batch_row ->> 'trade_count')::integer
       or (a.trade_count = (d.batch_row ->> 'trade_count')::integer
           and (a.volume, a.notional, a.open_price, a.high_price, a.low_price, a.close_price,
                a.first_trade_id, a.last_trade_id)
               is distinct from
               ((d.batch_row ->> 'volume')::numeric, (d.batch_row ->> 'notional')::numeric,
                (d.batch_row ->> 'open_price')::numeric, (d.batch_row ->> 'high_price')::numeric,
                (d.batch_row ->> 'low_price')::numeric, (d.batch_row ->> 'close_price')::numeric,
                (d.batch_row ->> 'first_trade_id')::bigint, (d.batch_row ->> 'last_trade_id')::bigint)))
order by d.run_id, d.product_id, d.window_start
