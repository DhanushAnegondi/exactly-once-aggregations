\pset footer off
select now() as snapshot_at;

select product_id, count(*) as rows_total,
       count(*) filter (where source = 'stream') as stream_rows,
       count(*) filter (where source = 'batch') as batch_rows,
       min(window_start) as first_window, max(window_start) as last_window,
       sum(trade_count) as trades
from serve.agg_1m
group by product_id
order by product_id;

select date_trunc('hour', window_start, 'UTC') as hour_start, count(*) as rows, sum(trade_count) as trades
from serve.agg_1m
where window_start >= '2026-12-12 00:00+00'
group by 1
order by 1;

select name, state, severity, raised_at, value, threshold, message
from ops.alert
order by raised_at, alert_id;

with live as (
  select name, value
  from ops.metric
  where name in ('watermark_lag_s', 'serve_lag_s', 'stuck_records', 'late_trades_10m',
                 'checkpoint_duration_p99_ms', 'checkpoint_failures_5m', 'checkpoint_size_bytes',
                 'freshness_s', 'ingest_gap', 'serve_version_conflict')
)
select name, count(*) as samples, min(value),
       percentile_cont(0.5) within group (order by value) as p50,
       percentile_cont(0.99) within group (order by value) as p99,
       max(value)
from live
group by name
order by name;

select min(observed_at) as first_sample, max(observed_at) as last_sample
from ops.metric;

with s as (
  select observed_at, value,
         sum(case when value = 0 then 1 else 0 end) over (order by observed_at) as grp
  from ops.metric
  where name = 'stuck_records'
)
select count(*) as nonzero_runs,
       coalesce(max(span_s), 0) as longest_nonzero_span_s,
       coalesce(sum(samples), 0) as nonzero_samples
from (
  select grp, count(*) as samples, extract(epoch from max(observed_at) - min(observed_at)) as span_s
  from s
  where value > 0
  group by grp
) runs;

select count(*) as serve_version_conflict_rows, coalesce(sum(value), 0) as conflicts
from ops.metric
where name = 'serve_version_conflict';

with f as (
  select product_id,
         extract(epoch from first_seen_at - (window_start + interval '1 minute')) as freshness_s
  from serve.agg_1m
  where window_start >= '2026-12-12 10:34:00+00'
)
select coalesce(product_id, 'ALL') as product_id, count(*) as windows,
       round(min(freshness_s)::numeric, 1) as min_s,
       round(percentile_cont(0.5) within group (order by freshness_s)::numeric, 1) as p50_s,
       round(percentile_cont(0.99) within group (order by freshness_s)::numeric, 1) as p99_s,
       round(max(freshness_s)::numeric, 1) as max_s,
       count(*) filter (where freshness_s >= 45) as windows_ge_45s
from f
group by rollup (product_id)
order by product_id;

select * from ops.consumer_offset;
select count(*) as recon_runs from ops.recon_run;
select count(*) as recon_diffs from ops.recon_diff;
