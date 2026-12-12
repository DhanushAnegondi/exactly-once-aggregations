create schema if not exists serve;
create schema if not exists ops;

create table serve.agg_1m (
  product_id      text        not null,
  window_start    timestamptz not null,
  trade_count     integer     not null check (trade_count > 0),
  volume          numeric     not null check (volume > 0),
  notional        numeric     not null check (notional > 0),
  open_price      numeric     not null,
  high_price      numeric     not null,
  low_price       numeric     not null,
  close_price     numeric     not null,
  first_trade_id  bigint      not null,
  last_trade_id   bigint      not null,
  source          text        not null check (source in ('stream', 'batch')),
  first_seen_at   timestamptz not null default now(),
  updated_at      timestamptz not null default now(),
  primary key (product_id, window_start),
  check (extract(second from window_start) = 0),
  check (last_trade_id >= first_trade_id),
  check (low_price <= high_price)
);

create table ops.consumer_offset (
  topic        text    not null,
  partition    integer not null,
  next_offset  bigint  not null check (next_offset >= 0),
  primary key (topic, partition)
);
insert into ops.consumer_offset (topic, partition, next_offset) values ('agg_1m', 0, 0);

create table ops.recon_run (
  run_id          text        primary key,
  day             date        not null,
  end_offsets     jsonb       not null,
  windows_batch   integer     not null,
  windows_stream  integer     not null,
  corrected       integer     not null,
  bugs            integer     not null,
  finished_at     timestamptz not null
);

create table ops.recon_diff (
  run_id        text        not null references ops.recon_run (run_id),
  product_id    text        not null,
  window_start  timestamptz not null,
  kind          text        not null check (kind in
                  ('missing_in_stream', 'stream_behind', 'stream_ahead', 'value_mismatch', 'extra_in_stream')),
  stream_row    jsonb,
  batch_row     jsonb,
  primary key (run_id, product_id, window_start)
);

create table ops.metric (
  name         text             not null,
  labels       jsonb            not null default '{}',
  observed_at  timestamptz      not null,
  value        double precision not null,
  primary key (name, labels, observed_at)
);

create table ops.alert (
  alert_id   bigint      generated always as identity primary key,
  raised_at  timestamptz not null,
  name       text        not null,
  labels     jsonb       not null default '{}',
  state      text        not null check (state in ('firing', 'resolved')),
  severity   text        not null check (severity in ('warn', 'page')),
  value      double precision,
  threshold  double precision,
  message    text        not null
);
create index alert_name_raised on ops.alert (name, raised_at);

create view serve.agg_1h as
select product_id,
       date_trunc('hour', window_start, 'UTC') as hour_start,
       sum(trade_count) as trade_count,
       sum(volume) as volume,
       sum(notional) as notional,
       (array_agg(open_price order by first_trade_id))[1] as open_price,
       max(high_price) as high_price,
       min(low_price) as low_price,
       (array_agg(close_price order by last_trade_id desc))[1] as close_price,
       min(first_trade_id) as first_trade_id,
       max(last_trade_id) as last_trade_id
from serve.agg_1m
group by product_id, date_trunc('hour', window_start, 'UTC');

create view serve.agg_1d as
select product_id,
       (window_start at time zone 'UTC')::date as day,
       sum(trade_count) as trade_count,
       sum(volume) as volume,
       sum(notional) as notional,
       (array_agg(open_price order by first_trade_id))[1] as open_price,
       max(high_price) as high_price,
       min(low_price) as low_price,
       (array_agg(close_price order by last_trade_id desc))[1] as close_price,
       min(first_trade_id) as first_trade_id,
       max(last_trade_id) as last_trade_id
from serve.agg_1m
group by product_id, (window_start at time zone 'UTC')::date;
