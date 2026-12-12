#!/usr/bin/env bash
# Demo on the running stack: job state, served rows, a TaskManager crash and its recovery,
# the independent REST oracle, the dq checks and the obskit metrics. Needs `make up`, `make job`
# and ingest/serve/watch running for at least 21 minutes (step 4 waits for that, about 20 min at most).
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

FLINK=http://localhost:8081
psql() { docker compose exec -T postgres psql -U streamagg -d streamagg -X -v ON_ERROR_STOP=1 "$@"; }
jid() { curl -sf "$FLINK/jobs/overview" | jq -r '[.jobs[] | select(.state == "RUNNING")][0].jid // empty'; }
state() { curl -sf "$FLINK/jobs/$1" | jq -r .state; }
completed() { curl -sf "$FLINK/jobs/$1/checkpoints" | jq -r '.counts.completed'; }
exceptions() { curl -sf "$FLINK/jobs/$1/exceptions" | jq -r '.exceptionHistory.entries | length'; }
# Flink REST serves a cached metric and refreshes it in the background: read, wait, read again (L-014).
watermark_ms() {
  local v
  v=$(curl -sf "$FLINK/jobs/$1" | jq -r '.vertices[] | select(.name | startswith("TumblingEventTimeWindows")).id')
  curl -sf "$FLINK/jobs/$1/vertices/$v/watermarks" >/dev/null
  sleep 3
  curl -sf "$FLINK/jobs/$1/vertices/$v/watermarks" \
    | jq -r '[.[] | select(.id | endswith("currentInputWatermark")).value | tonumber] | min'
}
utc() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

echo "== 1. Flink job state and checkpoints (REST $FLINK)"
JID=$(jid)
[ -n "$JID" ] || { echo "no RUNNING job; run make job"; exit 1; }
curl -sf "$FLINK/jobs/$JID/checkpoints" | jq -r --arg jid "$JID" \
  '"job \($jid) RUNNING, checkpoints completed=\(.counts.completed) failed=\(.counts.failed), last id=\(.latest.completed.id) duration=\(.latest.completed.end_to_end_duration) ms"'

echo "== 2. newest minute in serve.agg_1m and its hour in serve.agg_1h"
psql -c "select product_id, window_start, trade_count, volume, open_price, close_price
         from serve.agg_1m
         where window_start = (select max(window_start) from serve.agg_1m)
         order by product_id"
psql -c "select product_id, hour_start, trade_count, volume, open_price, close_price
         from serve.agg_1h
         where hour_start = (select date_trunc('hour', max(window_start), 'UTC') from serve.agg_1m)
         order by product_id"

echo "== 3. crash: docker compose kill taskmanager, then up -d --no-deps taskmanager"
exc_before=$(exceptions "$JID")
t0=$(date +%s.%N)
docker compose kill taskmanager
# Read after the kill: a checkpoint completing just before it must not count as recovery.
before=$(completed "$JID")
echo "after kill: completed checkpoints=$before, job exceptions=$exc_before before the kill"
docker compose up -d --no-deps taskmanager
# Recovered = job RUNNING with a checkpoint completed after the kill, as chaos.py measures it.
recovered() { [ "$(state "$JID")" = RUNNING ] && [ "$(completed "$JID")" -gt "$before" ]; }
for _ in $(seq 120); do recovered && break; sleep 1; done
recovered || { echo "not recovered within 120 s"; exit 1; }
t1=$(date +%s.%N)
echo "after: state=$(state "$JID"), completed checkpoints=$(completed "$JID"), job exceptions=$(exceptions "$JID")"
echo "recovery_s=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.1f", b - a }')"

echo "== 4. independent REST oracle on the last 10 final minutes"
# Final: every window in [start, end) ended at least 10 min (the allowed lateness) before the watermark.
# The first served minute is partial (ingest started inside it), so the range starts after it.
first=$(psql -At -c "select extract(epoch from min(window_start))::bigint + 60 from serve.agg_1m")
[ -n "$first" ] || { echo "serve.agg_1m is empty"; exit 1; }
for i in $(seq 100); do
  wm=$(( $(watermark_ms "$JID") / 1000 ))
  end=$(( wm / 60 * 60 - 600 ))
  start=$(( end - 600 ))
  [ "$start" -ge "$first" ] && break
  [ "$i" -eq 1 ] && echo "watermark $(utc "$wm"): waiting for it to pass $(utc $((first + 1200)))"
  sleep 10
done
[ "$start" -ge "$first" ] || { echo "watermark never passed $(utc $((first + 1200)))"; exit 1; }
echo "watermark $(utc "$wm"); range $(utc "$start") to $(utc "$end")"
oracle_rc=0
uv run python scripts/rest_oracle.py --start "$(utc "$start")" --end "$(utc "$end")" || oracle_rc=$?
echo "rest_oracle exit=$oracle_rc"

echo "== 5. dqkit: DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run"
dq_rc=0
DQ_CHECKS_DIR=dq/checks PG_DSN="postgresql://streamagg@localhost:${PG_PORT:-5432}/streamagg" \
  uv run python -m dqkit run || dq_rc=$?
echo "dqkit exit=$dq_rc"

echo "== 6. obskit: latest watermark_lag_s, serve_lag_s, stuck_records in ops.metric"
psql -c "select distinct on (name) name, observed_at, round(value::numeric, 1) as value
         from ops.metric
         where name in ('watermark_lag_s', 'serve_lag_s', 'stuck_records')
         order by name, observed_at desc"

[ "$oracle_rc" -eq 0 ] && [ "$dq_rc" -eq 0 ]
