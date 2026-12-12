set -euo pipefail
cd "$(dirname "$0")/../../../.."
log=docs/evidence/M3.1/chaos/t6-t7-injections.txt
note() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$log"; }
: > "$log"
note "reset"
uv run python scripts/chaos.py reset
docker compose --profile app up -d ingest watch
note "live ingest up"
sleep 90
for i in 1 2 3 4 5; do
  docker compose --profile app kill -s KILL ingest
  note "T6 kill $i ingest SIGKILL"
  sleep 30
  docker compose --profile app start ingest
  note "T6 start $i ingest"
  sleep 60
done
docker compose kill kafka
note "T7 kill kafka"
sleep 60
docker compose start kafka
note "T7 start kafka"
sleep 240
docker compose --profile app stop ingest
note "ingest stopped, end of injection"
docker compose --profile app ps -a --format '{{.Service}} {{.State}} {{.Status}}' | tee -a "$log"
