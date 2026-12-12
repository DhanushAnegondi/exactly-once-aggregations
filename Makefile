DC := docker compose

.PHONY: up down topics migrate lint test test-int check job

up:
	$(DC) up -d --build --wait kafka jobmanager taskmanager postgres
	$(MAKE) migrate topics

down:
	$(DC) --profile app --profile init --profile batch down

topics:
	$(DC) run --rm topics

migrate:
	$(DC) run --rm migrate

lint:
	uv run ruff check .

test:
	uv run pytest tests/unit -q

test-int:
	uv run pytest tests/integration -q

check: lint test

job:
	@if [ -z "$(CHECKPOINT)" ] && $(DC) exec -T jobmanager sh -c 'ls -d /flink/checkpoints/*/chk-* >/dev/null 2>&1'; then \
		echo "a retained checkpoint exists: make job CHECKPOINT=<path to chk-N>"; exit 1; fi
	$(DC) exec -T -e KAFKA_BOOTSTRAP=kafka:19092 \
		$(if $(CHECKPOINT_INTERVAL_MS),-e CHECKPOINT_INTERVAL_MS=$(CHECKPOINT_INTERVAL_MS)) \
		$(if $(SINK_TXN_TIMEOUT_MS),-e SINK_TXN_TIMEOUT_MS=$(SINK_TXN_TIMEOUT_MS)) \
		jobmanager flink run --detached $(if $(CHECKPOINT),-s $(CHECKPOINT)) \
		--python /opt/streamagg/src/streamagg/flink_job.py --pyFiles /opt/streamagg/src
