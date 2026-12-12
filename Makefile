DC := docker compose
FLINK_JOB ?= /opt/streamagg/src/streamagg/flink_job.py

.PHONY: up down ps logs topics migrate lint test test-int check flink-run job

up:
	$(DC) up -d --build --wait kafka jobmanager taskmanager postgres
	$(MAKE) migrate topics

down:
	$(DC) --profile app --profile init --profile batch down

ps:
	$(DC) ps

logs:
	$(DC) logs -f --tail=100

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

flink-run:
	$(DC) exec jobmanager flink run --python $(FLINK_JOB) --pyFiles /opt/streamagg/src

job: flink-run
