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
	$(DC) exec -T jobmanager flink run --detached --python /opt/streamagg/src/streamagg/flink_job.py --pyFiles /opt/streamagg/src
