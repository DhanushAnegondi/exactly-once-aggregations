import os
import subprocess
from collections.abc import Callable
from urllib.parse import urlparse

import psycopg
import pytest

from tests.integration import conftest as shared

ROOT = shared.ROOT
pg_dsn = shared.pg_dsn
kafka_topics = shared.kafka_topics
Oracle = Callable[..., subprocess.CompletedProcess[str]]


@pytest.fixture
def clean_pg(pg_dsn: str) -> str:
    with psycopg.connect(pg_dsn) as conn:
        conn.execute("truncate ops.recon_diff, ops.recon_run, ops.alert, serve.agg_1m")
    return pg_dsn


@pytest.fixture
def oracle(clean_pg: str) -> Oracle:
    database = urlparse(clean_pg).path
    env = {**os.environ, "PGPASSWORD": shared._password()}

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker", "compose", "--profile", "batch", "run", "--rm", "-T",
            "-v", f"{ROOT / 'src'}:/opt/streamagg/src:ro",
            "-e", f"PG_DSN=postgresql://streamagg@postgres:5432{database}",
            "spark", "/opt/streamagg/src/streamagg/spark_oracle.py", *args,
        ]
        return subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=600, check=False)

    return run
