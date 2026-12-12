import json
import os
import secrets
import subprocess
import threading
from collections.abc import Callable, Iterator
from urllib.parse import urlparse

import psycopg
import pytest

from tests.integration import conftest as shared
from tests.spark import flink_stub

ROOT = shared.ROOT
HERE = ROOT / "tests" / "spark"
RECORDED = HERE / "fixtures" / "flink_rest.json"
pg_template = shared.pg_template
pg_dsn = shared.pg_dsn
kafka_topics = shared.kafka_topics
Oracle = Callable[..., subprocess.CompletedProcess[str]]
Marks = list[dict[str, str]]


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
            "docker",
            "compose",
            "--profile",
            "batch",
            "run",
            "--rm",
            "-T",
            "-v",
            f"{ROOT / 'src'}:/opt/streamagg/src:ro",
            "-e",
            f"PG_DSN=postgresql://streamagg@postgres:5432{database}",
            "spark",
            "/opt/streamagg/src/streamagg/spark_oracle.py",
            *args,
        ]
        return subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=600, check=False)

    return run


@pytest.fixture
def flink() -> Iterator[Callable[[Marks], int]]:
    recorded = json.loads(RECORDED.read_text())
    servers = []

    def serve(window_marks: Marks) -> int:
        server = flink_stub.server(flink_stub.routes(recorded, window_marks), 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        return server.server_port

    yield serve
    for server in servers:
        server.shutdown()


@pytest.fixture
def flink_container() -> Iterator[Callable[[Marks], str]]:
    names = []

    def start(window_marks: Marks) -> str:
        name = f"flinkstub-{secrets.token_hex(4)}"
        subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--network",
                "streamagg_default",
                "--name",
                name,
                "-v",
                f"{HERE}:/stub:ro",
                "--entrypoint",
                "python3",
                "streamagg/spark:4.0.5",
                "/stub/flink_stub.py",
                "/stub/fixtures/flink_rest.json",
                json.dumps(window_marks),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        names.append(name)
        return f"http://{name}:8081"

    yield start
    for name in names:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)


@pytest.fixture
def topics(clean_pg: str, kafka_topics: Callable[..., dict[str, str]]) -> Callable[..., dict[str, str]]:
    def make(partitions: int = 1) -> dict[str, str]:
        made = kafka_topics(["trades", "agg_1m"], partitions=partitions)
        with psycopg.connect(clean_pg) as conn:
            conn.execute("update ops.consumer_offset set topic = %s", (made["agg_1m"],))
        return made

    return make
