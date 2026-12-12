import os
import secrets
from collections.abc import Callable, Iterator
from pathlib import Path

import psycopg
import pytest
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = "localhost:9092"


def _password() -> str:
    if "PGPASSWORD" in os.environ:
        return os.environ["PGPASSWORD"]
    for env in (d / ".env" for d in (ROOT, *ROOT.parents)):
        if env.is_file():
            for line in env.read_text().splitlines():
                if line.startswith("PGPASSWORD="):
                    return line.split("=", 1)[1].strip()
    raise RuntimeError("PGPASSWORD is neither in the environment nor in a .env above the tests")


def _dsn(database: str) -> str:
    return f"postgresql://streamagg:{_password()}@localhost:5432/{database}"


def _drop(name: str) -> None:
    with psycopg.connect(_dsn("postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name)))


@pytest.fixture(scope="session")
def pg_template() -> Iterator[str]:
    name = f"streamagg_tmpl_{secrets.token_hex(4)}"
    with psycopg.connect(_dsn("postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    try:
        with psycopg.connect(_dsn(name)) as conn:
            for path in sorted((ROOT / "sql").glob("*.sql")):
                conn.execute(path.read_text())
        yield name
    finally:
        _drop(name)


@pytest.fixture
def pg_dsn(pg_template: str) -> Iterator[str]:
    name = f"streamagg_test_{secrets.token_hex(4)}"
    with psycopg.connect(_dsn("postgres"), autocommit=True) as admin:
        admin.execute(
            sql.SQL("create database {} template {}").format(sql.Identifier(name), sql.Identifier(pg_template))
        )
    try:
        yield _dsn(name)
    finally:
        _drop(name)


@pytest.fixture
def kafka_topics() -> Iterator[Callable[..., dict[str, str]]]:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    prefix = f"test_{secrets.token_hex(4)}_"
    created: list[str] = []

    def make(names: list[str], partitions: int = 1) -> dict[str, str]:
        mapping = {n: prefix + n for n in names}
        futures = admin.create_topics(
            [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in mapping.values()]
        )
        for future in futures.values():
            future.result()
        created.extend(mapping.values())
        return mapping

    yield make
    if created:
        for future in admin.delete_topics(created).values():
            future.result()
