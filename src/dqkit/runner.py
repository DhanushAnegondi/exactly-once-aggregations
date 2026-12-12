import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

SAMPLES = 5


@dataclass(frozen=True, slots=True)
class Result:
    name: str
    violations: int
    samples: list[dict[str, Any]]


def load_checks(directory: Path) -> dict[str, str]:
    paths = sorted(directory.glob("*.sql"))
    if not paths:
        raise ValueError(f"no .sql checks in {directory}")
    return {p.stem: p.read_text() for p in paths}


def summarize(name: str, columns: list[str], rows: list[tuple]) -> Result:
    return Result(name, len(rows), [dict(zip(columns, r)) for r in rows[:SAMPLES]])


def run_checks(conn: psycopg.Connection, checks: dict[str, str]) -> list[Result]:
    results = []
    for name, query in checks.items():
        cursor = conn.execute(query)
        columns = [c.name for c in cursor.description]
        results.append(summarize(name, columns, cursor.fetchall()))
    return results


def record(conn: psycopg.Connection, results: list[Result], observed_at: datetime) -> bool:
    if conn.execute("select to_regclass('ops.metric') is not null").fetchone()[0] is False:
        return False
    for r in results:
        conn.execute(
            "insert into ops.metric (name, labels, observed_at, value) values ('dq_violations', %s, %s, %s)",
            (Jsonb({"check": r.name}), observed_at, r.violations),
        )
    return True


def render(results: list[Result]) -> str:
    lines = []
    for r in results:
        lines.append(f"{r.name} {r.violations}")
        lines.extend(f"  {json.dumps(s, default=str)}" for s in r.samples)
    return "\n".join(lines)


def exit_code(results: list[Result]) -> int:
    return int(any(r.violations for r in results))
