import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from dqkit.runner import exit_code, load_checks, record, render, run_checks

DEFAULT_DSN = "postgresql://streamagg@localhost:5432/streamagg"


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args != ["run"]:
        print("usage: dqkit run", file=sys.stderr)
        return 2
    try:
        checks = load_checks(Path(os.environ.get("DQ_CHECKS_DIR", "dq/checks")))
    except ValueError as e:
        print(f"dqkit: {e}", file=sys.stderr)
        return 2
    dsn = os.environ.get("PG_DSN", DEFAULT_DSN)
    try:
        with psycopg.connect(dsn) as conn:
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            results = run_checks(conn, checks)
            record(conn, results, datetime.now(UTC))
    except psycopg.Error as e:
        print(f"dqkit: check failed to run: {e}", file=sys.stderr)
        return 2
    print(render(results))
    return exit_code(results)


if __name__ == "__main__":
    raise SystemExit(main())
