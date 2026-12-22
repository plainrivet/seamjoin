"""The demo bookings database in the local Docker Postgres: one `visits` table, filled from the generator.

    python -m seamjoin.demo.bookings_db [--database seamjoin_bookings] [--seed 1] [--now 2026-12-01T00:00:00Z]

It creates its own database on the server (never `seamjoin`, `postgres` or a template) and replaces the table in it, so
a second run gives the same rows. The server URL comes from SEAMJOIN_BOOKINGS_SERVER_URL; the default
is the local `docker compose` container, whose password is for that container only.
"""

import argparse
import os
import sys
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg2  # type: ignore[import-untyped]
from psycopg2 import sql

from seamjoin.demo.bookings import VISIT_STATUSES, VISIT_TYPES, generate
from seamjoin.pgerrors import reason

DEFAULT_SERVER_URL = "postgresql://seamjoin:seamjoin_local@127.0.0.1:56432/postgres"
DEFAULT_DATABASE = "seamjoin_bookings"
# Databases the demo never writes to: the product's own, and the server's.
FORBIDDEN_DATABASES = ("seamjoin", "postgres", "template0", "template1")
DEFAULT_NOW = datetime(2026, 12, 1, tzinfo=UTC)

COLUMNS = (
    "id", "client_name", "phone", "email", "address", "starts_at", "type", "status",
    "created_at", "changed_at",
)  # fmt: skip


def _in(values: tuple[str, ...]) -> str:
    return ", ".join("'" + v + "'" for v in values)


CREATE_TABLE = f"""
CREATE TABLE visits (
    id          bigint PRIMARY KEY,
    client_name text NOT NULL,
    phone       text,
    email       text,
    address     text,
    starts_at   timestamptz NOT NULL,
    type        text NOT NULL CHECK (type IN ({_in(VISIT_TYPES)})),
    status      text NOT NULL CHECK (status IN ({_in(VISIT_STATUSES)})),
    created_at  timestamptz NOT NULL,
    changed_at  timestamptz NOT NULL
)
"""


def database_url(server_url: str, database: str) -> str:
    return urlunsplit(urlsplit(server_url)._replace(path=f"/{database}"))


def refuse_database(name: str) -> None:
    if name in FORBIDDEN_DATABASES:
        raise ValueError(f"the bookings demo must not use the {name!r} database")


def create_database(server_url: str, database: str) -> None:
    """Creates the database on the server if it is not there yet."""
    refuse_database(database)
    conn = psycopg2.connect(server_url)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
            if cur.fetchone() is None:
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    finally:
        conn.close()


def load_visits(url: str, visits: list[dict[str, Any]]) -> int:
    """Replaces the `visits` table of the database at `url` with `visits`; returns the row count."""
    conn = psycopg2.connect(url)
    try:
        with conn, conn.cursor() as cur:  # one transaction: all or nothing
            cur.execute("SELECT current_database()")  # the name the server reports, not the URL's
            refuse_database(cur.fetchone()[0])  # before anything is dropped
            cur.execute("DROP TABLE IF EXISTS visits")
            cur.execute(CREATE_TABLE)
            cur.executemany(
                f"INSERT INTO visits ({', '.join(COLUMNS)}) VALUES ({', '.join(['%s'] * len(COLUMNS))})",
                [tuple(v[c] for c in COLUMNS) for v in visits],
            )
            cur.execute("SELECT count(*) FROM visits")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def build(server_url: str, database: str, seed: int, now: datetime) -> int:
    """Creates the database if needed and fills it from the generator; returns the row count."""
    create_database(server_url, database)
    return load_visits(database_url(server_url, database), generate(seed, now)["visits"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database", default=DEFAULT_DATABASE)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--now", default=DEFAULT_NOW.strftime("%Y-%m-%dT%H:%M:%SZ"))
    args = parser.parse_args(argv)
    now = datetime.fromisoformat(args.now)
    server_url = os.environ.get("SEAMJOIN_BOOKINGS_SERVER_URL", DEFAULT_SERVER_URL)
    try:
        rows = build(server_url, args.database, args.seed, now)
    except psycopg2.Error as e:  # its own text can quote a piece of a password
        print(f"SEAMJOIN_BOOKINGS_SERVER_URL: {reason(e)}", file=sys.stderr)
        return 1
    print(f"{rows} visits in database {args.database}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
