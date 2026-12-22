import os
import re
from collections.abc import Iterator
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from psycopg2 import sql
from quiet_report import pytest_runtest_makereport  # noqa: F401 - the hook, for live and eval
from testdb import DB, MAINTENANCE_URL, MCP, SYNC

import seamjoin  # noqa: F401 - before any test imports dlt, as in every command: it sets dlt up

# Names testdb gives: seamjoin_t_<pid>_<hex>, seamjoin_sync_t_<pid>_<hex>, seamjoin_mcp_t_<pid>_<hex>
LEFTOVER = re.compile(r"seamjoin_(?:sync_|mcp_)?t_(\d+)_[0-9a-f]+")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _drop_leftovers(cur: Any) -> None:
    """Databases and roles of earlier sessions whose process is gone (killed before its
    teardown). Same machine only: a pid is checked here, not on the host that ran it."""
    for kind, query in (
        ("DATABASE", "SELECT datname FROM pg_database WHERE datname LIKE 'seamjoin\\_t\\_%'"),
        ("ROLE", "SELECT rolname FROM pg_roles WHERE rolname LIKE 'seamjoin\\_%t\\_%'"),
    ):
        cur.execute(query)
        for (name,) in cur.fetchall():
            m = LEFTOVER.fullmatch(name)
            if not m or _alive(int(m.group(1))):
                continue
            force = " WITH (FORCE)" if kind == "DATABASE" else ""
            try:
                cur.execute(
                    sql.SQL(f"DROP {kind} IF EXISTS {{}}{force}").format(sql.Identifier(name))
                )
            except psycopg2.Error:
                pass  # best effort: the next session tries again


@pytest.fixture(scope="session")
def test_database() -> Iterator[None]:
    """Creates this session's database and roles and drops them at the end. Without Postgres,
    or without the right to create databases and roles, the tests that need them skip."""
    try:
        c = psycopg2.connect(MAINTENANCE_URL, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("no Postgres: run `docker compose up -d`")
    c.autocommit = True
    made: list[tuple[str, str]] = []  # dropped at the end, and only these: no right to others
    try:
        with c.cursor() as cur:
            _drop_leftovers(cur)
            try:
                for kind, name in (("DATABASE", DB), ("ROLE", SYNC), ("ROLE", MCP)):
                    # roles.setup gives the roles LOGIN and a password
                    cur.execute(sql.SQL(f"CREATE {kind} {{}}").format(sql.Identifier(name)))
                    made.append((kind, name))
            except psycopg2.errors.InsufficientPrivilege as e:
                _drop(cur, made)
                pytest.skip(f"cannot create a test database or role ({type(e).__name__})")
        yield
        with c.cursor() as cur:
            _drop(cur, made)
    finally:
        c.close()


def _drop(cur: Any, made: list[tuple[str, str]]) -> None:
    for kind, name in made:
        force = " WITH (FORCE)" if kind == "DATABASE" else ""
        cur.execute(sql.SQL(f"DROP {kind} IF EXISTS {{}}{force}").format(sql.Identifier(name)))
