"""Failure tests for the Postgres connector against a real Postgres playing the client's database.

The source is its own database per pytest session (next to the one tests/testdb.py makes for
`raw`), so the connector reads across two databases as it does for a client. Oracle: the rows of
the source table, read here with plain SQL, against the rows of `raw`; a test that fails a sync
checks that the difference is 0 or that the run is not ok. Expectations are written by hand.
Needs Postgres from `docker compose up -d` (or SEAMJOIN_TEST_DB_URL) as in test_hubspot_connector.
"""

import itertools
import json
import os
import secrets
import signal
import subprocess
import sys
import traceback
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import hubspot_only
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.state_sync import decompress_state
from psycopg2 import sql
from testdb import ADMIN_URL, HELD, MAINTENANCE_URL

from seamjoin import sync
from seamjoin.config import Config, ConfigError, load
from seamjoin.connectors import postgres
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.connectors.postgres import Source, SyncError
from seamjoin.connectors.postgres import source as source_module
from seamjoin.connectors.postgres.settings import IDENTIFIER
from seamjoin.demo.company import generate
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.meta import Run

pytestmark = pytest.mark.db

DB_URL = ADMIN_URL  # this session's database for raw, meta and the layers
SOURCE_DB = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"  # the "client's" database
SOURCE_URL = urlunsplit(urlsplit(MAINTENANCE_URL)._replace(path=f"/{SOURCE_DB}"))
BASE = datetime(2026, 12, 1, tzinfo=UTC)
SYNC_AT = datetime(2026, 12, 2, tzinfo=UTC)
SYNC_MS = int(SYNC_AT.timestamp() * 1000)  # the sync's upper bound is five minutes before
LATER_MS = SYNC_MS + 3_600_000
SRC = Path(__file__).parent.parent / "src"

COLUMNS = "id, client_name, status, starts_at, changed_at"
TOML = """
[postgres]
url_env = "SEAMJOIN_SOURCE_URL"

[postgres.visits]
key = "id"
changed = "changed_at"
columns = {columns}
"""
TRANSLATE = """
CREATE VIEW core.visits AS
SELECT id::text AS visit_id, client_name, status, status <> 'done' AS is_open
FROM raw.postgres_visits;
"""
# With both sources the matching of people is built, and it reads core.visits: a deployment must
# define it (here the same rows as visits, with no phone or email to match by).
TRANSLATE_NEXT_TO_HUBSPOT = """
CREATE VIEW core.client_deals AS SELECT id AS deal_id, title FROM raw.postgres_deals;
CREATE VIEW core.visits AS
SELECT id AS visit_id, NULL::text AS phone, NULL::text AS email FROM raw.postgres_deals;
"""
VISITS = """
CREATE TABLE visits (
    id bigint PRIMARY KEY, client_name text, status text, starts_at timestamptz,
    changed_at timestamptz NOT NULL
)
"""


@pytest.fixture(scope="session")
def source_database(test_database: None) -> Iterator[None]:
    admin = psycopg2.connect(MAINTENANCE_URL, connect_timeout=3)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(SOURCE_DB)))
    yield
    with admin.cursor() as cur:
        cur.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(SOURCE_DB))
        )
    admin.close()


@pytest.fixture
def src(source_database: None) -> Iterator[Any]:
    """A connection to the source, autocommit, with an empty `public` and a `visits` table."""
    c = psycopg2.connect(SOURCE_URL)
    c.autocommit = True
    with c.cursor() as cur:
        cur.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        cur.execute(VISITS)
    yield c
    c.close()


@pytest.fixture
def conn(test_database: None) -> Iterator[Any]:
    c = psycopg2.connect(DB_URL, connect_timeout=3)
    c.autocommit = True  # a read here must not hold a lock the load's ALTER TABLE waits for
    with c.cursor() as cur:
        cur.execute(
            "DROP SCHEMA IF EXISTS raw CASCADE; DROP SCHEMA IF EXISTS raw_staging CASCADE;"
            " DROP SCHEMA IF EXISTS meta CASCADE"
        )
    yield c
    c.close()


def deployment(tmp_path: Path, toml: str, translate: str, **env: str) -> Config:
    folder = tmp_path / "deployment"
    (folder / "translate").mkdir(parents=True, exist_ok=True)
    (folder / "seamjoin.toml").write_text(
        toml if "timezone" in toml else 'timezone = "UTC"\n' + toml
    )
    (folder / "translate" / "01.sql").write_text(translate)
    return load(
        {
            "SEAMJOIN_DEPLOYMENT": str(folder),
            "SEAMJOIN_DB_URL": DB_URL,
            "SEAMJOIN_SOURCE_URL": SOURCE_URL,
            "SEAMJOIN_PIPELINES_DIR": str(tmp_path / "dlt"),
            **env,
        }
    )


def visits_toml(columns: str = '["client_name", "status", "starts_at"]') -> str:
    return TOML.format(columns=columns)


@pytest.fixture
def config(tmp_path: Path, src: Any) -> Config:
    return deployment(tmp_path, visits_toml(), TRANSLATE)


class Spy(Source):
    """A Source that counts what it reads and can act between pages, to change the source while
    a read is under way, or hide rows from the connector."""

    def __init__(
        self,
        page: int = 1000,
        after_page: Callable[[int], None] | None = None,
        hide: tuple[int, ...] = (),
    ) -> None:
        super().__init__(SOURCE_URL, page)
        self.after_page, self.hide = after_page, hide
        self.read, self.pages = 0, 0
        self.starts: list[Any] = []

    def rows(self, t: Any, start: Any, upper: datetime) -> Iterator[list[dict[str, Any]]]:
        self.starts.append(start)
        for batch in super().rows(t, start, upper):
            batch = [r for r in batch if r[t.key] not in self.hide]
            self.pages += 1
            self.read += len(batch)
            yield batch
            if self.after_page:
                self.after_page(self.pages)


def run(config: Config, spy: Spy | None = None, at_ms: int = SYNC_MS, **clients: Any) -> list[Run]:
    return sync.run(config, now_ms=at_ms, postgres=spy or Spy(), **clients)


def fill(src: Any, n: int, first: int = 1, table: str = "visits") -> None:
    """Rows `first`..`first + n - 1`, row i changed i seconds and 123456 microseconds after BASE."""
    with src.cursor() as cur:
        cur.execute(
            f"INSERT INTO {table} ({COLUMNS}) SELECT i, 'client ' || i, 'booked',"
            " %(base)s + i * interval '1 hour',"
            " %(base)s + i * interval '1 second' + interval '123456 microseconds'"
            " FROM generate_series(%(first)s, %(last)s) i",
            {"base": BASE, "first": first, "last": first + n - 1},
        )


def rows(c: Any, query: str, *args: Any) -> list[tuple[Any, ...]]:
    with c.cursor() as cur:
        cur.execute(query, args)
        return list(cur.fetchall())


def raw_rows(conn: Any, columns: str = COLUMNS) -> list[tuple[Any, ...]]:
    return rows(conn, f"SELECT {columns} FROM raw.postgres_visits ORDER BY id")


def difference(conn: Any, src: Any, columns: str = COLUMNS) -> int:
    """Rows only the source has plus rows only raw has, compared with all their columns."""
    here = Counter(raw_rows(conn, columns))
    there = Counter(rows(src, f"SELECT {columns} FROM visits ORDER BY id"))
    return sum(((here - there) + (there - here)).values())


def meta(conn: Any) -> list[tuple[Any, ...]]:
    """The results of the source's syncs, without the marks of their start (test_sync_state.py)."""
    return rows(
        conn,
        "SELECT source, object, ok, source_count, raw_count, deleted, lost, lost_ids,"
        " refused_empty_source, error FROM meta.sync_runs"
        " WHERE source <> 'seamjoin' AND error IS DISTINCT FROM 'started' ORDER BY id",
    )


def at(second: int, micro: int = 0) -> datetime:
    return BASE + timedelta(seconds=second, microseconds=micro)


def test_first_sync_copies_everything_with_microseconds(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 3)
    runs = run(config)
    assert [(r.source, r.object, r.ok, r.source_count, r.raw_count) for r in runs] == [
        ("postgres", "visits", True, 3, 3)
    ]
    assert raw_rows(conn) == [
        (1, "client 1", "booked", BASE + timedelta(hours=1), at(1, 123456)),
        (2, "client 2", "booked", BASE + timedelta(hours=2), at(2, 123456)),
        (3, "client 3", "booked", BASE + timedelta(hours=3), at(3, 123456)),
    ]
    assert rows(
        conn,
        "SELECT column_name, data_type FROM information_schema.columns"
        " WHERE table_schema = 'raw' AND table_name = 'postgres_visits' AND column_name !~ '^_dlt'"
        " ORDER BY column_name",
    ) == [
        ("changed_at", "timestamp with time zone"),
        ("client_name", "character varying"),
        ("id", "bigint"),
        ("starts_at", "timestamp with time zone"),
        ("status", "character varying"),
    ]
    assert meta(conn) == [("postgres", "visits", True, 3, 3, 0, 0, [], False, None)]
    # the layers were built from the deployment's translation of the table
    assert rows(conn, "SELECT visit_id, client_name FROM core.visits ORDER BY visit_id") == [
        ("1", "client 1"), ("2", "client 2"), ("3", "client 3"),
    ]  # fmt: skip


def test_a_change_during_the_read_is_neither_lost_nor_duplicated(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 6)
    beyond = SYNC_AT - timedelta(minutes=1)  # at or past the upper bound: the next sync's

    def change(pages: int) -> None:
        if pages != 1:  # after the first page (rows 1, 2) has been read
            return
        with src.cursor() as cur:
            cur.execute(
                "UPDATE visits SET client_name = 'new 1', changed_at = %s WHERE id = 1", (beyond,)
            )
            cur.execute(
                "UPDATE visits SET client_name = 'new 4', changed_at = %s WHERE id = 4", (beyond,)
            )
            cur.execute("DELETE FROM visits WHERE id IN (2, 5)")
            cur.execute(
                f"INSERT INTO visits ({COLUMNS}) VALUES (7, 'client 7', 'booked', %s, %s)",
                (beyond, beyond),
            )

    runs = run(config, Spy(page=2, after_page=change))
    assert all(r.ok for r in runs)
    # raw holds what the source held below the bound: row 1 as it was read, rows 2 and 5 gone
    # (2 read and then deleted, 5 deleted unread), row 4 not yet in its new version, row 7 absent
    assert [(r[0], r[1]) for r in raw_rows(conn)] == [
        (1, "client 1"), (3, "client 3"), (6, "client 6"),
    ]  # fmt: skip
    runs = run(config, Spy(page=2), at_ms=LATER_MS)  # the next sync
    assert all(r.ok for r in runs)
    assert difference(conn, src) == 0
    assert [(r[0], r[1]) for r in raw_rows(conn)] == [
        (1, "new 1"), (3, "client 3"), (4, "new 4"), (6, "client 6"), (7, "client 7"),
    ]  # fmt: skip


def test_no_transaction_is_held_while_the_read_waits(conn: Any, src: Any, config: Config) -> None:
    fill(src, 4)
    seen: list[list[tuple[Any, ...]]] = []

    def look(pages: int) -> None:
        seen.append(
            rows(
                src,
                "SELECT state, xact_start IS NULL FROM pg_stat_activity"
                " WHERE application_name = 'seamjoin' AND datname = current_database()",
            )
        )

    run(config, Spy(page=2, after_page=look))
    assert seen[0] == [("idle", True)]  # the connector's one connection, between statements


def test_kill_9_in_the_middle_then_rerun(
    conn: Any, src: Any, config: Config, tmp_path: Path
) -> None:
    fill(src, 300)
    run(config)
    fill(src, 700, first=301)
    child_code = """
import os, sys, time
from seamjoin import sync
from seamjoin.config import load
from seamjoin.connectors.postgres import Source

class Stops(Source):
    def rows(self, t, start, upper):
        for n, batch in enumerate(super().rows(t, start, upper)):
            yield batch
            if n == 1:
                print("READY", flush=True)
                time.sleep(300)

sync.run(load(os.environ), now_ms=int(sys.argv[1]), postgres=Stops(os.environ["SEAMJOIN_SOURCE_URL"], 100))
"""
    env = {
        **os.environ,
        "PYTHONPATH": str(SRC),
        "SEAMJOIN_DEPLOYMENT": str(config.deployment),
        "SEAMJOIN_DB_URL": DB_URL,
        "SEAMJOIN_SOURCE_URL": SOURCE_URL,
        "SEAMJOIN_PIPELINES_DIR": str(config.pipelines_dir),
    }
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(LATER_MS)],
        env=env, stdout=subprocess.PIPE, text=True,
    )  # fmt: skip
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "READY"  # two pages read, the rest not
    os.kill(child.pid, signal.SIGKILL)
    child.wait(timeout=30)
    assert child.returncode == -signal.SIGKILL
    assert len(raw_rows(conn)) == 300  # the killed sync loaded nothing
    runs = run(config, at_ms=LATER_MS)
    assert all(r.ok for r in runs)
    assert difference(conn, src) == 0
    assert len(raw_rows(conn)) == 1000


def test_more_rows_than_a_page_with_one_timestamp(conn: Any, src: Any, config: Config) -> None:
    with src.cursor() as cur:
        cur.execute(
            f"INSERT INTO visits ({COLUMNS}) SELECT i, 'client ' || i, 'booked', %s, %s"
            " FROM generate_series(1, 10050) i",
            (BASE, BASE + timedelta(minutes=1)),
        )
    spy = Spy(page=1000)
    runs = run(config, spy)
    assert all(r.ok for r in runs)
    assert difference(conn, src) == 0
    assert len(raw_rows(conn)) == 10_050
    assert (spy.pages, spy.read) == (11, 10_050)  # ten full pages and one of 50: no row twice
    again = Spy(page=1000)
    run(config, again, at_ms=LATER_MS)
    # the cursor is a time, read from again with >=: every row sharing it is read once more
    assert (again.pages, again.read) == (11, 10_050)


def test_a_rerun_without_changes_reads_only_the_cursor_row(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 50)
    run(config)
    again = Spy()
    runs = run(config, again, at_ms=LATER_MS)
    assert all(r.ok for r in runs)
    assert again.read == 1
    assert again.starts == [at(50, 123456)]  # from the last time read, included


def test_a_change_that_keeps_the_time_of_the_cursor_row_is_read(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    rows(src, "UPDATE visits SET client_name = 'renamed' WHERE id = 5 RETURNING id")
    spy = Spy()
    run(config, spy, at_ms=LATER_MS)
    assert spy.read == 1  # the boundary is included
    assert difference(conn, src) == 0
    assert raw_rows(conn, "id, client_name")[-1] == (5, "renamed")


def test_a_deleted_row_leaves_raw(conn: Any, src: Any, config: Config) -> None:
    fill(src, 5)
    run(config)
    rows(src, "DELETE FROM visits WHERE id IN (2, 4) RETURNING id")
    runs = run(config, at_ms=LATER_MS)
    assert [(r.ok, r.source_count, r.raw_count, r.deleted) for r in runs] == [(True, 3, 3, 2)]
    assert difference(conn, src) == 0
    assert [r[0] for r in raw_rows(conn)] == [1, 3, 5]


def test_an_empty_source_list_deletes_nothing_and_is_not_ok(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    rows(src, "DELETE FROM visits RETURNING id")
    runs = run(config, at_ms=LATER_MS)
    assert [(r.ok, r.refused_empty_source, r.deleted, r.raw_count) for r in runs] == [
        (False, True, 0, 5)
    ]
    assert [r[0] for r in raw_rows(conn)] == [1, 2, 3, 4, 5]
    assert meta(conn)[-1][2:] == (False, 0, 5, 0, 0, [], True, None)


@pytest.mark.parametrize("micro", [0, 900])  # on a millisecond, and a little past one
def test_a_late_commit_with_an_older_time_is_found_and_read(
    micro: int, conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    late = psycopg2.connect(SOURCE_URL)  # a transaction that commits after the cursor passed it
    try:
        with late.cursor() as cur:
            cur.execute(
                f"INSERT INTO visits ({COLUMNS}) VALUES (100, 'late', 'booked', %s, %s)",
                (BASE, at(2, micro)),  # older than rows 3..5
            )
        fill(src, 1, first=6)  # a row after the cursor: the next sync moves the cursor past it
        run(config, at_ms=LATER_MS)
        late.commit()
    finally:
        late.close()
    assert [r[0] for r in raw_rows(conn)] == [1, 2, 3, 4, 5, 6]
    spy = Spy()
    runs = run(config, spy, at_ms=LATER_MS + 1)
    assert [(r.ok, r.lost_ids) for r in runs] == [(True, ())]  # the last check, after the read
    assert meta(conn)[-1][2:9] == (True, 7, 7, 0, 0, [], False)
    # the second read starts at the lost row's time rounded down to the millisecond, any key
    assert spy.starts == [at(6, 123456), at(2)]
    assert difference(conn, src) == 0


def test_a_stale_row_is_found_by_one_microsecond(conn: Any, src: Any, config: Config) -> None:
    fill(src, 5)
    run(config)
    rows(
        src,
        "UPDATE visits SET client_name = 'renamed', changed_at = changed_at + interval"
        " '1 microsecond' WHERE id = 3 RETURNING id",
    )
    spy = Spy()
    assert all(r.ok for r in run(config, spy, at_ms=LATER_MS))
    assert spy.starts[1:] == [at(3, 123000)]  # the first check found it: read again from there
    assert raw_rows(conn, "id, client_name, changed_at")[2] == (3, "renamed", at(3, 123457))
    assert difference(conn, src) == 0


def test_a_row_the_second_read_cannot_find_stays_reported(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    rows(
        src,
        "UPDATE visits SET client_name = 'renamed', changed_at = changed_at + interval '1 second' WHERE id = 3 RETURNING id",
    )
    runs = run(config, Spy(hide=(3,)), at_ms=LATER_MS)
    assert [(r.ok, r.lost_ids) for r in runs] == [(False, ("3",))]
    assert meta(conn)[-1][2:9] == (False, 5, 5, 0, 1, ["3"], False)
    assert raw_rows(conn, "id, client_name")[2] == (3, "client 3")  # stale, and said so


def test_a_full_sync_into_an_empty_raw_restores_the_same_rows(
    conn: Any, src: Any, config: Config, tmp_path: Path
) -> None:
    fill(src, 40)
    run(config)
    before = raw_rows(conn)
    conn.cursor().execute("DROP SCHEMA raw CASCADE")  # a lost backup; also a fresh machine
    other = deployment(tmp_path / "again", visits_toml(), TRANSLATE)
    runs = run(other, at_ms=LATER_MS)
    assert all(r.ok for r in runs)
    assert raw_rows(conn) == before
    assert difference(conn, src) == 0


def test_no_transaction_is_open_while_the_source_is_read(
    conn: Any, src: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # What it held would keep other readers waiting as long as the source takes to answer.
    src.cursor().execute("CREATE TABLE visits2 (LIKE visits INCLUDING ALL)")
    fill(src, 3)
    toml = visits_toml() + visits_toml().split("\n\n", 1)[1].replace("visits", "visits2")
    config = deployment(tmp_path, toml, TRANSLATE)
    run(config)
    src.cursor().execute("DELETE FROM visits WHERE id = 1")  # the check deletes from raw
    seen = []
    real = {"rows": Source.rows, "ids": Source.ids}
    for name, method in real.items():

        def looking(self: Source, *args: Any, name: str = name, method: Any = method) -> Any:
            seen.append((args[0].name, rows(conn, HELD)))
            return method(self, *args)

        monkeypatch.setattr(Source, name, looking)
    run(config, at_ms=LATER_MS)
    assert seen == [(name, []) for name in ("visits", "visits2") * 2]


def test_an_empty_table_still_gives_a_raw_table_and_a_sync(
    conn: Any, src: Any, config: Config
) -> None:
    runs = run(config)
    assert [(r.ok, r.source_count, r.raw_count) for r in runs] == [(True, 0, 0)]
    assert raw_rows(conn) == []
    fill(src, 2)
    assert all(r.ok for r in run(config, at_ms=LATER_MS))
    assert difference(conn, src) == 0


def test_an_added_column_backfills_existing_rows_once(
    conn: Any, src: Any, config: Config, tmp_path: Path
) -> None:
    fill(src, 20)
    first = Spy()
    run(config, first)
    assert first.read == 20
    narrow = deployment(tmp_path, visits_toml('["client_name"]'), TRANSLATE)
    spy = Spy()
    run(narrow, spy, at_ms=LATER_MS)
    assert spy.read == 20  # the columns differ from the last read's: every row once
    assert [
        c
        for (c,) in rows(
            conn,
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw'"
            " AND table_name = 'postgres_visits' AND column_name !~ '^_dlt'",
        )
    ].count("status") == 1  # the wide column stays in raw
    wide = deployment(tmp_path, visits_toml('["client_name", "status", "starts_at"]'), TRANSLATE)
    rows(src, "UPDATE visits SET status = 'done' WHERE id <= 3 RETURNING id")  # no new time
    spy = Spy()
    run(wide, spy, at_ms=LATER_MS + 1)
    assert spy.read == 20
    assert [r[0] for r in raw_rows(conn, "status")[:4]] == ["done", "done", "done", "booked"]
    spy = Spy()
    run(wide, spy, at_ms=LATER_MS + 2)
    assert spy.read == 1  # once


def test_the_connection_is_read_only_and_limited(src: Any) -> None:
    fill(src, 2)
    with closing(Source(SOURCE_URL).connect()) as c, c.cursor() as cur:
        for statement in (
            "INSERT INTO visits (id, changed_at) VALUES (9, now())",
            "UPDATE visits SET client_name = 'x'",
            "DELETE FROM visits",
            "CREATE TABLE other (id int)",
        ):
            with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
                cur.execute(statement)
        cur.execute(
            "SELECT current_setting('statement_timeout'),"
            " current_setting('idle_in_transaction_session_timeout'),"
            " current_setting('application_name'), current_setting('TimeZone')"
        )
        assert cur.fetchone() == ("2min", "1min", "seamjoin", "UTC")
    assert rows(src, "SELECT count(*) FROM visits") == [(2,)]


def test_reserved_words_as_names_are_quoted(conn: Any, src: Any, tmp_path: Path) -> None:
    with src.cursor() as cur:
        cur.execute(
            'CREATE TABLE "order" (id bigint PRIMARY KEY, "group" text, "end" timestamptz NOT NULL)'
        )
        cur.execute("INSERT INTO \"order\" VALUES (1, 'a', %s), (2, 'b', %s)", (BASE, BASE))
    toml = (
        '[postgres]\nurl_env = "SEAMJOIN_SOURCE_URL"\n[postgres.order]\nkey = "id"\n'
        'changed = "end"\ncolumns = ["group"]\n'
    )
    translate = 'CREATE VIEW core.orders AS SELECT id, "group", "end" FROM raw.postgres_order;'
    config = deployment(tmp_path, toml, translate)
    runs = run(config)
    assert [(r.ok, r.object, r.source_count) for r in runs] == [(True, "order", 2)]
    assert rows(conn, 'SELECT id, "group" FROM raw.postgres_order ORDER BY id') == [
        (1, "a"), (2, "b"),
    ]  # fmt: skip


def test_a_table_named_deals_does_not_meet_hubspots(conn: Any, src: Any, tmp_path: Path) -> None:
    with src.cursor() as cur:
        cur.execute(
            "CREATE TABLE deals (id bigint PRIMARY KEY, title text, changed_at timestamptz NOT NULL)"
        )
        cur.execute("INSERT INTO deals VALUES (1, 'one', %s), (2, 'two', %s)", (BASE, BASE))
    company = generate(1, datetime(2026, 12, 1, tzinfo=UTC))
    state = HubSpotState.from_company(company, SYNC_AT - timedelta(days=1))
    toml = (hubspot_only() / "seamjoin.toml").read_text() + (
        '\n[postgres]\nurl_env = "SEAMJOIN_SOURCE_URL"\n[postgres.deals]\nkey = "id"\n'
        'changed = "changed_at"\ncolumns = ["title"]\n'
        '[phones]\ncountry_code = "380"\ntrunk_prefix = "0"\nnational_digits = [9]\n'
    )
    with serve(state, "test-token") as base:
        config = deployment(
            tmp_path, toml, TRANSLATE_NEXT_TO_HUBSPOT,
            SEAMJOIN_HUBSPOT_TOKEN="test-token", SEAMJOIN_HUBSPOT_BASE_URL=base,
        )  # fmt: skip
        hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01)
        runs = sync.run(config, now_ms=SYNC_MS, hub=hub, postgres=Spy())
    assert [(r.source, r.object, r.ok) for r in runs] == [
        ("hubspot", "contacts", True), ("hubspot", "deals", True), ("postgres", "deals", True),
    ]  # fmt: skip
    assert rows(conn, "SELECT id, title FROM raw.postgres_deals ORDER BY id") == [
        (1, "one"), (2, "two"),
    ]  # fmt: skip
    hubspot_ids = {i for (i,) in rows(conn, "SELECT id FROM raw.hubspot_deals")}
    assert hubspot_ids == {i for i, r in state.records["deals"].items() if not r.archived}
    assert rows(
        conn,
        "SELECT DISTINCT pipeline_name FROM raw._dlt_pipeline_state ORDER BY 1",
    ) == [("seamjoin_hubspot",), ("seamjoin_postgres",)]


CASES: dict[str, tuple[str, tuple[str, ...]]] = {
    "missing table": ("DROP TABLE visits", ("visits", "not found")),
    "missing column": ("ALTER TABLE visits DROP COLUMN status", ("visits", "status", "missing")),
    "change time without zone": (
        "ALTER TABLE visits ALTER changed_at TYPE timestamp",
        ("visits", "changed_at", "timestamp without time zone"),
    ),
    "change time of another type": (
        "ALTER TABLE visits ALTER changed_at TYPE date",
        ("visits", "changed_at", "date"),
    ),
    "read column without zone": (
        "ALTER TABLE visits ALTER starts_at TYPE timestamp",
        ("visits", "starts_at", "timestamp without time zone", "time zone"),
    ),
    "read column of an unsupported type": (
        "ALTER TABLE visits ALTER status TYPE jsonb USING to_jsonb(status)",
        ("visits", "status", "jsonb", "not read"),
    ),
    "numeric column": (
        "ALTER TABLE visits ALTER status TYPE numeric USING 1",
        ("visits", "status", "numeric", "not read"),
    ),
    "key is not unique": (
        "ALTER TABLE visits DROP CONSTRAINT visits_pkey",
        ("visits", "id", "not a primary key"),
    ),
    "key can be null": (
        (
            "ALTER TABLE visits DROP CONSTRAINT visits_pkey;"
            " ALTER TABLE visits ALTER id DROP NOT NULL; CREATE UNIQUE INDEX ON visits (id)"
        ),
        ("visits", "id", "not a primary key"),
    ),
    "change time can be null": (
        "ALTER TABLE visits ALTER changed_at DROP NOT NULL",
        ("visits", "changed_at", "allows NULL"),
    ),
    "key unique for some rows only": (
        (
            "DROP TABLE visits; CREATE TABLE visits (id bigint NOT NULL, client_name text,"
            " status text, starts_at timestamptz, changed_at timestamptz NOT NULL);"
            " CREATE UNIQUE INDEX ON visits (id) WHERE id > 1"
        ),
        ("visits", "id", "not a primary key"),
    ),
    "key unique together with another column": (
        (
            "DROP TABLE visits; CREATE TABLE visits (id bigint NOT NULL, client_name text,"
            " status text, starts_at timestamptz, changed_at timestamptz NOT NULL);"
            " CREATE UNIQUE INDEX ON visits (id, status)"
        ),
        ("visits", "id", "not a primary key"),
    ),
    "key of an unsupported type": (
        (
            "ALTER TABLE visits DROP CONSTRAINT visits_pkey;"
            " ALTER TABLE visits ALTER id TYPE date USING date '2026-01-01' + id::int;"
            " ALTER TABLE visits ADD PRIMARY KEY (id)"
        ),
        ("visits", "id", "date"),
    ),
}


@pytest.mark.parametrize("breakage", CASES)
def test_a_source_that_is_not_as_configured_fails_before_anything_is_loaded(
    breakage: str, conn: Any, src: Any, config: Config
) -> None:
    fill(src, 3)
    statement, words = CASES[breakage]
    rows(src, statement + " ; SELECT 1")
    with pytest.raises(SyncError) as error:
        run(config)
    assert all(w in str(error.value) for w in words), str(error.value)
    assert rows(conn, "SELECT to_regclass('raw.postgres_visits')") == [(None,)]  # nothing loaded
    assert meta(conn) == [("postgres", "visits", False, 0, 0, 0, 0, [], False, "SyncError")]


def test_a_column_dropped_between_syncs_names_the_table_and_the_column(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 3)
    run(config)
    rows(src, "ALTER TABLE visits DROP COLUMN client_name; SELECT 1")
    fill_after = (
        "INSERT INTO visits (id, status, starts_at, changed_at) VALUES (4, 'x', now(), now())"
    )
    src.cursor().execute(fill_after)
    with pytest.raises(SyncError, match=r"table visits: column client_name missing"):
        run(config, at_ms=LATER_MS)
    assert [r[0] for r in raw_rows(conn)] == [1, 2, 3]  # nothing of the failed sync is in raw
    assert meta(conn)[-1] == ("postgres", "visits", False, 0, 0, 0, 0, [], False, "SyncError")


def test_one_failing_table_marks_every_table_and_names_itself(
    conn: Any, src: Any, tmp_path: Path
) -> None:
    fill(src, 3)
    toml = visits_toml() + '[postgres.rooms]\nkey = "id"\nchanged = "changed_at"\ncolumns = []\n'
    with pytest.raises(SyncError, match="table rooms: not found"):
        run(deployment(tmp_path, toml, TRANSLATE))
    assert [(r[1], r[2], r[9]) for r in meta(conn)] == [
        ("visits", False, "SyncError"),
        ("rooms", False, "SyncError"),
    ]


@pytest.mark.parametrize(
    ("toml", "message"),
    [
        (TOML.replace('url_env = "SEAMJOIN_SOURCE_URL"', ""), "needs url_env"),
        (
            TOML.replace("SEAMJOIN_SOURCE_URL", "SEAMJOIN_NO_SUCH_URL"),
            "missing setting: SEAMJOIN_NO_SUCH_URL",
        ),
        ('[postgres]\nurl_env = "SEAMJOIN_SOURCE_URL"\n', "lists no table"),
        (TOML.replace("visits", "Visits"), "table name [postgres.Visits]"),
        (TOML.replace('key = "id"\n', ""), "takes key, changed and columns"),
        (TOML.replace('key = "id"', 'key = "id"\nextra = 1'), "unknown: extra"),
        (TOML.replace('key = "id"', 'key = "id; DROP"'), "[postgres.visits] key must be lowercase"),
        (TOML.replace("{columns}", '["a", "b-c"]'), "column 'b-c'"),
        (TOML.replace("{columns}", '"a"'), "columns must be a list"),
    ],
)
def test_a_wrong_setting_is_named_before_anything_is_written(
    toml: str, message: str, tmp_path: Path, conn: Any
) -> None:
    config = deployment(tmp_path, toml.replace("{columns}", "[]"), TRANSLATE)
    with pytest.raises(ConfigError, match=message.replace("[", r"\[").replace("]", r"\]")):
        postgres.check(config)
    with pytest.raises(ConfigError):
        sync.run(config, now_ms=SYNC_MS)
    assert rows(conn, "SELECT to_regclass('meta.sync_runs')") == [(None,)]


def chain(exc: BaseException) -> str:
    return "".join(traceback.format_exception(exc))


def test_the_password_is_in_no_error_log_or_meta(
    conn: Any, src: Any, config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    secret = "pw-4f9a-unlikely"
    for url in (
        f"postgresql://reader:{secret}@127.0.0.1:1/nodb",  # refused
        f"postgresql://reader:{secret}@127.0.0.1:notaport/nodb",  # not a URL psycopg2 reads
    ):
        wrong = deployment(tmp_path, visits_toml(), TRANSLATE, SEAMJOIN_SOURCE_URL=url)
        with pytest.raises(SyncError) as error:
            sync.run(wrong, now_ms=SYNC_MS)
        assert secret not in chain(error.value) and secret not in repr(error.value)
        assert str(error.value) == "postgres source: cannot connect (OperationalError)"
        assert secret not in repr(wrong) and secret not in repr(Source(url))
    assert secret not in "".join(str(r) for r in rows(conn, "SELECT m::text FROM meta.sync_runs m"))
    captured = capsys.readouterr()
    assert secret not in caplog.text + captured.out + captured.err
    assert meta(conn)[-1][9] == "SyncError"


def test_the_pattern_accepts_only_names_dlt_leaves_alone() -> None:
    normalise = NamingConvention().normalize_identifier
    names = ["".join(t) for n in range(1, 7) for t in itertools.product("ab1_", repeat=n)]
    names += ["7a", "a7", "a_7", "a_7b", "7"]
    longest = ["a" * 54, "_".join(["ab"] * 18)]
    accepted = [n for n in names + longest if IDENTIFIER.fullmatch(n)]
    assert len(accepted) > 100 and longest[0] in accepted and longest[1] in accepted
    for name in accepted:
        assert normalise(name) == name == normalise(name).lower()
        assert normalise(f"postgres_{name}") == f"postgres_{name}"
    refused = [n for n in names if not IDENTIFIER.fullmatch(n)]
    assert {"a_", "a__b", "_a", "7a"} <= set(refused)  # what dlt would rewrite, or not a name
    assert not IDENTIFIER.fullmatch("a" * 55)


@pytest.mark.parametrize(
    ("toml", "message"),
    [
        (TOML.replace("visits", "visits_"), "table name [postgres.visits_]"),
        (TOML.replace('"id"', '"id_"', 1), "key must be lowercase letters"),
        (TOML.replace("{columns}", '["a__b"]'), "column 'a__b'"),
    ],
)
def test_names_dlt_would_rewrite_and_the_name_sync_are_refused(
    toml: str, message: str, tmp_path: Path
) -> None:
    config = deployment(tmp_path, toml.replace("{columns}", "[]"), TRANSLATE)
    with pytest.raises(ConfigError, match=message.replace("[", r"\[").replace("]", r"\]")):
        postgres.check(config)


@pytest.mark.parametrize("empty_at_first", [False, True])
def test_another_database_under_the_same_name_is_read_from_the_start(
    conn: Any, src: Any, config: Config, monkeypatch: pytest.MonkeyPatch, empty_at_first: bool
) -> None:
    fill(src, 3)
    assert all(r.ok for r in run(config))
    with src.cursor() as cur:  # the same keys and times, other people
        cur.execute("UPDATE visits SET client_name = 'other ' || id")
    monkeypatch.setattr(Spy, "place", lambda _: "elsewhere")
    if empty_at_first:  # its dump is restored after one sync
        with src.cursor() as cur:
            cur.execute("CREATE TABLE dump AS TABLE visits")
            cur.execute("TRUNCATE visits")
        assert any(r.refused_empty_source for r in run(config))
        with src.cursor() as cur:
            cur.execute("INSERT INTO visits SELECT * FROM dump")
            cur.execute("DROP TABLE dump")
    assert all(r.ok for r in run(config))
    names = rows(conn, "SELECT client_name FROM raw.postgres_visits ORDER BY id")
    assert names == [("other 1",), ("other 2",), ("other 3",)]
    assert Source("postgresql://u:p@h/a").place() != Source("postgresql://u:p@h/b").place()


def test_a_policy_that_hides_rows_stops_the_sync_and_deletes_nothing(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    assert all(r.ok for r in run(config))
    reader = f"seamjoin_mcp_t_{os.getpid()}_{secrets.token_hex(3)}"
    spy = Spy()
    spy._url = SOURCE_URL.replace(str(urlsplit(SOURCE_URL).username), reader, 1)
    with src.cursor() as cur:
        password = urlsplit(SOURCE_URL).password
        cur.execute(f"CREATE ROLE {reader} LOGIN PASSWORD %s", (password,))
        try:
            cur.execute(f"GRANT USAGE ON SCHEMA public TO {reader}")
            cur.execute(f"GRANT SELECT ON visits TO {reader}")
            assert all(r.ok for r in run(config, spy))
            cur.execute("ALTER TABLE visits ENABLE ROW LEVEL SECURITY")
            cur.execute("CREATE POLICY part ON visits USING (id < 3)")
            with pytest.raises(PipelineStepFailed, match='security policy for table "visits"'):
                run(config, spy)
        finally:
            cur.execute(f"DROP OWNED BY {reader}; DROP ROLE {reader}")
    assert rows(conn, "SELECT count(*) FROM raw.postgres_visits") == [(5,)]


@pytest.mark.parametrize("ahead, lost", [(timedelta(hours=2), ("2", "3")), (timedelta(0), ())])
def test_a_row_dated_in_the_future_is_reported_until_it_is_read(
    conn: Any, src: Any, tmp_path: Path, ahead: timedelta, lost: tuple[str, ...]
) -> None:
    fill(src, 2)
    config = deployment(tmp_path, visits_toml(), TRANSLATE)
    assert all(r.ok for r in run(config))
    at = datetime.now(UTC) + ahead
    with src.cursor() as cur:
        cur.execute("UPDATE visits SET changed_at = %s WHERE id = 2", (at,))
        cur.execute("INSERT INTO visits (id, changed_at) VALUES (3, %s)", (at,))
    (visits,) = [r for r in run(config) if r.object == "visits"]
    assert visits.lost_ids == lost and visits.ok == (not lost)


def test_a_number_json_cannot_hold_arrives_empty_and_stops_nothing(
    conn: Any, src: Any, tmp_path: Path
) -> None:
    fill(src, 3)
    with src.cursor() as cur:
        cur.execute("ALTER TABLE visits ADD COLUMN hours double precision DEFAULT 1.5")
        cur.execute("UPDATE visits SET hours = 'NaN' WHERE id = 1")
        cur.execute("UPDATE visits SET hours = '-Infinity' WHERE id = 2")
    columns = '["client_name", "status", "starts_at", "hours"]'
    assert all(r.ok for r in run(deployment(tmp_path, visits_toml(columns), TRANSLATE)))
    held = rows(conn, "SELECT id, hours FROM raw.postgres_visits ORDER BY id")
    assert held == [(1, None), (2, None), (3, 1.5)]


def test_the_state_holds_no_key_of_a_row(conn: Any, src: Any, config: Config) -> None:
    fill(src, 4)
    with src.cursor() as cur:  # the newest row: the cursor stands on it
        cur.execute(
            f"INSERT INTO visits ({COLUMNS}) VALUES (987654321, 'gone', 'booked', %s, %s)",
            (BASE, at(60)),
        )

    def held() -> str:
        remote = [
            json.dumps(decompress_state(state))
            for (state,) in rows(conn, "SELECT state FROM raw._dlt_pipeline_state")
        ]
        assert remote and "cursor" in "".join(remote)  # the state was found and decoded
        return "".join(remote)

    run(config)
    assert "987654321" not in held()
    rows(src, "DELETE FROM visits WHERE id = 987654321 RETURNING id")
    runs = run(config, at_ms=LATER_MS)
    assert [(r.ok, r.deleted) for r in runs] == [(True, 1)]
    assert [r[0] for r in raw_rows(conn)] == [1, 2, 3, 4]
    assert "987654321" not in held()


def test_a_time_moved_backwards_is_stale_and_read_again(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    rows(
        src,
        "UPDATE visits SET client_name = 'earlier', changed_at = changed_at - interval '1 hour'"
        " WHERE id = 3 RETURNING id",
    )
    spy = Spy()
    assert all(r.ok for r in run(config, spy, at_ms=LATER_MS))
    assert spy.starts[1:] == [at(3, 123000) - timedelta(hours=1)]  # the first check found it
    assert raw_rows(conn, "id, client_name, changed_at")[2] == (
        3, "earlier", BASE - timedelta(hours=1) + timedelta(seconds=3, microseconds=123456),
    )  # fmt: skip
    assert difference(conn, src) == 0


def test_a_row_exactly_at_the_upper_bound_belongs_to_the_next_sync(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 3)
    bound = SYNC_AT - timedelta(minutes=5)
    with src.cursor() as cur:
        cur.execute(
            f"INSERT INTO visits ({COLUMNS}) VALUES (50, 'at the bound', 'booked', %s, %s)",
            (BASE, bound),
        )
    runs = run(config)
    assert [(r.ok, r.lost_ids, r.source_count, r.raw_count) for r in runs] == [(True, (), 4, 3)]
    assert [r[0] for r in raw_rows(conn)] == [1, 2, 3]
    assert all(r.ok for r in run(config, at_ms=SYNC_MS + 1))  # a millisecond later: it is below
    assert difference(conn, src) == 0


def test_an_index_that_failed_to_build_does_not_make_a_key(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 3)
    with src.cursor() as cur:
        cur.execute("ALTER TABLE visits DROP CONSTRAINT visits_pkey")
        cur.execute(f"INSERT INTO visits ({COLUMNS}) VALUES (1, 'twice', 'booked', now(), now())")
    with pytest.raises(psycopg2.errors.UniqueViolation):
        src.cursor().execute("CREATE UNIQUE INDEX CONCURRENTLY visits_id ON visits (id)")
    assert rows(
        src, "SELECT indisvalid FROM pg_index WHERE indexrelid = 'visits_id'::regclass"
    ) == [(False,)]  # left behind, invalid
    with pytest.raises(SyncError, match="table visits: key id is not a primary key"):
        run(config)
    assert rows(conn, "SELECT to_regclass('raw.postgres_visits')") == [(None,)]


def test_the_connection_asks_for_tcp_keepalives(src: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}
    real = psycopg2.connect

    def spy(*args: Any, **kwargs: Any) -> Any:
        seen.update(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(source_module.psycopg2, "connect", spy)
    with closing(Source(SOURCE_URL).connect()):
        pass
    assert {k: v for k, v in seen.items() if k.startswith("keepalives")} == {
        "keepalives": 1, "keepalives_idle": 30, "keepalives_interval": 10, "keepalives_count": 3,
    }  # fmt: skip


REFUSE_LOAD = "ALTER TABLE raw.postgres_visits ADD CONSTRAINT refuse CHECK (id <= 5)"


def test_a_refused_load_is_read_again_by_the_next_sync(conn: Any, src: Any, config: Config) -> None:
    fill(src, 5)
    run(config)
    fill(src, 5, first=6)
    conn.cursor().execute(REFUSE_LOAD)
    with pytest.raises(Exception, match="refuse"):
        run(config, at_ms=LATER_MS)  # extracted and normalised, not loaded
    assert len(raw_rows(conn)) == 5
    # still refused; sync.py records its tables not ok, as for the objects of any connector
    spy = Spy()
    with pytest.raises(Exception, match="refuse"):
        run(config, spy, at_ms=LATER_MS + 1)
    assert spy.starts != []  # read again
    assert meta(conn)[-1] == (
        "postgres",
        "visits",
        False,
        0,
        0,
        0,
        0,
        [],
        False,
        "SyncFailed",
    )
    conn.cursor().execute("ALTER TABLE raw.postgres_visits DROP CONSTRAINT refuse")
    runs = run(config, at_ms=LATER_MS + 2)
    assert all(r.ok for r in runs)
    assert difference(conn, src) == 0
    assert len(raw_rows(conn)) == 10


def forget(conn: Any, config: Config, message: str) -> None:
    """The recovery the error message gives, step by step."""
    for step in (
        "DROP TABLE raw.postgres_visits CASCADE",
        "DROP TABLE IF EXISTS raw_staging.postgres_visits",
        "DELETE FROM meta.layers",
        "DELETE FROM raw._dlt_pipeline_state WHERE pipeline_name = 'seamjoin_postgres'",
        "DELETE FROM raw._dlt_version WHERE schema_name = 'seamjoin_postgres'",
        "DELETE FROM raw_staging._dlt_version WHERE schema_name = 'seamjoin_postgres'",
    ):
        assert step in message
        if step.startswith(("DROP", "DELETE")):
            conn.cursor().execute(step)


def test_a_changed_key_stops_before_anything_is_extracted(
    conn: Any, src: Any, config: Config, tmp_path: Path
) -> None:
    fill(src, 5)
    with src.cursor() as cur:
        cur.execute("ALTER TABLE visits ADD COLUMN code text")
        cur.execute("UPDATE visits SET code = 'ref-' || id")
        cur.execute("ALTER TABLE visits ALTER code SET NOT NULL")
        cur.execute("ALTER TABLE visits ADD UNIQUE (code)")
    columns = '["client_name", "status", "starts_at", "code"]'
    both = deployment(tmp_path, visits_toml(columns), TRANSLATE)
    run(both)
    swapped_toml = visits_toml(columns).replace('key = "id"', 'key = "code"')
    swapped = deployment(tmp_path, swapped_toml, TRANSLATE.replace("id::text", "code"))
    spy = Spy()
    with pytest.raises(SyncError) as error:
        run(swapped, spy, at_ms=LATER_MS)
    message = str(error.value)
    assert (
        "table visits: key code in seamjoin.toml, but raw.postgres_visits is keyed by id" in message
    )
    assert spy.starts == []  # nothing extracted
    rows(
        src,
        "UPDATE visits SET client_name = 'edited', changed_at = changed_at + interval '1 hour'"
        " WHERE id = 2 RETURNING 1",
    )
    assert all(r.ok for r in run(both, at_ms=LATER_MS + 3_600_000))  # put back: it works
    assert difference(conn, src, "id, client_name, status, starts_at, changed_at, code") == 0
    with pytest.raises(SyncError):
        run(swapped, at_ms=LATER_MS + 3_600_001)
    forget(conn, config, message)
    assert all(r.ok for r in run(swapped, at_ms=LATER_MS + 3_600_002))
    assert rows(conn, "SELECT code FROM raw.postgres_visits ORDER BY code")[0] == ("ref-1",)
    assert rows(
        conn,
        "SELECT attname FROM pg_attribute WHERE attrelid = 'raw.postgres_visits'::regclass"
        " AND attnum > 0 AND attnotnull AND attname NOT LIKE '\\_dlt%%'",
    ) == [("code",)]


def test_a_changed_column_type_stops_before_anything_is_extracted(
    conn: Any, src: Any, config: Config
) -> None:
    fill(src, 5)
    run(config)
    rows(src, "UPDATE visits SET changed_at = changed_at + interval '1 hour' RETURNING 1")
    src.cursor().execute("ALTER TABLE visits ALTER status TYPE integer USING 1")
    spy = Spy()
    with pytest.raises(SyncError) as error:
        run(config, spy, at_ms=LATER_MS)
    message = str(error.value)
    assert (
        "table visits: column status is read as bigint but raw.postgres_visits holds it as"
        in message
    )
    assert "character varying" in message
    assert spy.starts == []
    assert raw_rows(conn, "status")[0] == ("booked",)  # raw is as it was: nothing converted
    src.cursor().execute("ALTER TABLE visits ALTER status TYPE text")  # put back: it works
    assert all(r.ok for r in run(config, at_ms=LATER_MS + 1))
    assert difference(conn, src) == 0
    src.cursor().execute("ALTER TABLE visits ALTER status TYPE integer USING 1")
    with pytest.raises(SyncError) as again:
        run(config, at_ms=LATER_MS + 2)
    forget(conn, config, str(again.value))
    # the deployment's translation no longer compares the column with text
    plain = TRANSLATE.replace("status <> 'done'", "true")
    config = deployment(Path(str(config.deployment)).parent, visits_toml(), plain)
    assert all(r.ok for r in run(config, at_ms=LATER_MS + 3))
    assert raw_rows(conn, "status") == [(1,)] * 5
    assert rows(
        conn,
        "SELECT format_type(atttypid, NULL) FROM pg_attribute"
        " WHERE attrelid = 'raw.postgres_visits'::regclass AND attname = 'status'",
    ) == [("bigint",)]
