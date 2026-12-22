"""Reading the client's Postgres. Everything that knows the source's catalog, paging and limits
is in this file.

- The connection is read-only for its whole session (`default_transaction_read_only`, set in the
  connection options, so a write fails with Postgres's own error), autocommit (each read is one
  statement: no transaction stays open between pages, and `idle_in_transaction_session_timeout`
  has nothing to cut), and carries `statement_timeout`, the idle timeout, `application_name`
  and TCP keepalives (see KEEPALIVES).
  A role without write rights is still the better guard: a session setting can be changed by
  whoever runs SQL on it, and this code runs only its own statements.
- Rows are read by keyset on (change time, key) with the bound `changed < upper`, never OFFSET.
  Timestamps stay `datetime`s with microseconds from the cursor to the comparison; rounding to
  milliseconds happens only where the sync's own millisecond clock enters (the bound, and the
  start of a second read, which is rounded down).
- Before anything is read, `check` compares the config with the catalog.

Limits: the key list of a table is one statement, held in memory, so a table too large to list
within `statement_timeout` fails every sync; one failing table fails the whole source (the sync
raises, every table is marked not ok); a table or column taken out of seamjoin.toml stays in
`raw` as it was, `status` no longer shows it, and a view over it keeps reading the old rows.
Not covered: a primary key of more than one column; schemas other than the search path's; dates and
times psycopg2 cannot read (`infinity`, years past 9999); a source table renamed while a sync runs.
"""

import math
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime
from typing import Any

import psycopg2  # type: ignore[import-untyped]
from psycopg2 import sql

from seamjoin.config import SyncError, place
from seamjoin.connectors.postgres.settings import Table
from seamjoin.pgerrors import reason

STATEMENT_TIMEOUT_MS = 120_000  # an estimate: one page or the id list of a table, not measured
IDLE_TIMEOUT_MS = 60_000  # nothing here sits idle in a transaction; a guard against a leak
PAGE = 5000
APPLICATION_NAME = "seamjoin"
# TCP keepalives: a network that died while a statement runs ends the connection after about
# 30 + 3 * 10 seconds instead of blocking until the OS gives up (an estimate; set by libpq, not
# measured against a dead network here).
KEEPALIVES = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}

# Postgres's name of a type (format_type without a length) -> dlt's. Anything else is an error
# naming the column: a conversion nobody asked for could change values quietly.
TYPES = {
    "text": "text",
    "character varying": "text",
    "character": "text",
    "uuid": "text",  # psycopg2 returns it as a string
    "smallint": "bigint",
    "integer": "bigint",
    "bigint": "bigint",
    "boolean": "bool",
    "date": "date",
    "timestamp with time zone": "timestamp",
    "double precision": "double",
    "real": "double",
}
KEY_TYPES = ("text", "character varying", "character", "uuid", "smallint", "integer", "bigint")
CHANGED_TYPE = "timestamp with time zone"

CATALOG = """
SELECT a.attname, format_type(a.atttypid, NULL), a.attnotnull,
       EXISTS (SELECT 1 FROM pg_index i
               WHERE i.indrelid = a.attrelid AND i.indisunique AND i.indisvalid
                 AND i.indpred IS NULL AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum)
FROM pg_attribute a
WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
"""


def _finite(value: Any) -> Any:
    """NaN and infinity become an empty value: JSON, which carries the rows, has no word for them."""
    return None if isinstance(value, float) and not math.isfinite(value) else value


class Source:
    def __init__(self, url: str, page: int = PAGE) -> None:
        self._url = url  # holds the password: never in a message, a repr or meta
        self.page = page

    def place(self) -> str:
        return place(self._url)

    def __repr__(self) -> str:
        return "Source()"

    def connect(self) -> Any:
        # row_security=off: Postgres refuses to read a table whose policy hides rows from this
        # role. Otherwise the hidden rows would look deleted, and the copy would lose them.
        options = (
            f"-c default_transaction_read_only=on -c statement_timeout={STATEMENT_TIMEOUT_MS}"
            f" -c idle_in_transaction_session_timeout={IDLE_TIMEOUT_MS} -c TimeZone=UTC -c row_security=off"
        )
        try:
            conn = psycopg2.connect(
                self._url,
                application_name=APPLICATION_NAME,
                options=options,
                connect_timeout=10,
                **KEEPALIVES,
            )
        except psycopg2.Error as e:  # the class only: a message can echo parts of the URL
            raise SyncError(f"postgres source: cannot connect ({type(e).__name__})") from None
        conn.autocommit = True
        return conn

    def check(self, tables: tuple[Table, ...]) -> dict[str, dict[str, str]]:
        """Each table and column of the config exists, with a type seamjoin reads, and the key
        is unique and not null. Returns, per table, dlt's type of every column read."""
        found = {}
        with closing(self.connect()) as conn, conn.cursor() as cur:
            for t in tables:
                quoted = sql.Identifier(t.name).as_string(conn)
                cur.execute(CATALOG, (quoted,))
                columns = {name: (kind, notnull, unique) for name, kind, notnull, unique in cur}
                found[t.name] = _check_table(t, columns)
        return found

    @contextmanager
    def _reading(self, t: Table) -> Iterator[Any]:
        """A cursor on the source. A value the driver cannot read is quoted in its error, so the
        error raised here is the sync's own."""
        with closing(self.connect()) as conn, conn.cursor() as cur:
            try:
                yield cur
            except psycopg2.Error as e:
                raise SyncError(f"postgres table {t.name}: cannot read: {reason(e)}") from None
            except ValueError:
                raise SyncError(
                    f"postgres table {t.name}: cannot read: a value the driver cannot convert"
                ) from None

    def rows(
        self, t: Table, start: datetime | None, upper: datetime
    ) -> Iterator[list[dict[str, Any]]]:
        """Pages of rows with start <= changed < upper, ordered by (changed, key), as dicts of the
        columns read. `start` is included (every row at that time again), and each later page
        starts strictly after the last row of the one before, so a page that is full of one
        timestamp is crossed by the key."""
        changed, key = sql.Identifier(t.changed), sql.Identifier(t.key)
        cols = sql.SQL(", ").join(sql.Identifier(c) for c in t.read)
        last: dict[str, Any] | None = None
        with self._reading(t) as cur:
            while True:
                where, args = [sql.SQL("{} < %s").format(changed)], [upper]
                if last is not None:
                    where.append(sql.SQL("({}, {}) > (%s, %s)").format(changed, key))
                    args += [last[t.changed], last[t.key]]
                elif start is not None:
                    where.append(sql.SQL("{} >= %s").format(changed))
                    args.append(start)
                cur.execute(
                    sql.SQL("SELECT {} FROM {} WHERE {} ORDER BY {}, {} LIMIT %s").format(
                        cols, sql.Identifier(t.name), sql.SQL(" AND ").join(where), changed, key
                    ),
                    [*args, self.page],
                )
                batch = [
                    dict(zip(t.read, map(_finite, row), strict=True)) for row in cur.fetchall()
                ]
                if batch:
                    yield batch
                if len(batch) < self.page:
                    return
                last = batch[-1]

    def ids(self, t: Table) -> dict[Any, datetime]:
        """Every key of the table with its change time: a read of its own, for reconciliation."""
        query = sql.SQL("SELECT {}, {} FROM {}").format(
            sql.Identifier(t.key), sql.Identifier(t.changed), sql.Identifier(t.name)
        )
        with self._reading(t) as cur:
            cur.execute(query)
            return dict(cur.fetchall())


def _check_table(t: Table, columns: dict[str, tuple[str, bool, bool]]) -> dict[str, str]:
    if not columns:
        raise SyncError(f"postgres table {t.name}: not found in the source")
    missing = [c for c in t.read if c not in columns]
    if missing:
        raise SyncError(
            f"postgres table {t.name}: column {', '.join(missing)} missing from the source"
            " (dropped or renamed, or misspelled in seamjoin.toml?)"
        )
    if columns[t.changed][0] != CHANGED_TYPE:
        raise SyncError(
            f"postgres table {t.name}: change-time column {t.changed} is {columns[t.changed][0]},"
            f" not {CHANGED_TYPE}: without a zone the same value means different instants"
        )
    types = {}
    for c in t.read:
        kind = columns[c][0]
        if kind not in TYPES:
            note = " (store times with a time zone)" if kind.startswith("timestamp") else ""
            raise SyncError(
                f"postgres table {t.name}: column {c} has type {kind}, which is not read{note};"
                f" read types: {', '.join(TYPES)}"
            )
        types[c] = TYPES[kind]
    if columns[t.key][0] not in KEY_TYPES:
        raise SyncError(
            f"postgres table {t.name}: key {t.key} has type {columns[t.key][0]};"
            f" keys are one of {', '.join(KEY_TYPES)}"
        )
    if not columns[t.key][1] or not columns[t.key][2]:
        raise SyncError(
            f"postgres table {t.name}: key {t.key} is not a primary key or a unique index on"
            " one not-null column in the source"
        )
    if not columns[t.changed][1]:
        raise SyncError(
            f"postgres table {t.name}: change-time column {t.changed} allows NULL;"
            " a row without a time would never be read"
        )
    return types
