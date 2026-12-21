"""Service schema `meta`. Its table sync_runs is the one record of the copy's state: the latest row
of each source's object, and of the views built over the copy, says how the last sync ended for it.

Before a sync changes anything in `raw` it writes a row with `error` STARTED for every object it
covers and for the views. Each row is followed by another only when that part is over: a
connector's objects once everything it reads is in `raw` and checked, the views once they are
rebuilt and the questions checked; `error` is then NULL, or the exception's class name. A sync
refused by its settings writes such a row for the views only: it has read nothing. So a sync
stopped at any point leaves STARTED standing, and data as of a time means a finished read of the
whole source. LATEST reads this state for the answers (as the view business.freshness) and for
`seamjoin status`. A sync refused because another was running changed nothing: its row (REFUSED)
is not part of the state. The table only gains columns."""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

STARTED = "started"
OWN = "seamjoin"  # the `source` of rows that are about no client's source
VIEWS, REFUSED = "views", "sync"  # their `object`

DDL = """
CREATE TABLE IF NOT EXISTS meta.sync_runs (
    id           bigserial PRIMARY KEY,
    source       text        NOT NULL,
    object       text        NOT NULL,
    as_of        timestamptz NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now(),  -- when the row was written
    source_count integer     NOT NULL,
    raw_count    integer     NOT NULL,
    deleted      integer     NOT NULL,
    lost         integer     NOT NULL,
    lost_ids     text[]      NOT NULL,  -- the first 20
    refused_empty_source boolean NOT NULL,
    ok           boolean     NOT NULL,
    error        text
)
"""
HAS_ERROR = (
    "SELECT 1 FROM pg_attribute WHERE attrelid = 'meta.sync_runs'::regclass AND attname = 'error'"
)
# What the last finished check found (as_of, lost, refused_empty_source) stays true, and is told,
# while a later sync runs or after it failed.
LATEST = f"""
SELECT l.source, l.object, c.as_of, l.finished_at, l.ok, coalesce(c.lost, 0) AS lost,
       coalesce(c.refused_empty_source, false) AS refused_empty_source, l.error
FROM (SELECT DISTINCT ON (source, object) * FROM meta.sync_runs
      WHERE (source, object) <> ('{OWN}', '{REFUSED}') ORDER BY source, object, id DESC) l
LEFT JOIN LATERAL (
    SELECT r.as_of, r.lost, r.refused_empty_source FROM meta.sync_runs r
    WHERE (r.source, r.object) = (l.source, l.object) AND r.error IS NULL
    ORDER BY r.id DESC LIMIT 1) c ON true
ORDER BY l.source, l.object
"""


@dataclass(frozen=True)
class Run:
    source: str
    object: str
    as_of_ms: int
    source_count: int = 0
    raw_count: int = 0
    deleted: int = 0
    lost_ids: tuple[str, ...] = ()
    refused_empty_source: bool = False
    error: str | None = None
    lost_since_ms: int | None = None  # the earliest last-modified among lost ids; not stored

    @property
    def ok(self) -> bool:
        return not self.lost_ids and not self.refused_empty_source and self.error is None


def ensure_schema(cur: Any, schema: str) -> None:
    """CREATE SCHEMA only when missing: Postgres asks for the CREATE right on the database even
    when IF NOT EXISTS finds the schema, and seamjoin_sync owns its schemas without that right."""
    cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,))
    if not cur.fetchone():
        cur.execute(f"CREATE SCHEMA {schema}")


def ensure_table(cur: Any) -> None:
    """Once per sync, and no ALTER TABLE unless the table is older than its column: it would wait
    for every open reader of the freshness, and hold up those that come after."""
    ensure_schema(cur, "meta")
    cur.execute(DDL)
    cur.execute(HAS_ERROR)
    if not cur.fetchone():
        cur.execute("ALTER TABLE meta.sync_runs ADD COLUMN error text")


def record(conn: Any, runs: Iterable[Run]) -> None:
    """All of them in one transaction, committed here."""
    with conn.cursor() as cur:
        for run in runs:
            cur.execute(
                "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count,"
                " deleted, lost, lost_ids, refused_empty_source, ok, error) VALUES (%s, %s,"
                " to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    run.source, run.object, run.as_of_ms, run.source_count, run.raw_count,
                    run.deleted, len(run.lost_ids), list(run.lost_ids[:20]),
                    run.refused_empty_source, run.ok, run.error,
                ),
            )  # fmt: skip
    conn.commit()
