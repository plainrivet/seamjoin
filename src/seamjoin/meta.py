"""Service schema `meta`: one row per object per check, written by reconciliation (a sync that
reads lost records again checks twice: two rows per object), or by the sync when it failed
before its last check, or after it while reading deal-contact links (`error` set; after a links
failure the ok rows of the same sync stay, and `as_of` is taken from them). A sync refused
because another was running writes one row with object `sync` (`error` SyncAlreadyRunning),
which business.freshness leaves out. Its schema only gains columns."""

from dataclasses import dataclass
from typing import Any

DDL = """
CREATE TABLE IF NOT EXISTS meta.sync_runs (
    id           bigserial PRIMARY KEY,
    source       text        NOT NULL,
    object       text        NOT NULL,
    as_of        timestamptz NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now(),
    source_count integer     NOT NULL,
    raw_count    integer     NOT NULL,
    deleted      integer     NOT NULL,
    lost         integer     NOT NULL,
    lost_ids     text[]      NOT NULL,  -- the first 20
    refused_empty_source boolean NOT NULL,
    ok           boolean     NOT NULL
);
ALTER TABLE meta.sync_runs ADD COLUMN IF NOT EXISTS error text;  -- failed before reconciling
"""


@dataclass(frozen=True)
class Run:
    source: str
    object: str
    as_of_ms: int
    source_count: int
    raw_count: int
    deleted: int
    lost_ids: tuple[str, ...]
    refused_empty_source: bool = False
    # the exception's class name when the sync failed before this check, or after it (links)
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


def record(conn: Any, run: Run) -> None:
    with conn.cursor() as cur:
        ensure_schema(cur, "meta")
        cur.execute(DDL)
        cur.execute(
            "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count, deleted,"
            " lost, lost_ids, refused_empty_source, ok, error) VALUES (%s, %s,"
            " to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                run.source, run.object, run.as_of_ms, run.source_count, run.raw_count,
                run.deleted, len(run.lost_ids), list(run.lost_ids[:20]),
                run.refused_empty_source, run.ok, run.error,
            ),
        )  # fmt: skip
