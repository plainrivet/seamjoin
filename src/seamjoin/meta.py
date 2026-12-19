"""Service schema `meta`: one row per object per sync, written by reconciliation."""

from dataclasses import dataclass
from typing import Any

DDL = """
CREATE SCHEMA IF NOT EXISTS meta;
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

    @property
    def ok(self) -> bool:
        return not self.lost_ids and not self.refused_empty_source


def record(conn: Any, run: Run) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute(
            "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count, deleted,"
            " lost, lost_ids, refused_empty_source, ok) VALUES (%s, %s, to_timestamp(%s / 1000.0),"
            " %s, %s, %s, %s, %s, %s, %s)",
            (
                run.source, run.object, run.as_of_ms, run.source_count, run.raw_count,
                run.deleted, len(run.lost_ids), list(run.lost_ids[:20]),
                run.refused_empty_source, run.ok,
            ),
        )  # fmt: skip
