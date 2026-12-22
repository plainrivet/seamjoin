"""dlt resources for `raw`: one per configured table, named `postgres_<table>`, and the check of
`raw` against the config that runs before anything is extracted.

Every column is declared, and every resource asks dlt to create its table even when it yields no
rows: dlt creates a table only from data, and an empty source table would otherwise leave
reconciliation without a table to read."""

from collections.abc import Iterator
from datetime import datetime
from typing import Any

import dlt
from dlt.sources import DltResource

from seamjoin.config import SyncError
from seamjoin.connectors.postgres.settings import NAME, Table
from seamjoin.connectors.postgres.source import Source

# dlt's type -> what Postgres reports for the column dlt creates
RAW_TYPES = {
    "text": "character varying",
    "bigint": "bigint",
    "bool": "boolean",
    "date": "date",
    "timestamp": "timestamp with time zone",
    "double": "double precision",
}
HELD = """
SELECT a.attname, format_type(a.atttypid, NULL), a.attnotnull FROM pg_attribute a
WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
AND a.attname NOT LIKE '\\_dlt\\_%%'
"""
RECOVERY = (
    "to read it again from the start, stop syncing, then in seamjoin's database run: DROP TABLE"
    " raw.{raw} CASCADE; DROP TABLE IF EXISTS raw_staging.{raw}; DELETE FROM meta.layers;"
    " DELETE FROM raw._dlt_pipeline_state WHERE pipeline_name = 'seamjoin_{name}';"
    " DELETE FROM raw._dlt_version WHERE schema_name = 'seamjoin_{name}'; delete the folder seamjoin_{name} in dlt's pipelines folder"
    " (SEAMJOIN_PIPELINES_DIR, default ~/.dlt/pipelines), and sync (every table of this"
    " connector is then read again; until that sync succeeds the views over raw.{raw}"
    " are gone). Putting seamjoin.toml back as it was also works"
)


def check_raw(conn: Any, t: Table, types: dict[str, str]) -> None:
    """Before anything is extracted: `raw` holds the table with the key and the column types the
    config now asks for. dlt does not stop on a change of either: a new key left a load package
    that every later sync failed on, and a changed column type was stored in the old column
    without a word (seen with dlt 1.33). Not-null columns of the raw table are its key (dlt's own
    aside)."""
    with conn.cursor() as cur:
        cur.execute(HELD, (f'raw."{t.raw}"',))
        held = {name: (kind, notnull) for name, kind, notnull in cur.fetchall()}
    conn.commit()  # no transaction stays open while the load runs
    where = f"postgres table {t.name}"
    recovery = RECOVERY.format(raw=t.raw, name=NAME)
    keys = sorted(c for c, (_, notnull) in held.items() if notnull)
    if held and keys != [t.key]:
        raise SyncError(
            f"{where}: key {t.key} in seamjoin.toml, but raw.{t.raw} is keyed by {', '.join(keys)};"
            f" {recovery}"
        )
    for c, kind in ((c, held[c][0]) for c in t.read if c in held):
        if kind != RAW_TYPES[types[c]]:
            raise SyncError(
                f"{where}: column {c} is read as {types[c]} but raw.{t.raw} holds it as {kind};"
                f" {recovery}"
            )


def changed(
    source: Source,
    t: Table,
    types: dict[str, str],
    upper: datetime,
    since: datetime | None = None,
) -> DltResource:
    """Rows changed before `upper`: from the saved cursor, or from the start when the columns
    read (key and change time first) or their types differ from the last read's, or,
    given `since` (a second read of lost rows), from there. The second read
    may leave the cursor earlier (the newest rows were deleted): rows are then read again, none
    is missed.

    The cursor is the change time of the last row read, as text with its microseconds, and
    nothing else: a row key can be personal data, and the state outlives the row. The read starts
    at `changed >= cursor`, so rows that share the last time are read again on every sync (one
    row, or all of them when many share it); the merge by key makes that harmless."""
    declared: Any = {c: {"data_type": types[c]} for c in t.read}
    signature = [[c, types[c]] for c in t.read]

    @dlt.resource(
        name=t.raw,
        primary_key=t.key,
        write_disposition="merge",
        columns=declared,
    )
    def read() -> Iterator[Any]:
        state = dlt.current.resource_state()
        yield dlt.mark.materialize_table_schema()
        cursor = state.get("cursor")
        if since is not None:
            start: datetime | None = since
        elif state.get("columns") != signature or not cursor:
            # The columns differ from the last read's (or none was kept): read every row once,
            # so existing rows get an added column too.
            start = None
        else:
            start = datetime.fromisoformat(cursor)
        last = None
        for batch in source.rows(t, start, upper):
            last = batch[-1]
            yield batch
        # dlt saves resource state only when the whole extract finishes and ships it in the
        # same load package; a crash before that keeps the old cursor, and sync.run loads an
        # interrupted package before extracting again.
        state["columns"] = signature
        if last is not None:
            state["cursor"] = last[t.changed].isoformat()

    return read
