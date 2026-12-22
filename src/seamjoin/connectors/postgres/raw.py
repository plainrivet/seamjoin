"""dlt resources for `raw`: one per configured table, named `postgres_<table>`.

Every column is declared, and every resource asks dlt to create its table even when it yields no
rows: dlt creates a table only from data, and an empty source table would otherwise leave
reconciliation without a table to read."""

from collections.abc import Iterator
from datetime import datetime
from typing import Any

import dlt
from dlt.sources import DltResource

from seamjoin.connectors.postgres.settings import Table
from seamjoin.connectors.postgres.source import Source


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
        elif (
            state.get("columns") != signature or state.get("place") != source.place() or not cursor
        ):
            # The columns differ from the last read's (or none was kept), or the URL now means
            # another database, whose rows can differ under the same keys and times: read every
            # row once. The old cursor goes too: if nothing is there yet, the next read is full.
            start = None
            state.pop("cursor", None)
        else:
            start = datetime.fromisoformat(cursor)
        last = None
        for batch in source.rows(t, start, upper):
            last = batch[-1]
            yield batch
        # dlt saves resource state only when the whole extract finishes and ships it in the
        # same load package; a load that does not finish keeps the
        # cursor of the last one that did (see sync._loader).
        state["columns"] = signature
        state["place"] = source.place()
        if last is not None:
            state["cursor"] = last[t.changed].isoformat()

    return read
