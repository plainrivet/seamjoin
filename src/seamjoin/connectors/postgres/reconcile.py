"""Reconciliation: the full key list of each source table against `raw`. Separate from the
reading code (`Source.ids` is its own query).

- Deletes from `raw` every key the source no longer lists. An empty list from the source while
  `raw` holds rows deletes nothing and marks the run not ok: more likely a wrong database or a
  broken answer than a table emptied between two syncs.
- Lost: a key the source lists with a change time before the sync's upper bound that `raw` lacks
  or holds with a different time, earlier or later (a transaction that committed after the read
  with an older time; a time set backwards). Times are compared with their microseconds. Any lost
  key marks the run not ok. The run carries the earliest change time of the lost keys, rounded
  down to the millisecond, for the sync to read them once more.
- Lost too: such a key whose change time is more than AHEAD past this computer's clock (the
  application's clock is fast, or it wrote local time as UTC). No sync reads the row until then,
  so it is reported, not read again.

Limit: a row changed without its change time changing is not seen, except a row at the last time
read, which every sync reads again.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

from psycopg2 import sql  # type: ignore[import-untyped]

from seamjoin.connectors.postgres.settings import NAME, Table
from seamjoin.connectors.postgres.source import Source
from seamjoin.meta import Run

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MILLISECOND = timedelta(milliseconds=1)
AHEAD = timedelta(minutes=5)  # clocks may differ a little


def at(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)


def reconcile(source: Source, tables: tuple[Table, ...], conn: Any, as_of_ms: int) -> list[Run]:
    as_of = at(as_of_ms)
    runs = []
    for t in tables:
        listed = source.ids(t)
        future = datetime.now(UTC) + AHEAD
        raw = sql.Identifier("raw", t.raw)
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT {}, {} FROM {}").format(
                    sql.Identifier(t.key), sql.Identifier(t.changed), raw
                )
            )
            in_raw = dict(cur.fetchall())
            refused = not listed and bool(in_raw)
            gone = [] if refused else [i for i in in_raw if i not in listed]
            if gone:
                cur.execute(
                    sql.SQL("DELETE FROM {} WHERE {} = ANY(%s)").format(raw, sql.Identifier(t.key)),
                    (gone,),
                )
        conn.commit()  # no transaction stays open while the next list is fetched
        lost = {
            i: mod
            for i, mod in listed.items()
            if (mod < as_of or mod > future) and (i not in in_raw or in_raw[i] != mod)
        }
        earliest = min((mod for mod in lost.values() if mod < as_of), default=None)
        run = Run(
            source=NAME,
            object=t.name,
            as_of_ms=as_of_ms,
            source_count=len(listed),
            raw_count=len(in_raw) - len(gone),
            deleted=len(gone),
            lost_ids=tuple(sorted(str(i) for i in lost)),
            refused_empty_source=refused,
            lost_since_ms=None if earliest is None else (earliest - EPOCH) // MILLISECOND,
        )
        runs.append(run)
    return runs
