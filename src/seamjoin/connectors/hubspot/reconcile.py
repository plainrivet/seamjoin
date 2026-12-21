"""Reconciliation: the full id list in HubSpot against `raw`. Separate from the reading code.

- Deletes from `raw` every id HubSpot no longer lists (archived or deleted: search never returns
  archived records, so this is how deletions arrive). An empty list from HubSpot while `raw`
  holds records deletes nothing and marks the run not ok: more likely a wrong account or a
  broken answer than a CRM emptied between two syncs.
- Lost: an id HubSpot lists, last modified before the sync's upper bound, that `raw` lacks or
  holds in an older version (a change the read missed). Any lost id marks the run not ok.
  Ids modified at or after the bound belong to the next sync and are not counted. The run
  carries the earliest last-modified of its lost ids, for the sync to read them once more.
"""

from typing import Any

from seamjoin.connectors.hubspot.api import LAST_MODIFIED, OBJECTS, HubSpot
from seamjoin.meta import Run


def reconcile(hub: HubSpot, conn: Any, as_of_ms: int) -> list[Run]:
    runs = []
    for object_type in OBJECTS:
        source = hub.ids(object_type)
        table, prop = f"raw.hubspot_{object_type}", LAST_MODIFIED[object_type]
        with conn.cursor() as cur:
            cur.execute(f"SELECT id, (extract(epoch FROM {prop}) * 1000)::bigint FROM {table}")
            in_raw: dict[str, int] = dict(cur.fetchall())
            refused = not source and bool(in_raw)
            gone = [] if refused else sorted(in_raw.keys() - source.keys())
            if gone:
                cur.execute(f"DELETE FROM {table} WHERE id = ANY(%s)", (gone,))
        conn.commit()  # no transaction stays open while the next list is fetched
        lost = {
            i: mod
            for i, mod in source.items()
            if mod < as_of_ms and (i not in in_raw or in_raw[i] < mod)
        }
        run = Run(
            source="hubspot",
            object=object_type,
            as_of_ms=as_of_ms,
            source_count=len(source),
            raw_count=len(in_raw) - len(gone),
            deleted=len(gone),
            lost_ids=tuple(sorted(lost)),
            refused_empty_source=refused,
            lost_since_ms=min(lost.values(), default=None),
        )
        runs.append(run)
    return runs
