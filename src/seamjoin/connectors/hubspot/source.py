"""dlt resources for `raw`: changed contacts and deals, all owners and deal stages.

Every column is declared, and every resource asks dlt to create its table even when it yields no
rows: dlt creates a table only from data, and an account with no contacts or owners would
otherwise have no table for reconciliation and `core` to read, so every sync failed."""

from collections.abc import Iterator, Mapping
from datetime import datetime
from typing import Any

import dlt
from dlt.common.data_types import coerce_value
from dlt.sources import DltResource

from seamjoin.connectors.hubspot.api import HubSpot, SyncError


def columns(types: dict[str, str]) -> Any:
    # New dicts per call: one module-level dict shared by the contacts and deals resources gave
    # contacts a phantom column hs_lastmodifieddate (measured; dlt writes into the hint).
    return {name: {"data_type": t} for name, t in types.items()}


def with_table(rows: Iterator[dict[str, Any]]) -> Iterator[Any]:
    yield dlt.mark.materialize_table_schema()
    yield from rows


# Every row replaced by one DELETE and one INSERT in one transaction, both seen as a reader's
# snapshot has it (read in dlt 1.33). dlt's own "replace" is not that: by default it empties the
# table in a step of its own and fills it later, "insert-from-staging" empties it with TRUNCATE,
# which a reader with an older snapshot sees as an empty table, and "staging-optimized" drops the
# table, which the views over it forbid.
WHOLE: Any = {"disposition": "merge", "strategy": "delete-insert", "destination_scope": "true"}


def stages_or_stop(rows: Iterator[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """Deal stages replace the table, and a deal whose stage is missing counts as open: an empty
    stage list would turn every closed deal open. HubSpot refuses to delete a pipeline that holds
    records (knowledge.hubspot.com, "Set up and manage object pipelines"); every deal carries a
    `pipeline` property (read as such, not checked on a live deal), so with deals in the account
    an empty list is a broken answer: stop before anything is replaced. Limit: an account with no
    pipelines at all fails here too, loudly."""
    got = list(rows)
    if not got:
        raise SyncError("HubSpot listed no deal stages: the stages table is kept as it was")
    yield from got


def field_types(fields: Mapping[str, str]) -> dict[str, str]:
    """dlt's type of each column of an object's table in raw."""
    return {"id": "text"} | {p: "timestamp" if k == "time" else "text" for p, k in fields.items()}


def is_time(text: str) -> bool:
    """Python and dlt both read it: Python takes "2026-01-01x10:00", dlt takes "1200"."""
    try:
        datetime.fromisoformat(text)
        coerce_value("timestamp", "text", text)
    except ValueError:  # its text quotes the value
        return False
    return True


def real_times(
    object_type: str, fields: Mapping[str, str], rows: Iterator[dict[str, Any]]
) -> Iterator[dict[str, Any]]:
    """The rows, stopping at a text that is no time in a field declared "time": dlt would leave
    the column empty and put the text into a column of its own."""
    times = [p for p, kind in fields.items() if kind == "time"]
    for row in rows:
        for p in times:
            if row[p] and not is_time(row[p]):  # empty stays empty
                raise SyncError(
                    f'HubSpot {object_type} {row["id"]}: {p} is "time" in seamjoin.toml, but its'
                    ' value is not a date or a time; declare the field as "text"'
                )
        yield row


def changed(
    hub: HubSpot, object_type: str, upper_ms: int, since_ms: int | None = None
) -> DltResource:
    """Records changed before `upper_ms`, from the cursor or, given `since_ms` (a second read of
    lost records), from there; every record when the configured fields changed. The cursor then moves to `upper_ms`: after a second read it is
    there already, since that read follows a good first load in the same sync."""

    @dlt.resource(
        name=f"hubspot_{object_type}",
        primary_key="id",
        write_disposition="merge",
        columns=columns(field_types(hub.fields[object_type])),
    )
    def read() -> Iterator[Any]:
        state = dlt.current.resource_state()
        fields = [[name, kind] for name, kind in hub.fields[object_type].items()]
        if since_ms is not None:
            lower = since_ms
        elif state.get("fields") != fields:
            # The configured fields or their types differ from the last read's (or a state from before this
            # was kept): read every record once, so existing rows get an added field too.
            lower = 0
        else:
            lower = int(state.get("cursor_ms", 0))
        rows = hub.changed(object_type, lower, upper_ms)
        yield from with_table(real_times(object_type, hub.fields[object_type], rows))
        # dlt saves resource state only when the whole extract finishes and ships it in the
        # same load package; a load that does not finish keeps the
        # cursor of the last one that did (see sync._loader).
        state["cursor_ms"] = upper_ms
        state["fields"] = fields

    return read


LINKS_TABLE = "hubspot_deal_contacts"
LINKS_COLUMNS = {"deal_id": "text", "deal_modified": "timestamp", "contact_ids": "json"}


def deal_links(hub: HubSpot, deals: list[tuple[str, datetime | None]]) -> DltResource:
    """One row per deal in `deals` (id and the last-modified time raw holds for it): the ids of
    its linked contacts as a JSON list, empty when it has none, replacing the deal's earlier row.
    A row per deal, not per link, so that a removed link and a deal left with no links replace
    the row instead of leaving the old one behind. `deal_modified` is what a later sync compares
    with raw (see `deals_to_link`). The table exists after the first load, with or without rows."""

    @dlt.resource(
        name=LINKS_TABLE,
        primary_key="deal_id",
        write_disposition="merge",
        columns=columns(LINKS_COLUMNS),
    )
    def read() -> Iterator[Any]:
        yield dlt.mark.materialize_table_schema()
        links = hub.deal_contacts([i for i, _ in deals])  # in batches, one request each
        for deal_id, modified in deals:
            yield {"deal_id": deal_id, "deal_modified": modified, "contact_ids": links[deal_id]}

    return read


def deals_to_link(conn: Any) -> list[tuple[str, datetime | None]]:
    """Deals in raw whose links were not read at the last-modified time raw holds now: those with
    no row yet (every deal of a deployment from before links were read), and those changed since
    their row was written. This relies on a link change moving the deal's last-modified time.
    Measured live (2026-12-21): one deal, one link and one unlink, made in the HubSpot interface from
    the deal's side, each changed it (only id, hs_lastmodifieddate and the association count were
    read). Not measured: linking from the contact side, through the API, a contact merge, whether
    other deal properties change, and whether the association read can lag behind the deal's time;
    a link change that does not move it is not seen until the deal changes. Compared with
    `IS DISTINCT FROM`: with no row, the time is NULL, which differs from any time raw holds."""
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT d.id, d.hs_lastmodifieddate FROM raw.hubspot_deals d"
            f" LEFT JOIN raw.{LINKS_TABLE} l ON l.deal_id = d.id"
            " WHERE l.deal_modified IS DISTINCT FROM d.hs_lastmodifieddate"
            " ORDER BY d.id"
        )
        rows: list[tuple[str, datetime | None]] = cur.fetchall()
    # Committed so the read holds no lock the load's ALTER TABLE would wait for (not covered by
    # a test).
    conn.commit()
    return rows


def drop_orphan_links(conn: Any) -> None:
    """Link rows of deals raw no longer holds (reconciliation deleted the deal). Not needed for
    `core.deal_contacts`, which joins the deals; kept so raw does not keep ids of deleted deals."""
    with conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM raw.{LINKS_TABLE} WHERE deal_id NOT IN (SELECT id FROM raw.hubspot_deals)"
        )
    conn.commit()


def resources(hub: HubSpot, upper_ms: int) -> list[DltResource]:
    """`upper_ms` is fixed for the whole sync; the cursor moves to it only after a good load.
    Owners replace the table, so e-mails an earlier version stored there go with the next sync."""
    owners = dlt.resource(
        with_table(hub.owners()),
        name="hubspot_owners",
        primary_key="id",
        write_disposition=WHOLE,
        columns=columns({"id": "text", "first_name": "text", "last_name": "text"}),
    )
    stages = dlt.resource(
        stages_or_stop(hub.stages()),  # never empty: no table to create ahead
        name="hubspot_deal_stages",
        primary_key=("pipeline_id", "id"),
        write_disposition=WHOLE,
        columns=columns(
            {
                "pipeline_id": "text",
                "id": "text",
                "label": "text",
                "display_order": "bigint",
                "is_closed": "bool",
                "stage_group": "text",
            }
        ),
    )
    return [
        changed(hub, "contacts", upper_ms),
        changed(hub, "deals", upper_ms),
        owners,
        stages,
        deal_links(hub, []),  # only the empty table: `deals_to_link` reads it, rows come after
    ]


def reread(hub: HubSpot, since_ms: dict[str, int], upper_ms: int) -> list[DltResource]:
    """Per object, everything changed from `since_ms` (the earliest lost record) to the bound:
    reconciliation found records the incremental read had passed."""
    return [changed(hub, o, upper_ms, since) for o, since in since_ms.items()]
