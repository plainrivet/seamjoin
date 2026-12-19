"""dlt resources for `raw`: changed contacts and deals, all owners and deal stages."""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.sources import DltResource

from seamjoin.connectors.hubspot.api import LAST_MODIFIED, HubSpot


def timestamp() -> Any:
    # A new dict per call: one module-level dict shared by the contacts and deals resources gave
    # contacts a phantom column hs_lastmodifieddate (measured; dlt writes into the hint).
    return {"data_type": "timestamp"}


def resources(hub: HubSpot, upper_ms: int) -> list[DltResource]:
    """`upper_ms` is fixed for the whole sync; the cursor moves to it only after a good load."""

    def changed(object_type: str) -> DltResource:
        prop = LAST_MODIFIED[object_type]

        @dlt.resource(
            name=f"hubspot_{object_type}",
            primary_key="id",
            write_disposition="merge",
            columns={"createdate": timestamp(), prop: timestamp()},
        )
        def read() -> Iterator[dict[str, Any]]:
            state = dlt.current.resource_state()
            yield from hub.changed(object_type, int(state.get("cursor_ms", 0)), upper_ms)
            # dlt saves resource state only when the whole extract finishes and ships it in the
            # same load package; a crash before that keeps the old cursor, and sync.run loads an
            # interrupted package before extracting again.
            state["cursor_ms"] = upper_ms

        return read

    owners = dlt.resource(
        hub.owners(), name="hubspot_owners", primary_key="id", write_disposition="replace"
    )
    stages = dlt.resource(
        hub.stages(),
        name="hubspot_deal_stages",
        primary_key=("pipeline_id", "id"),
        write_disposition="replace",
    )
    return [changed("contacts"), changed("deals"), owners, stages]
