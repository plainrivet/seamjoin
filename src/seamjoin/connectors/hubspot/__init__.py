"""HubSpot connector: dlt resources for `raw`, a separate reconciliation, and `core.sql`, the
translation of HubSpot's words. Its settings are the [hubspot] section of seamjoin.toml."""

from collections.abc import Callable, Mapping
from typing import Any

from seamjoin.config import Config
from seamjoin.connectors.hubspot.api import OBJECTS, HubSpot, SyncError, settings
from seamjoin.connectors.hubspot.reconcile import reconcile
from seamjoin.connectors.hubspot.source import (
    deal_links,
    deals_to_link,
    drop_orphan_links,
    field_types,
    reread,
    resources,
)
from seamjoin.meta import Run
from seamjoin.rawtable import check_raw

__all__ = [
    "NAME", "HubSpot", "SyncError", "check", "objects", "reconcile", "reread",
    "resources", "sync",
]  # fmt: skip

NAME = "hubspot"


def objects(settings: Mapping[str, Any]) -> tuple[str, ...]:
    """Fixed for HubSpot."""
    return OBJECTS


def check(config: Config) -> None:
    """The [hubspot] settings and the token's variable; ConfigError names what is wrong."""
    settings(config)


def sync(
    config: Config,
    load: Callable[[list[Any]], None],
    conn: Any,
    upper_ms: int,
    clients: Mapping[str, Any],
) -> list[Run]:
    """Load changes, reconcile, read lost records once more and reconcile again; then read the
    contact links of the deals that need it. Returns the runs of the last check. `load` runs dlt
    resources into `raw`; `clients["hub"]`, when given, is used instead of a HubSpot built from
    config (tests set paging and pacing)."""
    hub = clients.get("hub") or HubSpot(config)
    hub.check_fields()
    for o in OBJECTS:
        check_raw(conn, NAME, f"HubSpot {o}", f"hubspot_{o}", "id", field_types(hub.fields[o]))
    load(resources(hub, upper_ms))
    runs = reconcile(hub, conn, upper_ms)
    # The cursor is already past lost records: no later sync would read them until they change
    # again. Read them once more now; what is still lost stays reported. Cost: a record search
    # never returns makes every later sync re-read from its last-modified time. The second
    # check covers every object, not only those with lost records.
    since = {r.object: r.lost_since_ms for r in runs if r.lost_since_ms is not None}
    if since:
        load(reread(hub, since, upper_ms))
        runs = reconcile(hub, conn, upper_ms)
    # Links last, for the deals the last check left in raw: a deal it deleted is not asked for,
    # a deal the second read brought in is.
    pending = deals_to_link(conn)
    if pending:
        load([deal_links(hub, pending)])
    drop_orphan_links(conn)
    return runs
