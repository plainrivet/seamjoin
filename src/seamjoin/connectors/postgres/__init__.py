"""Postgres connector: reads tables of a client's own Postgres into `raw`, reconciles them, and
leaves the translation to the deployment's `translate/*.sql`. Its settings are the [postgres]
section of seamjoin.toml (see settings.py)."""

from collections.abc import Callable, Mapping
from typing import Any

from seamjoin.config import Config
from seamjoin.connectors.postgres.raw import changed, check_raw
from seamjoin.connectors.postgres.reconcile import at, reconcile
from seamjoin.connectors.postgres.settings import NAME, settings
from seamjoin.connectors.postgres.source import Source, SyncError
from seamjoin.meta import Run

__all__ = ["NAME", "Source", "SyncError", "check", "objects", "reconcile", "sync"]


def objects(config: Config) -> tuple[str, ...]:
    """The tables of seamjoin.toml: the names its meta rows carry, also for a sync that fails
    before this connector runs (sync.py records those)."""
    return tuple(t.name for t in settings(config)[1])


def check(config: Config) -> None:
    """The [postgres] settings and the URL's variable; ConfigError names what is wrong."""
    settings(config)


def sync(
    config: Config,
    load: Callable[[list[Any]], None],
    conn: Any,
    upper_ms: int,
    clients: Mapping[str, Any],
) -> list[Run]:
    """Check the source against the config, load changes, reconcile, read lost rows once more
    and reconcile again. Returns the runs of the last check. `load` runs dlt resources into
    `raw`; `clients["postgres"]`, when given, is used instead of a Source built from config
    (tests set the page size). A failure raises; sync.py records it in meta for every table."""
    url, tables = settings(config)
    source = clients.get("postgres") or Source(url)
    types = source.check(tables)
    for t in tables:
        check_raw(conn, t, types[t.name])
    upper = at(upper_ms)
    load([changed(source, t, types[t.name], upper) for t in tables])
    runs = reconcile(source, tables, conn, upper_ms)
    # The cursor is already past lost rows: no later sync would read them until they change
    # again. Read them once more now; what is still lost stays reported.
    since = {r.object: r.lost_since_ms for r in runs if r.lost_since_ms is not None}
    if since:
        by_name = {t.name: t for t in tables}
        load([changed(source, by_name[n], types[n], upper, at(ms)) for n, ms in since.items()])
        runs = reconcile(source, tables, conn, upper_ms)
    return runs
