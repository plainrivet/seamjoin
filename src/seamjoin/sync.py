"""One sync: load changes into `raw` with dlt, reconcile ids, read lost records once more and
reconcile again, rebuild `core` and `business`. One sync at a time: a second one refuses.

Run: python -m seamjoin.sync
"""

import os
import sys
import time
from typing import Any

import dlt
import psycopg2  # type: ignore[import-untyped]  # no stubs: not downloading types-psycopg2

from seamjoin import layers
from seamjoin.config import Config, load
from seamjoin.connectors.hubspot import HubSpot, reconcile, reread, resources
from seamjoin.connectors.hubspot.reconcile import OBJECTS
from seamjoin.meta import Run, ensure_schema, record

# HubSpot says new and changed records may take "a few moments" to reach search; the upper
# bound stays this far behind this machine's clock (an estimate). A record that reaches search
# later than this, or a clock more than this ahead of HubSpot's, is passed by the incremental
# read; reconciliation finds it lost (older or absent in raw) and the same sync reads it once
# more. If search still lacks it then, it stays reported as lost, not silently.
SEARCH_LAG_MS = 5 * 60 * 1000
LOCK = "meta.sync_lock"  # an empty table: its lock marks a running sync
REFUSED = "sync"  # meta.sync_runs.object of a refused sync's row; business.freshness skips it


class SyncAlreadyRunning(Exception):
    """Another sync holds the lock (an overlapping cron run): this one did not start."""


def run(config: Config, *, now_ms: int | None = None, hub: HubSpot | None = None) -> list[Run]:
    hub = hub or HubSpot(config)
    upper_ms = (now_ms if now_ms is not None else int(time.time() * 1000)) - SEARCH_LAG_MS
    options: dict[str, Any] = (
        {"pipelines_dir": config.pipelines_dir} if config.pipelines_dir else {}
    )
    try:
        guard = _lock(config.db_url)  # before dlt: two syncs would share its working folder
    except SyncAlreadyRunning as e:
        # Kept in meta, out of freshness: the running sync's rows say what raw holds.
        _record_failure(config, upper_ms, type(e).__name__, objects=(REFUSED,))
        raise
    except Exception as e:
        _record_failure(config, upper_ms, type(e).__name__)
        raise
    checked = False
    try:
        pipeline = dlt.pipeline(
            pipeline_name="seamjoin_hubspot",
            destination=dlt.destinations.postgres(credentials=config.db_url),
            dataset_name="raw",
            **options,
        )
        # A load interrupted earlier (kill, crash) leaves a package that dlt would load INSTEAD
        # of extracting anything new; load it first, then extract.
        if pipeline.has_pending_data:
            pipeline.run()
        pipeline.run(resources(hub, upper_ms))
        _delete_loaded_files(pipeline)
        conn: Any = psycopg2.connect(config.db_url)
        try:
            runs = reconcile(hub, conn, upper_ms)
            # The cursor is already past lost records: no later sync would read them until they
            # change again. Read them once more now; what is still lost stays reported. Cost: a
            # record search never returns makes every later sync re-read from its last-modified
            # time. The second check covers every object, not only those with lost records.
            since = {r.object: r.lost_since_ms for r in runs if r.lost_since_ms is not None}
            if since:
                pipeline.run(reread(hub, since, upper_ms))
                _delete_loaded_files(pipeline)
                runs = reconcile(hub, conn, upper_ms)
            checked = True
            layers.build(conn)
            return runs
        finally:
            conn.close()
    except Exception as e:
        # Up to the sync's last check, a failure is recorded as one before the check. After it,
        # meta already says what raw holds, and a failed layer rebuild keeps the old views, which
        # read raw live: such a failure leaves only the exit code (on the very first sync there
        # are no views yet, and the tool says no sync has finished).
        if not checked:
            _record_failure(config, upper_ms, type(e).__name__)
        raise
    finally:
        guard.close()


def _lock(db_url: str) -> Any:
    """Locks LOCK on a connection held open until the sync ends; Postgres releases it when the
    process dies, or, if its host vanishes, only when TCP gives up on the connection. A table in
    `meta`, not an advisory lock: any role takes advisory locks, the MCP role included, while
    `meta` is out of its reach. Two first syncs creating the table at once: the loser refuses (not covered by a test)."""
    guard: Any = psycopg2.connect(db_url)
    try:
        with guard.cursor() as cur:
            cur.execute(
                "SET idle_in_transaction_session_timeout = 0"
            )  # held open on purpose; not covered by a test
            ensure_schema(cur, "meta")
            cur.execute(f"CREATE TABLE IF NOT EXISTS {LOCK} ()")
        guard.commit()
        with guard.cursor() as cur:
            cur.execute(f"LOCK TABLE {LOCK} IN EXCLUSIVE MODE NOWAIT")
    except (
        psycopg2.errors.LockNotAvailable,
        psycopg2.errors.UniqueViolation,
        psycopg2.errors.DuplicateSchema,
        psycopg2.errors.DuplicateTable,
    ):
        guard.close()
        raise SyncAlreadyRunning("another sync is running; this one did not start") from None
    except BaseException:
        guard.close()
        raise
    return guard


def _delete_loaded_files(pipeline: Any) -> None:
    """dlt keeps a compressed copy of every loaded package in its working folder (~/.dlt/pipelines
    by default) and never removes it: personal data would outlive its deletion from HubSpot and
    from raw. Once a load is in Postgres, its files go. A failed package stays:
    dlt needs it to finish the load. `_get_load_storage` is private: pyproject holds dlt to the
    minor version it was tested on, and if it goes, every sync stops here with AttributeError,
    after the load and before the sync's last check, recorded as a failure before the check
    (test_leaks reads the folder for personal data)."""
    for load_id in pipeline.list_completed_load_packages():
        pipeline._get_load_storage().delete_loaded_package(load_id)


def _record_failure(
    config: Config, upper_ms: int, error: str, objects: tuple[str, ...] = OBJECTS
) -> None:
    """raw may already hold rows newer than the last check: say so in meta, so the answers warn.
    Best effort: when the database itself is down, there is nowhere to write."""
    try:
        conn: Any = psycopg2.connect(config.db_url, connect_timeout=5)
    except psycopg2.Error:
        return
    try:
        for obj in objects:
            record(conn, Run("hubspot", obj, upper_ms, 0, 0, 0, (), error=error))
        conn.commit()
    except psycopg2.Error:
        conn.rollback()
    finally:
        conn.close()


def main() -> int:
    runs = run(load(os.environ))
    for r in runs:
        print(f"{r.source} {r.object}: source {r.source_count}, raw {r.raw_count}, "
              f"deleted {r.deleted}, lost {len(r.lost_ids)}, {'ok' if r.ok else 'NOT OK'}")  # fmt: skip
    return 0 if all(r.ok for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
