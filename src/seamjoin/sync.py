"""One sync: per configured connector, load changes into `raw` with dlt and check the copy;
then rebuild `core` and `business`. One sync at a time: a second one refuses.

Run: seamjoin sync --deployment <folder>   (or python -m seamjoin.sync with SEAMJOIN_DEPLOYMENT)
"""

import os
import sys
import time
from contextlib import closing
from typing import Any

import dlt
import psycopg2  # type: ignore[import-untyped]  # no stubs: not downloading types-psycopg2
from dlt.pipeline.exceptions import PipelineStepFailed

from seamjoin import layers
from seamjoin.config import Config, ConfigError, add_env_file, load
from seamjoin.connectors import configured
from seamjoin.meta import Run, ensure_schema, record
from seamjoin.pgerrors import reason

# HubSpot says new and changed records may take "a few moments" to reach search; the upper
# bound stays this far behind this machine's clock (an estimate). A record that reaches search
# later than this, or a clock more than this ahead of HubSpot's, is passed by the incremental
# read; reconciliation finds it lost (older or absent in raw) and the same sync reads it once
# more. If search still lacks it then, it stays reported as lost, not silently.
SEARCH_LAG_MS = 5 * 60 * 1000
LOCK = "meta.sync_lock"  # an empty table: its lock marks a running sync
REFUSED = "sync"  # meta.sync_runs.object of a refused sync's row; business.freshness skips it


class SyncFailed(Exception):
    """Postgres refused something. Says what and where, never quoting a row: Postgres's own text
    may hold a person's name, phone and e-mail."""


class SyncAlreadyRunning(Exception):
    """Another sync holds the lock (an overlapping cron run): this one did not start."""


def run(config: Config, *, now_ms: int | None = None, **clients: Any) -> list[Run]:
    """`clients`: ready clients a connector uses instead of building its own (tests); each
    connector names the keyword it reads."""
    try:
        return _run_all(config, now_ms, clients)
    except psycopg2.Error as e:
        if e.pgcode is None and isinstance(e, psycopg2.OperationalError):
            raise psycopg2.OperationalError(reason(e)) from None  # the command line reads the class
        raise SyncFailed(reason(e)) from None


def _run_all(config: Config, now_ms: int | None, clients: dict[str, Any]) -> list[Run]:
    connectors = configured(config.settings)
    for connector in connectors:  # a configuration error stops the sync before meta is written
        connector.check(config)
    upper_ms = (now_ms if now_ms is not None else int(time.time() * 1000)) - SEARCH_LAG_MS
    options: dict[str, Any] = (
        {"pipelines_dir": config.pipelines_dir} if config.pipelines_dir else {}
    )
    try:
        guard = _lock(config.db_url)  # before dlt: two syncs would share its working folder
    except SyncAlreadyRunning as e:
        # Kept in meta, out of freshness: the running sync's rows say what raw holds.
        _record_failure(config, upper_ms, type(e).__name__, {"seamjoin": (REFUSED,)})
        raise
    except Exception as e:
        _record_failure(
            config, upper_ms, type(e).__name__, {c.NAME: c.objects(config) for c in connectors}
        )
        raise
    runs: list[Run] = []
    failed: Exception | None = None
    try:
        for connector in connectors:
            # A connector's failure is recorded as a failed sync for its objects only (before its
            # check, or, for HubSpot's deal-contact links, after it: see that connector's sync);
            # the next connector still runs, and the sync then raises the first failure.
            try:
                load = _loader(connector.NAME, config, options)
                with closing(psycopg2.connect(config.db_url)) as conn:
                    runs += connector.sync(config, load, conn, upper_ms, clients)
            except Exception as e:  # noqa: BLE001 - recorded; the first is raised below
                _record_failure(
                    config, upper_ms, type(e).__name__, {connector.NAME: connector.objects(config)}
                )
                failed = failed or e
        if failed:
            raise failed
        # After every connector, meta already says what raw holds (links aside, see above), and a failed layer rebuild keeps
        # the old views, which read raw live: such a failure leaves only the exit code (on the
        # very first sync there are no views yet, and the tool says no sync has finished).
        try:
            with closing(psycopg2.connect(config.db_url)) as conn:
                layers.build(conn, layers.sql_texts(config))
                layers.check_questions(conn, config)
        except ConfigError as e:  # the exit code is the same; the operator learns the load is done
            raise ConfigError(
                f"the data was loaded, but the views or questions need a fix: {e}"
            ) from None
        return runs
    finally:
        guard.close()


def _loader(name: str, config: Config, options: dict[str, Any]) -> Any:
    """Runs dlt resources into `raw`, one dlt pipeline per connector. A load interrupted earlier
    (kill, crash) leaves a package that dlt would load INSTEAD of extracting anything new; it is
    loaded first, then the new resources."""
    pipeline = dlt.pipeline(
        pipeline_name=f"seamjoin_{name}",
        destination=dlt.destinations.postgres(credentials=config.db_url),
        dataset_name="raw",
        **options,
    )
    if pipeline.has_pending_data:
        _load(pipeline)

    def load(resources: list[Any]) -> None:
        _load(pipeline, resources)
        _delete_loaded_files(pipeline)

    return load


def _load(pipeline: Any, *resources: Any) -> None:
    try:
        pipeline.run(*resources)
    except PipelineStepFailed as e:
        if e.step not in ("normalize", "load"):
            raise  # reading the source: the connectors' own errors, written without a row's value
        cause: BaseException = e
        while not isinstance(cause, psycopg2.Error) and cause.__cause__:
            cause = cause.__cause__
        why = reason(cause) if isinstance(cause, psycopg2.Error) else type(cause).__name__
        raise SyncFailed(
            f"{e.step} into raw failed: {why}; the next sync tries the same data again"
        ) from None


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
    config: Config, upper_ms: int, error: str, objects: dict[str, tuple[str, ...]]
) -> None:
    """raw may already hold rows newer than the last check: say so in meta, so the answers warn.
    `objects`: per source, the objects to mark. Best effort: when the database itself is down,
    there is nowhere to write."""
    try:
        conn: Any = psycopg2.connect(config.db_url, connect_timeout=5)
    except psycopg2.Error:
        return
    try:
        for source, names in objects.items():
            for obj in names:
                record(conn, Run(source, obj, upper_ms, 0, 0, 0, (), error=error))
        conn.commit()
    except psycopg2.Error:
        conn.rollback()
    finally:
        conn.close()


def main() -> int:
    add_env_file(os.environ)
    runs = run(load(os.environ))
    for r in runs:
        print(f"{r.source} {r.object}: source {r.source_count}, raw {r.raw_count}, "
              f"deleted {r.deleted}, lost {len(r.lost_ids)}, {'ok' if r.ok else 'NOT OK'}")  # fmt: skip
    return 0 if all(r.ok for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
