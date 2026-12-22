"""One sync: per configured connector, load changes into `raw` with dlt and check the copy;
then rebuild `core` and `business`. One sync at a time: a second one refuses.

Run: seamjoin sync --deployment <folder>   (or python -m seamjoin.sync with SEAMJOIN_DEPLOYMENT)
"""

import os
import shutil
import sys
import time
from contextlib import closing, suppress
from pathlib import Path
from types import ModuleType
from typing import Any

import dlt
import psycopg2  # type: ignore[import-untyped]  # no stubs: not downloading types-psycopg2
from dlt.common.pipeline import get_dlt_pipelines_dir
from dlt.destinations.impl.postgres.configuration import PostgresCredentials
from dlt.pipeline.exceptions import PipelineStepFailed

from seamjoin import layers
from seamjoin.config import Config, ConfigError, SyncError, add_env_file, load, place
from seamjoin.connectors import configured
from seamjoin.meta import OWN, REFUSED, STARTED, VIEWS, Run, ensure_table, record
from seamjoin.pgerrors import reason

# HubSpot says new and changed records may take "a few moments" to reach search; the upper
# bound stays this far behind this machine's clock (an estimate). A record that reaches search
# later than this, or a clock more than this ahead of HubSpot's, is passed by the incremental
# read; reconciliation finds it lost (older or absent in raw) and the same sync reads it once
# more. If search still lacks it then, it stays reported as lost, not silently.
SEARCH_LAG_MS = 5 * 60 * 1000
LOCK = "meta.sync_lock"  # an empty table: its lock marks a running sync


class SyncFailed(SyncError):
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
    connectors = _checked(config)  # a configuration error stops the sync before meta is written
    upper_ms = (now_ms if now_ms is not None else int(time.time() * 1000)) - SEARCH_LAG_MS
    objects = {c.NAME: c.objects(config.settings) for c in connectors}
    try:
        guard = _lock(config.db_url)  # before dlt: two syncs would share its working folder
    except SyncAlreadyRunning as e:
        _record_failure(config.db_url, upper_ms, type(e).__name__, {OWN: (REFUSED,)})
        raise
    except Exception as e:
        _record_failure(config.db_url, upper_ms, type(e).__name__, objects)
        raise
    runs: list[Run] = []
    failed: Exception | None = None
    try:
        # Before anything in raw can change; what stays unfinished keeps this mark (see meta).
        _mark(config.db_url, upper_ms, STARTED, {**objects, OWN: (VIEWS,)})
        for connector in connectors:
            # A connector's failure is recorded for its objects only; the next connector still
            # runs, and the sync then raises the first failure.
            try:
                load = _loader(connector.NAME, config)
                with closing(psycopg2.connect(config.db_url)) as conn:
                    done = connector.sync(config, load, conn, upper_ms, clients)
                    _check_lock(guard)
                    record(conn, done)
                runs += done
            except Exception as e:  # noqa: BLE001 - recorded; the first is raised below
                _record_failure(
                    config.db_url,
                    upper_ms,
                    type(e).__name__,
                    {connector.NAME: objects[connector.NAME]},
                )
                failed = failed or e
        # Also after a connector's failure: the other sources' questions follow their files. A
        # failure here keeps the old views, which read raw live: `record` commits all of it.
        try:
            with closing(psycopg2.connect(config.db_url)) as conn:
                layers.build(conn, layers.sql_texts(config))
                layers.check_questions(conn, config)
                _check_lock(guard)
                record(conn, [Run(OWN, VIEWS, upper_ms)])
        except Exception as e:
            _record_failure(config.db_url, upper_ms, type(e).__name__, {OWN: (VIEWS,)})
            if not failed:
                if isinstance(e, ConfigError):  # the exit code is the same; the load is done
                    raise ConfigError(
                        f"the data was loaded, but the views or questions need a fix: {e}"
                    ) from None
                raise
        if failed:
            raise failed
        return runs
    finally:
        guard.close()


def _checked(config: Config) -> list[ModuleType]:
    """The configured connectors, their settings checked, and the URL as dlt reads it: its own
    error, met later, quotes the whole text with the password."""
    try:
        PostgresCredentials(config.db_url)
    except Exception:  # noqa: BLE001 - whatever dlt raises, none of it is shown
        raise ConfigError(
            "SEAMJOIN_DB_URL must look like postgresql://<user>:<password>@<host>:<port>/<database>"
        ) from None
    connectors = configured(config.settings)
    for connector in connectors:
        connector.check(config)
    return connectors


def _work(config: Config) -> Path:
    """Where dlt works: a folder of this database only. In a shared one a sync could load another
    installation's rows into its own database, or delete the files of a sync that is running."""
    base = Path(config.pipelines_dir or get_dlt_pipelines_dir())
    return base / f"seamjoin_{place(config.db_url)}"


def _loader(name: str, config: Config) -> Any:
    """Runs dlt resources into `raw`, one dlt pipeline per connector.

    dlt's working folder (~/.dlt/pipelines by default) is deleted before and after each load. It
    holds a copy of the rows, which would outlive a person's deletion from the source and from
    raw. It also holds what a killed or refused load left, which dlt would first try to finish;
    when a row had reached Postgres just before a kill, it is refused each time, for ever. Without
    the folder dlt takes the cursor of the last finished load from `raw`: the rows are read
    again and merged by key."""
    folder = _work(config) / f"seamjoin_{name}"

    def forget() -> None:
        if folder.exists():
            shutil.rmtree(folder)

    def load(resources: list[Any]) -> None:
        pipeline = dlt.pipeline(
            pipeline_name=folder.name,
            pipelines_dir=str(folder.parent),
            destination=dlt.destinations.postgres(credentials=config.db_url),
            dataset_name="raw",
        )
        try:
            _load(pipeline, resources)
        finally:
            forget()

    forget()
    return load


def _load(pipeline: Any, *resources: Any) -> None:
    """Runs dlt; its errors come out without a row's value, and Ctrl-C as Ctrl-C."""
    try:
        pipeline.run(*resources)
    except PipelineStepFailed as e:
        inner: BaseException | None = e
        while inner:  # dlt wraps Ctrl-C too: taken for a failure, the sync would go on
            if isinstance(inner, KeyboardInterrupt):
                raise KeyboardInterrupt from None
            inner = inner.__cause__ or inner.__context__
        if e.step not in ("normalize", "load"):
            raise  # reading the source: the connectors' own errors, written without a row's value
        cause: BaseException = e
        while not isinstance(cause, psycopg2.Error) and cause.__cause__:
            cause = cause.__cause__
        why = reason(cause) if isinstance(cause, psycopg2.Error) else type(cause).__name__
        raise SyncFailed(
            f"{e.step} into raw failed: {why}; the next sync reads the same data again"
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
            ensure_table(cur)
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


def _check_lock(guard: Any) -> None:
    """Before a row says ok. The lock lives as long as its connection: if that broke, another sync
    may have run, and changed `raw`, beside this one."""
    try:
        with guard.cursor() as cur:
            cur.execute("SELECT 1")
    except psycopg2.Error:
        raise SyncFailed(
            "the connection that kept other syncs out was lost, so another may have run at the same"
            " time: this one does not count as finished"
        ) from None


def _mark(db_url: str, upper_ms: int, error: str, objects: dict[str, tuple[str, ...]]) -> None:
    """One row per object, `objects` being those of each source."""
    with closing(psycopg2.connect(db_url, connect_timeout=5)) as conn:
        record(
            conn, [Run(s, o, upper_ms, error=error) for s, names in objects.items() for o in names]
        )


def _record_failure(
    db_url: str, upper_ms: int, error: str, objects: dict[str, tuple[str, ...]]
) -> None:
    """Best effort: when the database itself is down there is nowhere to write, and the mark of
    the start stands."""
    with suppress(psycopg2.Error):
        _mark(db_url, upper_ms, error, objects)


def main() -> int:
    try:
        add_env_file(os.environ)
        config = load(os.environ)
        _checked(config)
    except ConfigError as e:  # told by answers and `status` too, when the database is known
        if url := os.environ.get("SEAMJOIN_DB_URL", "").strip():
            _record_failure(url, int(time.time() * 1000), type(e).__name__, {OWN: (VIEWS,)})
        raise
    runs = run(config)
    for r in runs:
        print(f"{r.source} {r.object}: source {r.source_count}, raw {r.raw_count}, "
              f"deleted {r.deleted}, lost {len(r.lost_ids)}, {'ok' if r.ok else 'NOT OK'}")  # fmt: skip
    return 0 if all(r.ok for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
