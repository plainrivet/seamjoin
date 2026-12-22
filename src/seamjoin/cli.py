"""The `seamjoin` command: sync, serve and status for one deployment folder."""

import argparse
import os
import sys
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime
from typing import Any

import psycopg2  # type: ignore[import-untyped]

from seamjoin import layers
from seamjoin.config import (
    FOLDER,
    Config,
    ConfigError,
    SyncError,
    add_env_file,
    load,
    stale_after,
)
from seamjoin.connectors import configured
from seamjoin.meta import LATEST, OWN, REFUSED, STARTED, VIEWS
from seamjoin.sync import SyncAlreadyRunning

HELP = f"""\
The deployment folder holds seamjoin.toml, translate/*.sql, questions/ and a .env file that its
.gitignore excludes. Give it with --deployment or {FOLDER}. Variables in <folder>/.env are used only when
the environment does not already set (or sets empty): a variable set in the environment wins.

Exit codes: 0 done and every check ok; 1 a check not ok, a source or the database cannot be
reached or refused something (one line), or any other failure (printed as a traceback); 2 configuration or usage error (argparse uses 2 too);
3 another sync is running; 130 stopped by Ctrl-C.

A sync stopped by a wrong setting is told by `status` and by every answer until a sync succeeds.
Only this command tells it when it got no right SEAMJOIN_DB_URL (one in the .env of a folder not
given or not found, say) or when no sync has run yet."""

REFUSAL = (
    "SELECT finished_at FROM meta.sync_runs"
    f" WHERE (source, object) = ('{OWN}', '{REFUSED}') ORDER BY id DESC LIMIT 1"
)


def status(config: Config) -> int:
    """Per source and object the folder names: data as of the last finished check and the latest
    sync's outcome, or that it was never synced; the same outcome for the views, and whether the
    folder's files changed since they were built; then the latest sync refused because another was
    running. 0 when every latest outcome is ok, the views are those of the files and no data is
    older than stale_after_hours; 1 otherwise (also while a sync runs) or when none has run. A wrong
    file is a ConfigError, after the rest is printed. Reads meta, not business.freshness, which the
    first good sync builds."""
    named = {(c.NAME, o) for c in configured(config.settings) for o in c.objects(config.settings)}
    with closing(psycopg2.connect(config.db_url, connect_timeout=5)) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('meta.sync_runs') IS NOT NULL")
        if not cur.fetchone()[0]:
            print("No sync has run yet.")
            return 1
        cur.execute(LATEST)
        latest: list[Any] = [r for r in cur.fetchall() if r[:2] in named | {(OWN, VIEWS)}]
        cur.execute(REFUSAL)
        refused = cur.fetchone()
        never = sorted(named - {r[:2] for r in latest})
        good = bool(latest) and all(row[4] for row in latest) and not never
        running = any(row[7] == STARTED for row in latest)
        limit, now = stale_after(config.settings), datetime.now(UTC)
        for row in _lines(latest):
            print(row)
        for source, obj in never:
            print(f"{source} {obj}: never synced")
        for source, obj, as_of, *_ in latest:
            if limit and as_of and (source, obj) != (OWN, VIEWS) and now - as_of > limit:
                print(
                    f"{source} {obj}: older than stale_after_hours: check that the sync still runs"
                )
                good = False
        if refused:
            print(f"Latest refused sync (another was running): {refused[0]}")
        if not running and not layers.built(cur, config):
            print("settings, views and questions: not those of the folder's files: run the sync")
            good = False
    return 0 if good else 1


def _lines(latest: list[Any]) -> Iterator[str]:
    for source, obj, as_of, finished, ok, lost, empty, error in latest:
        outcome = (
            "ok"
            if ok
            else "started, not finished (still running, or stopped)"
            if error == STARTED
            else f"failed ({error})"
            if error
            else "source listed nothing; deletions not applied"
            if empty
            else f"{lost} record(s) lost"
        )
        what = (
            "settings, views and questions:"
            if (source, obj) == (OWN, VIEWS)
            else f"{source} {obj}: data as of {as_of or 'never'};"
        )
        yield f"{what} latest sync {finished}: {outcome}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="seamjoin", epilog=HELP, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=("sync", "serve", "status"))
    parser.add_argument("--deployment", metavar="<folder>", help=f"default: ${FOLDER}")
    args = parser.parse_args(argv)
    if args.deployment:
        os.environ[FOLDER] = args.deployment
    try:
        if args.command == "serve":
            from seamjoin.mcp import server

            server.main()
            return 0
        if args.command == "sync":
            from seamjoin import sync

            return sync.main()
        add_env_file(os.environ)
        return status(load(os.environ))
    except ConfigError as e:
        print(f"seamjoin: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("seamjoin: stopped; the next sync reads again what is missing", file=sys.stderr)
        return 130
    except SyncAlreadyRunning as e:
        print(f"seamjoin: {e}", file=sys.stderr)
        return 3
    except psycopg2.OperationalError as e:  # the class only: the text names the host and user
        print(f"seamjoin: the database cannot be reached ({type(e).__name__})", file=sys.stderr)
        return 1
    except Exception as e:  # dlt wraps what a source raises while it is read
        cause: BaseException | None = e
        while cause and not isinstance(cause, SyncError):
            cause = cause.__cause__
        if not cause:
            raise
        print(f"seamjoin: the sync failed: {cause}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
