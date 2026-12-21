"""The `seamjoin` command: sync, serve and status for one deployment folder."""

import argparse
import os
import sys
from contextlib import closing
from typing import Any

import psycopg2  # type: ignore[import-untyped]

from seamjoin.config import FOLDER, ConfigError, add_env_file, load
from seamjoin.sync import SyncAlreadyRunning

HELP = f"""\
The deployment folder holds seamjoin.toml, translate/*.sql, questions/ and a .env file that its
.gitignore excludes. Give it with --deployment or {FOLDER}. Variables in <folder>/.env are used only when
the environment does not already set (or sets empty): a variable set in the environment wins.

Exit codes: 0 done and every check ok; 1 a check not ok, the database cannot be reached, or any
other failure (printed as a traceback); 2 configuration or usage error (argparse uses 2 too);
3 another sync is running."""

# The same rows as the view business.freshness (layers/business.sql), read from meta directly:
# status must work before the first layer build. A change to one belongs in the other.
LATEST = """
SELECT DISTINCT ON (r.source, r.object) r.source, r.object,
       (SELECT max(c.as_of) FROM meta.sync_runs c
        WHERE (c.source, c.object) = (r.source, r.object) AND c.error IS NULL),
       r.finished_at, r.ok, r.lost, r.refused_empty_source, r.error
FROM meta.sync_runs r WHERE r.object <> 'sync'
ORDER BY r.source, r.object, r.id DESC
"""
REFUSAL = "SELECT finished_at FROM meta.sync_runs WHERE object = 'sync' ORDER BY id DESC LIMIT 1"
NOT_STORED = (
    "Not stored: a failure while rebuilding the views or checking the questions leaves only the "
    "sync's exit code and its log. Also: a failure while reading deal-contact links is shown as failed, but the data-as-of "
    "time shown is that of the last check, which does not cover the links."
)


def status(db_url: str) -> int:
    """Per source and object: data as of the last finished check and the latest sync's outcome;
    then the latest sync refused because another was running. 0 when every latest outcome is
    ok, 1 otherwise or when no sync has run."""
    with closing(psycopg2.connect(db_url, connect_timeout=5)) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('meta.sync_runs') IS NOT NULL")
        if not cur.fetchone()[0]:
            print("No sync has run yet.")
            return 1
        cur.execute(LATEST)
        latest: list[Any] = cur.fetchall()
        cur.execute(REFUSAL)
        refused = cur.fetchone()
    for source, obj, as_of, finished, ok, lost, empty, error in latest:
        outcome = (
            "ok"
            if ok
            else f"failed ({error})"
            if error
            else "source listed nothing; deletions not applied"
            if empty
            else f"{lost} record(s) lost"
        )
        print(f"{source} {obj}: data as of {as_of or 'never'}; latest sync {finished}: {outcome}")
    if refused:
        print(f"Latest refused sync (another was running): {refused[0]}")
    print(NOT_STORED)
    return 0 if latest and all(row[4] for row in latest) else 1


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
        return status(load(os.environ).db_url)
    except ConfigError as e:
        print(f"seamjoin: {e}", file=sys.stderr)
        return 2
    except SyncAlreadyRunning as e:
        print(f"seamjoin: {e}", file=sys.stderr)
        return 3
    except psycopg2.OperationalError as e:  # the class only: the text names the host and user
        print(f"seamjoin: the database cannot be reached ({type(e).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
