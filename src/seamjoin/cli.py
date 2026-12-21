"""The `seamjoin` command: sync, serve and status for one deployment folder."""

import argparse
import os
import sys
from contextlib import closing
from typing import Any

import psycopg2  # type: ignore[import-untyped]

from seamjoin.config import FOLDER, Config, ConfigError, add_env_file, load
from seamjoin.connectors import configured
from seamjoin.meta import LATEST, OWN, REFUSED, STARTED, VIEWS
from seamjoin.sync import SyncAlreadyRunning

HELP = f"""\
The deployment folder holds seamjoin.toml, translate/*.sql, questions/ and a .env file that its
.gitignore excludes. Give it with --deployment or {FOLDER}. Variables in <folder>/.env are used only when
the environment does not already set (or sets empty): a variable set in the environment wins.

Exit codes: 0 done and every check ok; 1 a check not ok, the database cannot be reached, or any
other failure (printed as a traceback); 2 configuration or usage error (argparse uses 2 too);
3 another sync is running.

A sync stopped by a wrong setting is told by `status` and by every answer until a sync succeeds.
Only this command tells it when it got no right SEAMJOIN_DB_URL (one in the .env of a folder not
given or not found, say) or when no sync has run yet."""

REFUSAL = (
    "SELECT finished_at FROM meta.sync_runs"
    f" WHERE (source, object) = ('{OWN}', '{REFUSED}') ORDER BY id DESC LIMIT 1"
)


def status(config: Config) -> int:
    """Per source and object the folder names: data as of the last finished check and the latest
    sync's outcome; the same outcome for the views; then the latest sync refused because another was
    running. 0 when every latest outcome is ok, 1 otherwise (also while a sync runs) or when none
    has run. Reads meta, not business.freshness, which the first good sync builds."""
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
        print(f"{what} latest sync {finished}: {outcome}")
    if refused:
        print(f"Latest refused sync (another was running): {refused[0]}")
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
        return status(load(os.environ))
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
