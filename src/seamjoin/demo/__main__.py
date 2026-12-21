"""The demo in one command, from a clone, with only Docker and uv: uv run python -m seamjoin.demo

It takes the local Postgres (or starts it from docker-compose.yml), fills a bookings database, runs
the emulated HubSpot, syncs examples/demo with the product's own sync and asks the question
`missed_visits` through the MCP server, started as Claude Desktop starts it.

- The demo has databases and roles of its own (names from PREFIX). Its roles carry MARK as their
  Postgres comment, and its databases belong to its sync role; anything else with such a name is
  somebody's, and the demo stops before it changes anything. Its databases are made anew on every
  run and stay after it, to look at.
- A server that already answers at the port with the local password is used as it is, whichever
  clone started it: Docker is not asked to start one. It is asked only to start, never to
  recreate, a container of the demo's own: its Compose project name carries the port. While this
  clone's container for the port exists, every run ends with how to remove it, however it ends.
- The data is generated for the moment of the run, so it is as fresh as the answer says.
- Role passwords are random, written nowhere and replaced by the next run.
"""

import asyncio
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit
from zoneinfo import ZoneInfo

import psycopg2  # type: ignore[import-untyped]
from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client
from psycopg2 import sql

import seamjoin
from seamjoin import roles, sync
from seamjoin.config import ConfigError, load, read_settings, timezone
from seamjoin.demo import bookings, bookings_db, company
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.pgerrors import reason

ROOT = Path(__file__).parents[3]  # the clone: docker-compose.yml and examples/ are not packaged
COMPOSE = ROOT / "docker-compose.yml"
DEPLOYMENT = ROOT / "examples" / "demo"
COMMAND = "uv run python -m seamjoin.demo"
PREFIX = "seamjoin_demo"
MARK = "made by `uv run python -m seamjoin.demo`"  # fixed: roles of earlier runs start with it
SEED = 1
TOOL = "missed_visits"
START_SECONDS = 60  # for a new container to accept connections; an estimate


class DemoError(Exception):
    """The demo cannot go on; the message is one line that says what to do."""


def _answers(url: str) -> bool:
    try:
        psycopg2.connect(url, connect_timeout=3).close()
    except psycopg2.OperationalError:
        return False
    return True


def _taken(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=2).close()
    except OSError:
        return False
    return True


def _url(port: int, password: str) -> str:
    # sslmode: the container has no TLS, whatever PGSSLMODE says
    secret = quote(password, safe="")
    return f"postgresql://seamjoin:{secret}@127.0.0.1:{port}/postgres?sslmode=disable"


def _elsewhere(port: int, password: str) -> str:
    """What to run when this port will not do: at the next one where the demo's server already
    answers or nothing listens. The project name follows the port, so it stays true later."""
    later = (*range(port + 1, 65536), *range(56433, 65536))
    free = next(p for p in later if not _taken(p) or _answers(_url(p, password)))
    return f"Give the demo a Postgres of its own: SEAMJOIN_PG_PORT={free} {COMMAND}"


def _project(port: int) -> str:
    return f"seamjoin-demo-{port}"


def _tell_removal(port: int) -> None:
    """How to remove the container this clone's demo made for the port, running or stopped, if
    Docker knows one. Docker absent, not running or silent: nothing is said."""
    labels = {"project": _project(port), "project.config_files": str(COMPOSE)}
    filters = [f"--filter=label=com.docker.compose.{k}={v}" for k, v in labels.items()]
    try:
        found = subprocess.run(["docker", "ps", "--all", "--quiet", *filters],
                               capture_output=True, text=True, check=False, timeout=10)  # fmt: skip
    except (OSError, subprocess.TimeoutExpired):
        return
    if found.stdout.strip():
        print(
            f"The demo's container for port {port} stays. To remove it with everything in it:\n"
            f"  docker compose -p {_project(port)} down -v"
        )


def local_postgres(port: int, password: str) -> str:
    """The server's URL. Variables and defaults as in docker-compose.yml."""
    url = _url(port, password)
    if _answers(url):
        print(f"Postgres: using the one already running at 127.0.0.1:{port}")
        return url
    if _taken(port):
        raise DemoError(
            f"port {port} is in use by something that is not a ready seamjoin Postgres with the "
            f"local password. {_elsewhere(port, password)}"
        )
    print("Starting Postgres in Docker (the first time it downloads the image)...", flush=True)
    try:
        done = subprocess.run(
            ["docker", "compose", "-p", _project(port), "-f", str(COMPOSE),
             "up", "--detach", "--no-recreate", "postgres"],
            env={**os.environ, "SEAMJOIN_PG_PORT": str(port), "SEAMJOIN_PG_PASSWORD": password},
            capture_output=True, text=True, check=False,
        )  # fmt: skip
    except FileNotFoundError:
        raise DemoError("Docker is not installed: install it, start it and run again") from None
    if done.returncode:
        said = (done.stderr.strip() or "no message").splitlines()[-1]
        raise DemoError(f"Docker did not start Postgres; is Docker running? It said: {said}")
    deadline = time.monotonic() + START_SECONDS
    while not _answers(url):
        if time.monotonic() > deadline:
            raise DemoError(
                f"the Postgres container does not answer at 127.0.0.1:{port}: it was made with "
                f"another password, or is still starting. {_elsewhere(port, password)}"
            )
        time.sleep(0.5)
    print(f"Postgres: started in Docker at 127.0.0.1:{port}")
    return url


@contextmanager
def own_databases(server_url: str, prefix: str) -> Iterator[None]:
    """Two empty databases and two roles of the demo's own. Inside, no second demo can start."""
    databases = (prefix, f"{prefix}_bookings")
    sync_role, mcp_role = f"{prefix}_sync", f"{prefix}_mcp"
    with closing(psycopg2.connect(server_url, connect_timeout=5)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (prefix,))
            if not cur.fetchone()[0]:  # held by the connection: it goes with the process
                raise DemoError("another run of the demo is not finished: wait for it, run again")
            cur.execute(
                """SELECT 'role', rolname,
                          coalesce(starts_with(shobj_description(oid, 'pg_authid'), %s), false)
                   FROM pg_roles WHERE rolname = ANY(%s)
                   UNION ALL
                   SELECT 'database', datname, pg_get_userbyid(datdba) = %s
                   FROM pg_database WHERE datname = ANY(%s)""",
                (MARK, [sync_role, mcp_role], sync_role, list(databases)),
            )
            found = cur.fetchall()
            for kind, name, ours in found:  # all of them, before the first change
                if not ours:
                    raise DemoError(
                        f"the {kind} {name} exists and this demo did not make it, so nothing was "
                        "changed: rename or remove it yourself, then run again"
                    )
            existing = {name for _, name, _ in found}
            # A run stopped at any point leaves nothing the next one would take for somebody's: a
            # role and its mark are one request, so one transaction, and a database is born owned.
            for name in (sync_role, mcp_role):
                if name not in existing:
                    cur.execute(
                        sql.SQL("CREATE ROLE {0}; COMMENT ON ROLE {0} IS {1}").format(
                            sql.Identifier(name), sql.Literal(MARK)
                        )
                    )
            for name in databases:
                if name in existing:
                    try:
                        cur.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
                    except psycopg2.errors.ObjectInUse:
                        raise DemoError(
                            f"a program is connected to the demo's database {name}: close it and "
                            "run again"
                        ) from None
                cur.execute(
                    sql.SQL("CREATE DATABASE {} OWNER {}").format(
                        sql.Identifier(name), sql.Identifier(sync_role)
                    )
                )
        yield


async def ask(db_url: str) -> dict[str, Any]:
    """The tool's answer from the MCP server in a process of its own, with the read-only role."""
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "seamjoin.mcp.server"],
        env={
            "SEAMJOIN_DEPLOYMENT": str(DEPLOYMENT),
            "SEAMJOIN_MCP_DB_URL": db_url,
            "PYTHONPATH": str(Path(seamjoin.__file__).parents[1]),  # the code of this command
        },
    )
    with tempfile.TemporaryFile("w+") as log:
        try:
            async with Client(stdio_client(params, errlog=log)) as client:
                result = await client.call_tool(TOOL, {})
        except Exception:  # noqa: BLE001 - "Connection closed", whatever the reason: the log has it
            log.seek(0)  # the server's own texts, which never quote its database URL
            said = (log.read().strip() or "nothing").splitlines()[-1]
            raise DemoError(f"the MCP server stopped; its last words: {said}") from None
    if result.is_error or result.structured_content is None:
        said = " ".join(getattr(c, "text", "") for c in result.content)
        raise DemoError(f"the tool {TOOL} did not answer: {said}")
    return dict(result.structured_content)


def readable(answer: dict[str, Any], zone: str) -> str:
    """The answer for the owner of the business: every number is a field of the tool's answer."""

    def local(stamp: str) -> datetime:
        return datetime.fromisoformat(stamp).astimezone(ZoneInfo(zone))

    (week,) = answer["weeks"]
    as_of, ends = local(answer["data_as_of"]), local(week["week_ends_at"])
    lines = [
        "Question: how many visits were missed or cancelled in the week of the data, and for how",
        "many of them does the client have an open deal? (visits: Bookings, deals: HubSpot)",
        "",
        f"  In the week from Monday {local(week['week_starts_at']):%d %B %Y} ({zone} time)",
        f"  Data as of {as_of:%d %B %H:%M}",
        f"  {week['total_visits']:>3}  visits missed or cancelled (also those cancelled for later "
        + "in the week), of them:",
        f"  {week['with_open_deal']:>3}    the client has an open deal",
        f"  {week['no_open_deal']:>3}    no open deal found",
        f"  {week['cannot_tell']:>3}    cannot tell whether there is an open deal: "
        + f"{week['ambiguous']} match several HubSpot contacts, {week['no_contact']} match none",
    ]
    if as_of < ends:
        lines.append("  At the data time the week was not over: the counts may still grow.")
    if answer["warning"]:
        lines.insert(3, f"  Warning: {answer['warning']}")
    return "\n".join(lines)


def run(server_url: str, *, prefix: str = PREFIX, now: datetime | None = None) -> None:
    """Everything after Postgres answers. `now`: the data time, by default this moment less the
    time the sync always stays behind the clock, so data and sync agree on the week."""
    lag = timedelta(milliseconds=sync.SEARCH_LAG_MS)
    now = now or (datetime.now(UTC) - lag).replace(microsecond=0)
    zone = timezone(read_settings(DEPLOYMENT))
    server = urlsplit(server_url)

    def role_url(role: str, password: str) -> str:
        netloc = f"{role}:{password}@{server.hostname}:{server.port or 5432}"
        return server._replace(netloc=netloc, path=f"/{prefix}").geturl()

    sync_role, mcp_role = f"{prefix}_sync", f"{prefix}_mcp"
    sync_password, mcp_password, token = (secrets.token_hex(16) for _ in range(3))
    with own_databases(server_url, prefix), tempfile.TemporaryDirectory() as work:
        bookings_url = bookings_db.database_url(server_url, f"{prefix}_bookings")
        bookings_db.load_visits(bookings_url, bookings.generate(SEED, now)["visits"])
        with closing(psycopg2.connect(bookings_db.database_url(server_url, prefix))) as admin:
            roles.setup(admin, sync_password, mcp_password, sync=sync_role, mcp=mcp_role)
        print(f"Databases: {prefix} (the copy) and {prefix}_bookings (made up, as is HubSpot)")
        with serve(HubSpotState.from_company(company.generate(SEED, now), now), token) as hubspot:
            config = load(
                {
                    "SEAMJOIN_DEPLOYMENT": str(DEPLOYMENT),
                    "SEAMJOIN_DB_URL": role_url(sync_role, sync_password),
                    "SEAMJOIN_HUBSPOT_TOKEN": token,
                    "SEAMJOIN_HUBSPOT_BASE_URL": hubspot,
                    "SEAMJOIN_BOOKINGS_URL": bookings_url,
                    "SEAMJOIN_PIPELINES_DIR": work,
                }
            )
            runs = sync.run(config, now_ms=int((now + lag).timestamp() * 1000))
        if not all(r.ok for r in runs):
            raise DemoError("the sync's check found the copy incomplete: run the demo again")
        copied = ", ".join(f"{r.raw_count} {r.object}" for r in runs)
        print(f"Sync: {copied}; the copy was checked against both sources")
        answer = asyncio.run(ask(role_url(mcp_role, mcp_password)))
        print(f"MCP server: asked the tool {TOOL}, as a role that can only read\n")
        print(readable(answer, zone))
        print(
            f"\nStays in Postgres: databases {prefix}, {prefix}_bookings and roles {sync_role}, "
            f"{mcp_role}. The next run empties and reuses them."
        )


def _stopped(e: BaseException | None) -> bool:
    """Ctrl-C, also when dlt caught it during a load and raised an error of its own from it."""
    while e and not isinstance(e, KeyboardInterrupt):
        e = e.__cause__ or e.__context__
    return e is not None


def main() -> int:
    # Without this dlt takes the first Ctrl-C during a load for itself, and may then finish the
    # load and go on. Nothing here is worth finishing: the next run makes all of it anew.
    os.environ["RUNTIME__INTERCEPT_SIGNALS"] = "false"
    for name in ("NO_PROXY", "no_proxy"):  # the emulated HubSpot is on this machine
        kept = os.environ.get(name) or os.environ.get(name.swapcase())
        os.environ[name] = ",".join(filter(None, (kept, "127.0.0.1", "localhost")))
    port = 0
    print("seamjoin demo: emulated HubSpot, invented people. No AI model is called, no key needed.")
    try:
        if not DEPLOYMENT.is_dir():
            raise DemoError("the demo needs the repository: clone it and run this in the clone")
        given = os.environ.get("SEAMJOIN_PG_PORT") or "56432"
        if not (given.isdecimal() and 0 < int(given) < 65536):
            raise DemoError(f"SEAMJOIN_PG_PORT is {given!r}: set it to a port, 1 to 65535")
        port, password = int(given), os.environ.get("SEAMJOIN_PG_PASSWORD") or "seamjoin_local"
        run(local_postgres(port, password))
    except BaseException as e:
        sys.stdout.flush()  # into a file or a pipe too, what was done stands before the error
        if _stopped(e):
            print("seamjoin demo: stopped; run it again at any time", file=sys.stderr)
            return 130
        if isinstance(e, psycopg2.Error):
            advice = f"Run it again; if this repeats: {_elsewhere(port, password)}"
            print(f"seamjoin demo: Postgres refused: {reason(e)}. {advice}", file=sys.stderr)
        elif isinstance(e, (DemoError, ConfigError, sync.SyncFailed, sync.SyncAlreadyRunning)):
            print(f"seamjoin demo: {e}", file=sys.stderr)
        else:
            raise  # a defect: its traceback is what a report of it needs
        return 1
    finally:
        if port:
            _tell_removal(port)
    return 0


if __name__ == "__main__":
    sys.exit(main())
