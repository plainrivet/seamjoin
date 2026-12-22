"""Canaries: no personal data or credential reaches logs, errors, the audit or answers.

Two tests, both through a real sync and the real MCP server:
  * HubSpot only (the demo cut to its HubSpot sections): the generator's personal-data canaries
    (a contact's name, email and phone, a prompt injection in a note), a secret pasted into a
    contact field, and credentials made to be found: the HubSpot token and both role passwords;
  * both sources of the demo folder: a bookings visit whose client_name, phone, email and address
    are canaries, a secret pasted into the email of another visit, and the bookings database's
    password (the login of a role made for the test), next to every row the generator wrote.

Paths run: a first sync, a second one after a change (a visit changed and another added in the
source), a sync that changes nothing, a load that Postgres refuses (the failing row is in its
message) and the next sync that loads the package it left, and the failures a source has: wrong
password, database down, a column renamed away, a column of a type that is not read, a value the
driver cannot read. Then every tool of the demo (`describe` and the five questions) with
no argument, with a refused one, with the database down, with a wrong password and with no
database setting. Searched: logs (the audit lines too), stdout and stderr, every exception with
its causes, all of `meta` read from the database, every file dlt writes, and the answers.
By design an answer may hold a client's name and the last four digits of a phone number and
nothing else of the person: a name is returned as typed, so a secret typed into one would be
returned too (not tested). Everywhere else not even the name may appear. The pasted secret sits
in a field no answer returns, and the address is never read.
Not searched: Postgres's own server log, files outside the test's dlt folder, and the tools before
the first sync (no views yet). Limit: notes are not emulated and not synced yet (no note reaches
raw), so the injection canary is searched for but cannot appear. Deal names are typed by hand and
are returned in answers by design.
What stays on disk: only what a killed sync left, until the next sync of that source deletes it
(tested: a package left between normalize and load, in both tests). `meta` keeps the key of a lost row, which is personal data
when a table's key is an e-mail or a phone: here the keys are numbers. A generated client's name
of 8 characters or fewer is not searched for: it could be part of another word.
"""

import asyncio
import gzip
import json
import logging
import os
import re
import secrets
from collections.abc import Iterator
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dlt
import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO, demo_config, hubspot_only, server
from dlt.pipeline.exceptions import PipelineStepFailed
from mcp import Client
from mcp.server.mcpserver import MCPServer
from psycopg2 import sql
from testdb import ADMIN_URL, HOST, MAINTENANCE_URL, MCP, PORT, SYNC, url

from seamjoin import sync
from seamjoin.config import Config, ConfigError
from seamjoin.config import load as load_config
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.connectors.postgres import Source
from seamjoin.connectors.postgres.raw import changed
from seamjoin.connectors.postgres.reconcile import at
from seamjoin.connectors.postgres.settings import settings
from seamjoin.connectors.postgres.source import SyncError
from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import generate as generate_visits
from seamjoin.demo.company import (
    CANARY_INJECTION,
    CANARY_PII_EMAIL,
    CANARY_PII_NAME,
    CANARY_PII_PHONE,
    CANARY_SECRET,
    generate,
)
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.mcp.server import build_server
from seamjoin.pgerrors import reason
from seamjoin.roles import main as roles_main
from seamjoin.roles import setup

pytestmark = pytest.mark.db

TOKEN = "pat-canary-token-7f3a"
SYNC_PW, MCP_PW = "canary-sync-pw-7f3a", "canary-mcp-pw-7f3a"
CANARIES = [
    CANARY_PII_NAME, CANARY_PII_EMAIL, CANARY_PII_PHONE, CANARY_INJECTION, "canary-inject-7f3a",
    CANARY_SECRET, TOKEN, SYNC_PW, MCP_PW,
]  # fmt: skip
NOW = datetime(2026, 12, 1, tzinfo=UTC)
COMPANY = generate(1, NOW)


@pytest.fixture
def ready(test_database: None, tmp_path: Path) -> Iterator[tuple[Config, Path, HubSpotState]]:
    try:
        admin = psycopg2.connect(ADMIN_URL, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("no Postgres: run `docker compose up -d`")
    with admin.cursor() as cur:
        for schema in ("business", "core", "raw", "raw_staging", "meta"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    admin.commit()
    setup(admin, SYNC_PW, MCP_PW, sync=SYNC, mcp=MCP)
    admin.close()
    state = HubSpotState.from_company(COMPANY, NOW)
    with serve(state, TOKEN) as base:
        yield demo_config(url(SYNC, SYNC_PW), TOKEN, base, str(tmp_path / "dlt")), tmp_path, state


def sync_at(config: Config, hours: int = 0) -> None:
    at = NOW + timedelta(minutes=5, hours=hours)
    hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01, max_attempts=2)
    sync.run(config, now_ms=int(at.timestamp() * 1000), hub=hub)


def tool(
    monkeypatch: pytest.MonkeyPatch,
    db_url: str | None,
    name: str = "stale_deals",
    srv: MCPServer | None = None,
    **args: Any,
) -> str:
    if db_url is None:
        monkeypatch.delenv("SEAMJOIN_MCP_DB_URL", raising=False)
    else:
        monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", db_url)

    async def go() -> Any:
        async with Client(srv or server()) as c:
            return await c.call_tool(name, args)

    out = asyncio.run(go())
    return json.dumps(out.structured_content) + " ".join(
        getattr(c, "text", "") for c in out.content
    )


def chain(e: BaseException | None) -> str:
    texts = []
    while e is not None:  # as a traceback prints it: `from None` ends it
        texts.append(f"{type(e).__name__}: {e} {e.args!r}")
        e = e.__cause__ or (None if e.__suppress_context__ else e.__context__)
    return "\n".join(texts)


def meta_text() -> str:
    """Every row of every table of `meta`, as an admin reads it."""
    conn = psycopg2.connect(ADMIN_URL)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                " WHERE n.nspname = 'meta' AND c.relkind IN ('r', 'p') ORDER BY 1"
            )
            tables = [name for (name,) in cur.fetchall()]
            lines = []
            for name in tables:
                cur.execute(sql.SQL("SELECT t::text FROM meta.{} t").format(sql.Identifier(name)))
                lines += [f"{name}: {row}" for (row,) in cur.fetchall()]
        return "\n".join(lines)
    finally:
        conn.close()


def written(folder: Path) -> list[str]:
    """The text of every file under `folder`, compressed ones unpacked."""
    texts = []
    for path in folder.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            data = gzip.decompress(data) if path.suffix == ".gz" else data
            texts.append(data.decode("utf-8", "replace"))
    return texts


def test_no_canary_leaves_through_logs_errors_audit_or_answers(
    ready: tuple[Config, Path, HubSpotState],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    config, tmp, state = ready
    caplog.set_level(logging.DEBUG)
    seen: list[str] = []
    base = config.env["SEAMJOIN_HUBSPOT_BASE_URL"]

    for name, value in (
        ("SEAMJOIN_DB_URL", config.db_url),
        ("SEAMJOIN_HUBSPOT_TOKEN", TOKEN),
        ("SEAMJOIN_HUBSPOT_BASE_URL", base),
        ("SEAMJOIN_PIPELINES_DIR", config.pipelines_dir or ""),
        ("SEAMJOIN_DEPLOYMENT", str(hubspot_only())),
    ):
        monkeypatch.setenv(name, value)
    from seamjoin.connectors.hubspot import resources

    left = dlt.pipeline(  # a crash between normalize and load leaves a package with data
        pipeline_name="seamjoin_hubspot",
        destination=dlt.destinations.postgres(credentials=config.db_url),
        dataset_name="raw",
        pipelines_dir=str(sync._work(config)),
    )
    upper = int((NOW + timedelta(minutes=5)).timestamp() * 1000) - sync.SEARCH_LAG_MS
    left.extract(resources(HubSpot(config, search_interval_s=0), upper))  # every contact
    left.normalize()
    assert sync.main() == 0  # through the command line
    sync_at(config, hours=1)  # success again: nothing changed
    for broken in (  # failures: wrong token, database down, wrong password
        demo_config(config.db_url, "pat-wrong", base, str(config.pipelines_dir)),
        demo_config(url(SYNC, SYNC_PW, port=1), TOKEN, base, str(tmp / "dlt2")),
        demo_config(url(SYNC, "wrong-" + SYNC_PW), TOKEN, base, str(tmp / "dlt3")),
    ):
        with pytest.raises(Exception) as caught:
            sync_at(broken, hours=1)
        seen.append(chain(caught.value))

    state.set_now(NOW + timedelta(hours=2))  # every contact changes and lacks a property
    for cid in list(state.records["contacts"]):
        state.update("contacts", cid, firstname="Changed")
    state.drop_property("contacts", "phone")
    with pytest.raises(Exception) as caught:
        sync_at(config, hours=3)
    assert "property phone missing" in chain(caught.value)
    seen.append(chain(caught.value))

    seen.append(tool(monkeypatch, url(MCP, MCP_PW)))  # an answer
    seen.append(tool(monkeypatch, url(MCP, MCP_PW), days=0))  # refused argument
    seen.append(tool(monkeypatch, url(MCP, MCP_PW, port=1)))  # database down
    seen.append(tool(monkeypatch, url(MCP, "wrong-" + MCP_PW)))  # wrong password
    seen.append(tool(monkeypatch, None))  # unexpected failure

    out, err = capfd.readouterr()
    seen += [caplog.text, out, err, meta_text(), *written(tmp)]
    text = "\n".join(seen)
    assert not [c for c in CANARIES if c in text]
    # Contacts reach no output at all, so no contact's email or phone may appear either.
    assert not [c.email for c in COMPANY.contacts if c.email and c.email in text]
    assert not [c.phone for c in COMPANY.contacts if c.phone and c.phone in text]
    assert len(text) > 1000  # the search ran over real output


BOOKINGS_PW = "canary-bookings-pw-3b9c"
VISIT_NAME = "Hanna Canarivska"
VISIT_PHONE = "+380 (00) 777-03-77"
VISIT_EMAIL = "canary.visit.3b9c@example.org"
VISIT_ADDRESS = "Canary Lane 77, apt 7, Kyiv"
VISIT_SECRET = "canary-secret-3b9c-pasted-key"
# Not secret from the name's point of view: an answer returns a client's name and, of the phone,
# its last four digits. Everything else of a person, and every credential, stays out.
VISITS_CANARIES = [VISIT_PHONE, "380007770377", "7770377", "777-03-77", VISIT_EMAIL, VISIT_ADDRESS,
                   VISIT_SECRET, BOOKINGS_PW]  # fmt: skip
ID0 = 9_000_001  # above every generated visit id
LAST_FOUR = "0377"


def canary_visits() -> list[dict[str, Any]]:
    """Three done repairs of one client nobody in HubSpot knows, so that repeat_repairs lists them
    (a name and four digits go out by design). The second visit has the secret in its email."""
    visits = []
    for i, (days, email) in enumerate(((20, VISIT_EMAIL), (40, f"{VISIT_SECRET}@example.org"),
                                       (60, VISIT_EMAIL))):  # fmt: skip
        starts = NOW - timedelta(days=days) + timedelta(hours=10)
        visits.append({
            "id": ID0 + i, "client_name": VISIT_NAME, "phone": VISIT_PHONE, "email": email,
            "address": VISIT_ADDRESS, "starts_at": starts, "type": "repair", "status": "done",
            "created_at": starts - timedelta(days=5), "changed_at": starts + timedelta(hours=1),
        })  # fmt: skip
    return visits


@pytest.fixture
def both_sources(
    ready: tuple[Config, Path, HubSpotState],
) -> Iterator[tuple[Config, Any, Any, list[dict[str, Any]]]]:
    """The demo config with the bookings database (a login of its own, its password a canary);
    the open source connection (autocommit, as its owner) and the visits written to it."""
    config, *_ = ready
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"
    login = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"  # a role: dropped with the database
    visits = [*generate_visits(1, NOW)["visits"], *canary_visits()]
    admin = psycopg2.connect(MAINTENANCE_URL)
    admin.autocommit = True
    bookings_db.create_database(MAINTENANCE_URL, name)
    bookings_db.load_visits(bookings_db.database_url(MAINTENANCE_URL, name), visits)
    with admin.cursor() as cur:
        cur.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(login), sql.Literal(BOOKINGS_PW)
            )
        )
    src = psycopg2.connect(bookings_db.database_url(MAINTENANCE_URL, name))
    src.autocommit = True
    try:
        with src.cursor() as cur:
            cur.execute(sql.SQL("GRANT SELECT ON visits TO {}").format(sql.Identifier(login)))
        demo = demo_config(config.db_url, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                           str(config.pipelines_dir), deployment=DEMO)  # fmt: skip
        env = {**demo.env, "SEAMJOIN_BOOKINGS_URL": bookings_url(login, BOOKINGS_PW, name)}
        yield replace(demo, env=env), src, (login, name), visits
    finally:
        src.close()
        with admin.cursor() as cur:
            cur.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
            cur.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(login)))
        admin.close()


def bookings_url(login: str, password: str, database: str, port: int = PORT) -> str:
    return f"postgresql://{login}:{password}@{HOST}:{port}/{database}"


def everything_kept(tmp: Path) -> str:
    """Every row of every table of the database, whoever made it, and every file of the loader."""
    lines = written(tmp)
    with closing(psycopg2.connect(ADMIN_URL)) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT schemaname, tablename FROM pg_tables"
            " WHERE schemaname NOT IN ('pg_catalog', 'information_schema')"
        )
        for schema, name in cur.fetchall():
            table = sql.Identifier(schema, name)
            cur.execute(sql.SQL("SELECT t::text FROM {} t").format(table))
            lines += [f"{schema}.{name}: {row}" for (row,) in cur.fetchall()]
    return "\n".join(lines)


def test_a_person_deleted_at_the_source_is_nowhere_after_the_next_sync(
    ready: tuple[Config, Path, HubSpotState],
) -> None:
    config, tmp, state = ready
    email = "gone-9c1e@example.org"
    (contact, *_) = state.records["contacts"]
    state.set_now(NOW - timedelta(hours=1))
    state.update("contacts", contact, firstname="Gone-9c1e", email=email)
    sync_at(config)
    kept = everything_kept(tmp)
    assert email in kept and "Gone-9c1e" in kept
    state.delete("contacts", contact)
    sync_at(config, hours=1)
    kept = everything_kept(tmp)
    assert [line[:60] for line in kept.splitlines() if "9c1e" in line.lower()] == []


def test_a_failed_sync_leaves_no_row_on_disk_and_the_next_removes_what_a_killed_one_left(
    ready: tuple[Config, Path, HubSpotState], monkeypatch: pytest.MonkeyPatch
) -> None:
    config, tmp, _ = ready
    monkeypatch.setenv("DATA_WRITER__BUFFER_MAX_ITEMS", "1")  # as a large table: written at once
    emails = [c.email for c in COMPANY.contacts if c.email]
    seen: list[str] = []
    with monkeypatch.context() as patched:
        real = HubSpot.changed

        def breaks(self: HubSpot, object_type: str, *bounds: Any) -> Iterator[Any]:
            yield from real(self, object_type, *bounds)
            raise SyncError("the source went away")

        remove = sync.shutil.rmtree

        def look_first(folder: Path) -> None:
            seen.extend(written(folder))
            remove(folder)

        patched.setattr(HubSpot, "changed", breaks)
        patched.setattr(sync, "shutil", SimpleNamespace(rmtree=look_first))
        with pytest.raises(Exception, match="the source went away"):
            sync_at(config)
    assert [e for e in emails if e in "".join(seen)]  # the read had begun to write
    assert not written(tmp)
    left = sync._work(config) / "seamjoin_hubspot/load/normalized"
    left.mkdir(parents=True)
    (left / "half").write_text(emails[0])
    sync_at(config, hours=1)
    assert not written(tmp)


def test_two_databases_on_one_machine_never_share_a_working_folder(
    ready: tuple[Config, Path, HubSpotState],
) -> None:
    config, *_ = ready
    other = replace(config, db_url=config.db_url.rsplit("/", 1)[0] + "/another_client")
    assert sync._work(config) != sync._work(other)
    assert sync._work(config) == sync._work(
        replace(config, db_url=config.db_url + "?sslmode=prefer")
    )


@pytest.mark.parametrize("refused_load", [False, True], ids=["", "with_a_refused_load"])
def test_no_booking_canary_leaves_through_logs_errors_audit_or_answers(
    refused_load: bool,
    both_sources: tuple[Config, Any, Any, list[dict[str, Any]]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    config, src, (login, database), visits = both_sources
    caplog.set_level(logging.DEBUG)
    seen: list[str] = []  # everything but the tools' answers
    answers: list[str] = []
    srv = build_server(DEMO)
    tools = list(srv.declared)
    assert len(tools) == 6 and "describe" in tools  # the five questions and `describe`

    def broken(**env: str) -> Config:
        return replace(
            config, env={**config.env, **env}, pipelines_dir=str(tmp_path / secrets.token_hex(3))
        )

    def fails(at: Config, hours: int) -> str:
        with pytest.raises(Exception) as caught:
            sync_at(at, hours=hours)
        seen.append(chain(caught.value))
        return seen[-1]

    def ask() -> None:
        good = url(MCP, MCP_PW)
        for name in tools:
            answers.append(tool(monkeypatch, good, name, srv))
            answers.append(tool(monkeypatch, good, name, srv, nope=1))  # not an argument
            answers.append(
                tool(monkeypatch, good, name, srv, **{p: -1 for p in srv.declared[name]})
            )
            answers.append(tool(monkeypatch, url(MCP, MCP_PW, port=1), name, srv))  # database down
            answers.append(tool(monkeypatch, url(MCP, "wrong-" + MCP_PW), name, srv))
            answers.append(tool(monkeypatch, None, name, srv))  # unexpected failure

    for name, value in (
        ("SEAMJOIN_DB_URL", config.db_url),
        ("SEAMJOIN_HUBSPOT_TOKEN", TOKEN),
        ("SEAMJOIN_HUBSPOT_BASE_URL", config.env["SEAMJOIN_HUBSPOT_BASE_URL"]),
        ("SEAMJOIN_PIPELINES_DIR", str(config.pipelines_dir)),
        ("SEAMJOIN_DEPLOYMENT", str(DEMO)),
        ("SEAMJOIN_BOOKINGS_URL", config.env["SEAMJOIN_BOOKINGS_URL"]),
    ):
        monkeypatch.setenv(name, value)

    sync_at(config)  # the first sync
    ask()

    # A change in the source (a visit changed, one added) and the second sync. With `refused_load`
    # Postgres refuses the load: its message carries the failing row, and the package it leaves
    # is loaded by the next sync (through the command line).
    later = NOW + timedelta(minutes=30)
    with src.cursor() as cur:
        cur.execute("UPDATE visits SET address = 'Moved Lane 1', changed_at = %s WHERE id = %s",
                    (later, ID0))  # fmt: skip
        cur.execute(
            "INSERT INTO visits SELECT %s, client_name, phone, email, address, starts_at, 'repair',"
            " 'done', created_at, %s FROM visits WHERE id = %s", (ID0 + 3, later, ID0))  # fmt: skip
    if not refused_load:  # a crash between normalize and load leaves a package with the rows
        pipeline = dlt.pipeline(
            pipeline_name="seamjoin_postgres",
            destination=dlt.destinations.postgres(credentials=config.db_url),
            dataset_name="raw",
            pipelines_dir=str(sync._work(config)),
        )
        bookings_source, tables = settings(config)
        source = Source(bookings_source)
        types = source.check(tables)
        upper = at(int((NOW + timedelta(hours=1)).timestamp() * 1000))
        pipeline.extract([changed(source, t, types[t.name], upper) for t in tables])
        pipeline.normalize()
        assert pipeline.has_pending_data
        assert VISIT_EMAIL in "\n".join(written(tmp_path))  # the file search does see row data
    else:
        admin = psycopg2.connect(ADMIN_URL)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(
                f"ALTER TABLE raw.postgres_visits ADD CONSTRAINT refuse CHECK (id < {ID0 + 3})"
            )
        fails(config, 1)
        fails(config, 1)  # the same rows, read again
        assert (  # what was refused and where, without the row
            "SyncFailed: load into raw failed: CheckViolation, code 23514, table postgres_visits,"
            " constraint refuse; the next sync reads the same data again" in seen[-1]
        )
        with admin.cursor() as cur:
            cur.execute("ALTER TABLE raw.postgres_visits DROP CONSTRAINT refuse")
        admin.close()
    assert sync.main() == 0  # through the command line
    sync_at(config, hours=2)  # nothing changed

    fails(broken(SEAMJOIN_BOOKINGS_URL=bookings_url(login, "wrong-" + BOOKINGS_PW, database)), 2)
    fails(broken(SEAMJOIN_BOOKINGS_URL=bookings_url(login, BOOKINGS_PW, database, port=1)), 2)
    for breakage, repair, expected in (
        ("RENAME COLUMN phone TO phone_number", "RENAME COLUMN phone_number TO phone", "phone"),
        ("ALTER email TYPE jsonb USING to_jsonb(email)", "ALTER email TYPE text USING email #>> '{}'", "jsonb"),
    ):  # fmt: skip
        with src.cursor() as cur:
            cur.execute(f"ALTER TABLE visits {breakage}")
        assert expected in fails(config, 2)
        with src.cursor() as cur:
            cur.execute(f"ALTER TABLE visits {repair}")
    with src.cursor() as cur:  # a value the driver cannot read
        cur.execute("UPDATE visits SET starts_at = '294276-01-01', changed_at = %s WHERE id = %s",
                    (later, ID0 + 1))  # fmt: skip
    assert "table visits: cannot read" in fails(config, 2)
    ask()  # the freshness now carries failures
    with src.cursor() as cur:
        cur.execute(
            "UPDATE visits SET starts_at = %s WHERE id = %s", (NOW - timedelta(days=40), ID0 + 1)
        )
    sync_at(config, hours=3)
    ask()

    out, err = capfd.readouterr()
    seen += [caplog.text, out, err, meta_text(), *written(tmp_path)]
    text, shown = "\n".join(seen), "\n".join(answers)
    everything = [*CANARIES, *VISITS_CANARIES, "294276"]
    assert not [c for c in [*everything, VISIT_NAME] if c in text]
    assert not [c for c in everything if c in shown]
    # Of the generated clients: no email, phone or address anywhere, no name outside answers.
    people = [(v["client_name"], v["phone"], v["email"], v["address"]) for v in visits]
    assert not [n for n, *_ in people if n in text and len(n) > 8]
    for _, phone, email, address in people:
        assert not (phone and phone.strip() in text + shown)
        assert not (email and email.strip().lower() in (text + shown).lower())
        assert not (address and address in text + shown)
    # Controls: the searches ran over real output, and the allowed part of a client did come out.
    assert VISIT_NAME in shown and f'"phone_last_four":"{LAST_FOUR}"' in re.sub(r"\s", "", shown)
    assert len(text) > 1000 and "repair_then_deal" in shown


# Everything the MCP role can read of the demo. A new view or column goes out to whoever has that
# role: it is added here by hand, after asking whether it holds personal data.
READABLE = {
    "freshness": "source object as_of finished_at ok lost refused_empty_source error definitions",
    "missed_visit_clients": "visit_id starts_at status match contacts",
    "missed_visit_open_deals": "person_id created_at",
    "open_deals": "deal_id deal_name stage_label manager_id manager_name last_changed_at",
    "repair_first_deals": "person_id deal_id deal_name created_at manager_id manager_name",
    "repair_first_visits": (
        "visit_id starts_at type client_name client_id match contacts phone_last_four"
    ),
    "repeat_repair_deals": "person_id created_at",
    "repeat_repair_duplicates": "person_id duplicates",
    "repeat_repair_visits": (
        "visit_id starts_at client_name client_id match contacts phone_last_four"
    ),
    "stuck_deal_contacts": (
        "deal_id deal_name stage_label created_at manager_id manager_name person_id"
    ),
    "stuck_deal_visits": (
        "visit_id starts_at type status client_name state contacts phone_last_four"
    ),
}


def test_business_holds_only_the_listed_views_and_columns(
    both_sources: tuple[Config, Any, Any, list[dict[str, Any]]],
) -> None:
    sync_at(both_sources[0])
    with closing(psycopg2.connect(url(MCP, MCP_PW))) as conn, conn.cursor() as cur:
        cur.execute(  # pg_attribute: also materialized views, which information_schema leaves out
            "SELECT c.relname, string_agg(a.attname, ' ' ORDER BY a.attnum) FROM pg_class c"
            " JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped"
            " WHERE c.relnamespace = 'business'::regnamespace GROUP BY 1"
        )
        assert dict(cur.fetchall()) == READABLE


def test_no_refusal_by_postgres_quotes_a_row(
    both_sources: tuple[Config, Any, Any, list[dict[str, Any]]],
) -> None:
    """The failures the test above does not cause: what is raised, as a traceback prints it."""
    config, src, _, _ = both_sources
    sync_at(config)

    def refused(breakage: str, repair: str, hours: int) -> str:
        with closing(psycopg2.connect(config.db_url)) as conn, conn.cursor() as cur:
            cur.execute(breakage)
            conn.commit()
            with pytest.raises(Exception) as caught:
                sync_at(config, hours=hours)
            cur.execute(repair)
            conn.commit()
        return chain(caught.value)

    with src.cursor() as cur:
        cur.execute("DELETE FROM visits WHERE id = %s", (ID0,))
    said = refused(  # the sync's own DELETE, not a load
        "CREATE FUNCTION raw.refuse() RETURNS trigger LANGUAGE plpgsql AS"
        " $$ BEGIN RAISE EXCEPTION 'refused %', OLD; END $$;"
        "CREATE TRIGGER refuse BEFORE DELETE ON raw.postgres_visits"
        f" FOR EACH ROW WHEN (OLD.id = {ID0}) EXECUTE FUNCTION raw.refuse()",
        "DROP FUNCTION raw.refuse() CASCADE",
        1,
    )
    assert said.startswith("SyncFailed: RaiseException, code ") and "\n" not in said
    said = refused(  # an operator's stop has a code of its own: not "cannot be reached"
        "CREATE FUNCTION raw.refuse() RETURNS trigger LANGUAGE plpgsql AS"
        " $$ BEGIN RAISE EXCEPTION 'stopped' USING ERRCODE = 'query_canceled'; END $$;"
        "CREATE TRIGGER refuse BEFORE DELETE ON raw.postgres_visits"
        f" FOR EACH ROW WHEN (OLD.id = {ID0}) EXECUTE FUNCTION raw.refuse()",
        "DROP FUNCTION raw.refuse() CASCADE",
        1,
    )
    assert said.startswith("SyncFailed: stopped ")
    with src.cursor() as cur:
        cur.execute("UPDATE visits SET address = 'x', changed_at = %s WHERE id = %s",
                    (NOW + timedelta(minutes=30), ID0 + 1))  # fmt: skip
    said = refused(  # a refusal that quotes no value keeps Postgres's text: it names the table
        f"REVOKE INSERT ON raw.postgres_visits FROM {SYNC}",
        f"GRANT INSERT ON raw.postgres_visits TO {SYNC}",
        2,
    )
    assert "load into raw failed: permission denied for table postgres_visits; the next" in said
    sync_at(config, hours=3)


def test_a_failure_before_the_load_names_its_type_only() -> None:
    class Pipeline:
        pipeline_name, has_pending_data = "x", False

        def run(self) -> None:
            raise PipelineStepFailed(self, "normalize", "1", ValueError(VISIT_EMAIL))  # type: ignore[arg-type]

    with pytest.raises(sync.SyncFailed) as caught:
        sync._load(Pipeline())
    assert VISIT_EMAIL not in chain(caught.value)
    assert "normalize into raw failed: " in str(caught.value)


@pytest.mark.parametrize(
    ("statement", "said"),
    [
        ("SELECT 'canary'::int", "InvalidTextRepresentation, code 22P02"),
        ("CREATE TEMP TABLE t (c int NOT NULL); INSERT INTO t VALUES (NULL)",
         "NotNullViolation, code 23502, table t, column c"),
        ("SELECT nothing", 'column "nothing" does not exist'),
        ("SELECT * FROM no_schema.t", 'relation "no_schema.t" does not exist'),
        # the same codes about a value, not about the statement
        ("SELECT to_tsquery('canary ' || c) FROM (VALUES ('x y')) v (c)", "SyntaxError, code 42601"),
        ("SELECT c::regclass FROM (VALUES ('canary')) v (c)", "UndefinedTable, code 42P01"),
    ],
)  # fmt: skip
def test_a_reason_keeps_the_text_only_when_it_cannot_quote_a_value(
    test_database: None, statement: str, said: str
) -> None:
    with closing(psycopg2.connect(ADMIN_URL)) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg2.Error) as caught:
            cur.execute(statement)
        assert reason(caught.value) == said


def test_a_reason_without_a_code_keeps_no_text_but_a_lost_connections() -> None:
    with pytest.raises(psycopg2.Error) as malformed:
        psycopg2.connect("postgresql://u:pw%zzSECRET@h/d")
    assert "SECRET" in str(malformed.value) and reason(malformed.value) == "ProgrammingError"
    with pytest.raises(psycopg2.Error) as down:
        psycopg2.connect(url(SYNC, SYNC_PW, port=1))
    assert reason(down.value).startswith("OperationalError: no connection to the server")


@pytest.mark.parametrize("password", ["SEC/RET", "SEC@RET"])
def test_a_database_url_that_parses_wrongly_prints_no_piece_of_its_password(
    tmp_path: Path, password: str
) -> None:
    config = demo_config(f"postgresql://u:{password}@127.0.0.1:1/d", TOKEN, "x", str(tmp_path))
    with pytest.raises(psycopg2.OperationalError) as caught:
        sync.run(config)
    assert not [piece for piece in ("SEC", "RET") if piece in chain(caught.value)]


@pytest.mark.parametrize("password", ["SEC/RET", "pw%zzSECRET", "SECRET"])
def test_the_demo_bookings_command_prints_no_piece_of_a_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], password: str
) -> None:
    monkeypatch.setenv("SEAMJOIN_BOOKINGS_SERVER_URL", f"postgresql://u:{password}@127.0.0.1:1/d")
    assert bookings_db.main([]) == 1
    said = "".join(capsys.readouterr())
    assert said.startswith("SEAMJOIN_BOOKINGS_SERVER_URL: ")
    assert "SEC" not in said and "RET" not in said


def test_a_database_url_only_the_loader_cannot_read_is_refused_without_its_password(
    tmp_path: Path,
) -> None:
    config = demo_config(
        "host=127.0.0.1 dbname=d user=u password=SECRET", TOKEN, "x", str(tmp_path)
    )
    with pytest.raises(ConfigError, match="SEAMJOIN_DB_URL must look like postgresql://") as caught:
        sync.run(config)
    assert "SECRET" not in chain(caught.value)


@pytest.mark.parametrize(("section", "key"), [("hubspot", "token_env"), ("postgres", "url_env")])
def test_a_secret_written_in_place_of_a_variables_name_is_not_shown(
    both_sources: tuple[Config, Any, Any, list[dict[str, Any]]], section: str, key: str
) -> None:
    config = both_sources[0]
    wrong = {**config.settings, section: {**config.settings[section], key: "pat-SECRET:x@h/d"}}
    with pytest.raises(ConfigError, match=f"needs {key}, the name of a variable") as caught:
        sync.run(replace(config, settings=wrong))
    assert "SECRET" not in chain(caught.value)


@pytest.mark.parametrize("password", ["SEC/RET", "pw%zzSECRET", "SECRET"])
def test_the_roles_command_prints_no_piece_of_a_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], password: str
) -> None:
    monkeypatch.setenv("SEAMJOIN_ADMIN_DB_URL", f"postgresql://u:{password}@127.0.0.1:1/d")
    monkeypatch.setenv("SEAMJOIN_SYNC_PASSWORD", "SECRET-sync")
    monkeypatch.setenv("SEAMJOIN_MCP_PASSWORD", "SECRET-mcp")
    assert roles_main() == 1
    said = "".join(capsys.readouterr())
    assert said.startswith("SEAMJOIN_ADMIN_DB_URL: ") and "SEC" not in said and "RET" not in said


def test_an_error_while_reading_the_source_quotes_no_value(
    both_sources: tuple[Config, Any, Any, list[dict[str, Any]]],
) -> None:
    bookings_source, (visits,) = settings(both_sources[0])
    with (
        pytest.raises(SyncError) as caught,
        Source(bookings_source)._reading(visits) as cur,
    ):
        cur.execute("SELECT email::int FROM visits WHERE id = %s", (ID0,))
    assert chain(caught.value).startswith(
        "SyncError: postgres table visits: cannot read: InvalidTextRepresentation, code 22P02 "
    )


@pytest.mark.parametrize("secret", ["pw%zzSECRET", "SEC RET"])
def test_a_malformed_database_url_is_refused_without_its_password(secret: str) -> None:
    bad = f"postgresql://u:{secret}@h/d" if "%" in secret else f"host=h password={secret}"
    with pytest.raises(ConfigError, match="SEAMJOIN_DB_URL is not a valid Postgres URL") as caught:
        load_config({"SEAMJOIN_DEPLOYMENT": str(DEMO), "SEAMJOIN_DB_URL": bad})
    assert "RET" not in chain(caught.value)
