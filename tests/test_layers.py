"""The core and business layers and the database roles, against a real Postgres.

The sync runs as this session's sync role and the checks read as its MCP role (names from
tests/testdb.py), both created by `seamjoin.roles.setup` here. Oracles: the seed-1 generator (stale deals per manager, open deal ids)
and a reference query written directly on raw.
"""

import os
import secrets
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO, demo_config, hubspot_only
from psycopg2 import errors, sql
from testdb import ADMIN_URL, MAINTENANCE_URL, MCP, SYNC, url

from seamjoin import layers, sync
from seamjoin.config import Config, ConfigError
from seamjoin.config import load as load_config
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.connectors.hubspot.api import CORE_FIELDS, LAST_MODIFIED
from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import generate as generate_visits
from seamjoin.demo.company import OPEN_STAGES, generate
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.roles import SCHEMAS, setup

pytestmark = pytest.mark.db

SYNC_PW, MCP_PW = "sync-test-only", "mcp-test-only"
SYNC_URL = url(SYNC, SYNC_PW)
MCP_URL = url(MCP, MCP_PW)
TOKEN = "test-token"
NOW = datetime(2026, 12, 1, tzinfo=UTC)
COMPANY = generate(1, NOW)
SYNC_AT = NOW + timedelta(milliseconds=sync.SEARCH_LAG_MS)  # as_of == NOW


def ms(at: datetime) -> int:
    return int(at.timestamp() * 1000)


def setup_roles(admin: Any) -> None:
    setup(admin, SYNC_PW, MCP_PW, sync=SYNC, mcp=MCP)


@pytest.fixture
def admin(test_database: None) -> Iterator[Any]:
    try:
        c = psycopg2.connect(ADMIN_URL, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("no Postgres: run `docker compose up -d`")
    with c.cursor() as cur:
        for schema in ("business", "core", "raw", "raw_staging", "meta"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        for role in (MCP, SYNC):
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
            if cur.fetchone():
                cur.execute(f"DROP OWNED BY {role}; DROP ROLE {role}")
    c.commit()
    setup_roles(c)
    yield c
    c.close()


@pytest.fixture
def state() -> HubSpotState:
    return HubSpotState.from_company(COMPANY, NOW)


@pytest.fixture
def config(admin: Any, state: HubSpotState, tmp_path: Path) -> Iterator[Config]:
    with serve(state, TOKEN) as base:
        yield demo_config(SYNC_URL, TOKEN, base, str(tmp_path / "dlt"))


def run(config: Config, at: datetime = SYNC_AT) -> None:
    hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01)
    assert all(r.ok for r in sync.run(config, now_ms=ms(at), hub=hub))


def blind(hub: HubSpot, record_id: str) -> HubSpot:
    """Search never returns this record (one that reaches search late): no read repairs it."""
    read = hub.changed
    hub.changed = lambda *a: (r for r in read(*a) if r["id"] != record_id)  # type: ignore[method-assign]
    return hub


def rows(url: str, query: str, *args: Any) -> list[tuple[Any, ...]]:
    c = psycopg2.connect(url)
    try:
        with c.cursor() as cur:
            cur.execute(query, args)
            return list(cur.fetchall())
    finally:
        c.close()


def test_business_equals_a_reference_query_on_raw(config: Config) -> None:
    # The reference agrees with the view on seed data only (every stage known, every deal owned);
    # unknown stages and deals without an owner have their own tests below. The independent
    # oracle is the generator: the set of open, not archived deal ids.
    run(config)
    business = rows(MCP_URL, "SELECT * FROM business.open_deals ORDER BY deal_id")
    reference = rows(
        ADMIN_URL,
        """SELECT d.id, d.dealname, s.label, d.hubspot_owner_id,
                  o.first_name || ' ' || o.last_name, d.hs_lastmodifieddate
           FROM raw.hubspot_deals d
           JOIN raw.hubspot_deal_stages s ON (s.pipeline_id, s.id) = (d.pipeline, d.dealstage)
           LEFT JOIN raw.hubspot_owners o ON o.id = d.hubspot_owner_id
           WHERE NOT s.is_closed ORDER BY d.id""",
    )
    assert business == reference
    expected = {d.id for d in COMPANY.deals if d.stage in OPEN_STAGES and not d.archived}
    assert {r[0] for r in business} == expected


def test_the_fields_the_settings_must_list_are_those_the_core_views_read(config: Config) -> None:
    run(config)
    read = rows(
        ADMIN_URL,
        """SELECT DISTINCT c.relname, a.attname FROM pg_rewrite r
           JOIN pg_class v ON v.oid = r.ev_class
           JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
           JOIN pg_class c ON d.refclassid = 'pg_class'::regclass AND c.oid = d.refobjid
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.refobjsubid
           WHERE v.relnamespace = 'core'::regnamespace AND a.attname <> 'id'
             AND c.relname IN ('hubspot_contacts', 'hubspot_deals')""",
    )
    assert set(read) == {
        (f"hubspot_{o}", f) for o, fs in CORE_FIELDS.items() for f in (*fs, LAST_MODIFIED[o])
    }


def test_stale_deals_per_manager_matches_the_seed_oracle(config: Config) -> None:
    run(config)
    stale = rows(
        MCP_URL,
        """SELECT manager_id, count(*) FROM business.open_deals
           WHERE last_changed_at < (SELECT as_of FROM business.freshness WHERE object = 'deals')
                                   - interval '30 days'
           GROUP BY manager_id ORDER BY manager_id""",
    )
    assert dict(stale) == {"1001": 5, "1002": 5, "1003": 3, "1004": 5}  # test_demo_company oracle


def test_deleted_in_source_leaves_core_and_business(config: Config, state: HubSpotState) -> None:
    run(config)
    deal = min(d.id for d in COMPANY.deals if d.stage in OPEN_STAGES and not d.archived)
    contact = min(state.records["contacts"])
    state.set_now(SYNC_AT)
    state.archive("deals", deal)
    state.delete("contacts", contact)
    run(config, SYNC_AT + timedelta(hours=1))
    assert not rows(ADMIN_URL, "SELECT 1 FROM core.deals WHERE deal_id = %s", deal)
    assert not rows(ADMIN_URL, "SELECT 1 FROM core.people WHERE person_id = %s", contact)
    assert not rows(MCP_URL, "SELECT 1 FROM business.open_deals WHERE deal_id = %s", deal)


def test_freshness_is_the_latest_run(config: Config) -> None:
    run(config)
    later = SYNC_AT + timedelta(hours=1)
    run(config, later)
    as_of = later - timedelta(milliseconds=sync.SEARCH_LAG_MS)
    assert rows(MCP_URL, "SELECT source, object, as_of, ok, lost FROM business.freshness") == [
        ("hubspot", "contacts", as_of, True, 0),
        ("hubspot", "deals", as_of, True, 0),
        ("seamjoin", "views", as_of, True, 0),
    ]


def test_freshness_shows_a_failed_reconciliation(config: Config, admin: Any) -> None:
    run(config)
    deal = min(d.id for d in COMPANY.deals if not d.archived)
    with admin.cursor() as cur:
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (deal,))
    admin.commit()
    hub = blind(HubSpot(config, search_interval_s=0, backoff_factor=0.01), deal)
    sync.run(config, now_ms=ms(SYNC_AT), hub=hub)  # read again, still not found: the gap stays
    assert rows(MCP_URL, "SELECT object, ok, lost FROM business.freshness") == [
        ("contacts", True, 0),
        ("deals", False, 1),
        ("views", True, 0),
    ]


def test_a_stage_hubspot_no_longer_lists_counts_as_open(config: Config, admin: Any) -> None:
    run(config)
    deal = min(d.id for d in COMPANY.deals if d.stage == "done")
    with admin.cursor() as cur:
        cur.execute("UPDATE raw.hubspot_deals SET dealstage = 'gone' WHERE id = %s", (deal,))
    admin.commit()
    assert rows(
        MCP_URL, "SELECT stage_label FROM business.open_deals WHERE deal_id = %s", deal
    ) == [(None,)]


# Reads of other schemas are not listed: test_mcp_role_is_refused_everywhere_but_business reads
# every table and view in the catalog. These are writes and the rest, tried as statements.
DENIED = [
    "DELETE FROM business.open_deals",
    "CREATE VIEW business.x AS SELECT 1",
    f"SET ROLE {SYNC}",
    # read-only mode off: the rights still refuse the write
    "SET default_transaction_read_only = off; DELETE FROM business.open_deals",
    "SET default_transaction_read_only = off; INSERT INTO meta.sync_runs (source) VALUES ('x')",
    "SET default_transaction_read_only = off; UPDATE raw.hubspot_deals SET dealname = 'x'",
]


@pytest.mark.parametrize("statement", DENIED)
def test_mcp_role_cannot(config: Config, statement: str) -> None:
    run(config)
    run(config, SYNC_AT + timedelta(hours=1))  # views rebuilt: grants must survive
    with pytest.raises((errors.InsufficientPrivilege, errors.ObjectNotInPrerequisiteState)):
        rows(MCP_URL, statement)


SEAMJOIN_RELATIONS = """
SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S') AND left(n.nspname, 3) <> 'pg_'
  AND n.nspname <> 'information_schema' AND (n.nspname = 'business') = %s
ORDER BY 1, 2
"""
# One row per relation and right the role holds: the table's own, or on any of its columns.
HELD_RIGHTS = """
SELECT n.nspname || '.' || c.relname, p FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN unnest(%s) AS p
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S') AND left(n.nspname, 3) <> 'pg_'
  AND n.nspname <> 'information_schema' AND (n.nspname = 'business') = %s
  AND (has_table_privilege(%s, c.oid, p) OR CASE WHEN p IN ('SELECT', 'INSERT', 'UPDATE', 'REFERENCES')
       THEN has_any_column_privilege(%s, c.oid, p) ELSE false END)
ORDER BY 1, 2
"""
WRITES = ["INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]


@pytest.fixture
def both_sources(admin: Any, tmp_path: Path) -> Iterator[None]:
    """The demo folder with HubSpot and a bookings database of this session's, synced twice."""
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"
    bookings_db.create_database(MAINTENANCE_URL, name)
    bookings_url = bookings_db.database_url(MAINTENANCE_URL, name)
    bookings_db.load_visits(bookings_url, generate_visits(1, NOW)["visits"])
    config = load_config(
        {
            "SEAMJOIN_DEPLOYMENT": str(DEMO),
            "SEAMJOIN_DB_URL": SYNC_URL,
            "SEAMJOIN_HUBSPOT_TOKEN": TOKEN,
            "SEAMJOIN_PIPELINES_DIR": str(tmp_path / "dlt"),
            "SEAMJOIN_BOOKINGS_URL": bookings_url,
        }
    )
    try:
        with serve(HubSpotState.from_company(COMPANY, NOW), TOKEN) as base:
            config = replace(config, env={**config.env, "SEAMJOIN_HUBSPOT_BASE_URL": base})
            for at in (SYNC_AT, SYNC_AT + timedelta(hours=1)):  # views rebuilt: grants must survive
                run(config, at)
        yield
    finally:
        drop = psycopg2.connect(MAINTENANCE_URL)
        drop.autocommit = True
        with drop.cursor() as cur:
            cur.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
        drop.close()


def test_mcp_role_is_refused_everywhere_but_business(both_sources: None, admin: Any) -> None:
    # The list comes from the catalog, not from a file: a table added later is covered at once.
    # pg_class, not information_schema.tables, which leaves materialized views out (and shows
    # only what the asking role may use).
    with admin.cursor() as cur:
        cur.execute(SEAMJOIN_RELATIONS, (False,))
        elsewhere = [f"{schema}.{name}" for schema, name in cur.fetchall()]
        cur.execute(SEAMJOIN_RELATIONS, (True,))
        business = [f"business.{name}" for _, name in cur.fetchall()]
    assert elsewhere, "the catalog list is empty"
    for known in ("raw.hubspot_deals", "raw.postgres_visits", "core.deals", "core.visits",
                  "meta.sync_runs"):  # fmt: skip
        assert known in elsewhere
    assert "business.open_deals" in business and "business.freshness" in business

    for relation in elsewhere:  # a real read, as the role: the statement is refused
        with pytest.raises(errors.InsufficientPrivilege):
            rows(MCP_URL, f"SELECT * FROM {relation} LIMIT 0")
    # Rights, one row per right held. The read above also stops at a schema without USAGE, so the
    # table's own rights are asked here: a grant on a table of core would pass the read.
    rights = ["SELECT", *WRITES]
    with admin.cursor() as cur:
        cur.execute(HELD_RIGHTS, (rights, False, MCP, MCP))
        assert cur.fetchall() == []
        cur.execute(HELD_RIGHTS, (WRITES, True, MCP, MCP))
        assert cur.fetchall() == []  # nothing of business may be written, in whole or by column
        cur.execute(  # the schemas themselves: only business may be used, none created in
            "SELECT nspname, has_schema_privilege(%s, oid, 'USAGE'),"
            " has_schema_privilege(%s, oid, 'CREATE') FROM pg_namespace WHERE nspname = ANY(%s)",
            (MCP, MCP, list(SCHEMAS)),
        )
        held = {name: (usage, create) for name, usage, create in cur.fetchall()}
        assert held == {name: (name == "business", False) for name in SCHEMAS}
        # a function with its owner's rights could read raw for the role: there is none
        cur.execute(
            "SELECT p.oid::regprocedure::text FROM pg_proc p"
            " JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = ANY(%s)",
            (list(SCHEMAS),),
        )
        assert cur.fetchall() == []

    # The control: the same role reads every view of business, and the checks above are not
    # refusing everything
    for relation in business:
        assert rows(MCP_URL, f"SELECT * FROM {relation} LIMIT 0") == []
        with admin.cursor() as cur:
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (MCP, relation))
            assert cur.fetchone() == (True,)


def test_mcp_role_cannot_take_the_sync_lock(config: Config) -> None:
    # It could hold off every sync with it. That the sync uses this table lock, not an advisory
    # one, is pinned by the two-syncs test in test_hubspot_connector.py (pg_locks).
    run(config)
    with pytest.raises(errors.InsufficientPrivilege, match="permission denied for schema meta"):
        rows(MCP_URL, f"LOCK TABLE {sync.LOCK} IN EXCLUSIVE MODE NOWAIT")


def test_mcp_role_reads_business_with_a_time_limit(config: Config) -> None:
    run(config)
    run(config, SYNC_AT + timedelta(hours=1))
    assert rows(MCP_URL, "SELECT count(*) FROM business.open_deals")[0][0] > 0
    assert rows(MCP_URL, "SELECT count(*) FROM business.freshness") == [(3,)]
    assert rows(MCP_URL, "SHOW statement_timeout") == [("5s",)]
    with pytest.raises(errors.QueryCanceled):
        rows(MCP_URL, "SELECT pg_sleep(6)")


def test_stage_ids_are_matched_within_their_pipeline(config: Config, admin: Any) -> None:
    run(config)
    before = rows(MCP_URL, "SELECT deal_id FROM business.open_deals ORDER BY deal_id")
    with admin.cursor() as cur:  # another pipeline reusing a closed stage id, open there
        cur.execute(
            "INSERT INTO raw.hubspot_deal_stages (pipeline_id, id, label, display_order, is_closed,"
            " _dlt_load_id, _dlt_id) VALUES ('other', 'done', 'Done', 0, false, 'x', 'x')"
        )
    admin.commit()
    assert rows(MCP_URL, "SELECT deal_id FROM business.open_deals ORDER BY deal_id") == before


def test_an_open_deal_without_a_manager_stays(config: Config, admin: Any) -> None:
    run(config)
    deal = min(d.id for d in COMPANY.deals if d.stage in OPEN_STAGES and not d.archived)
    with admin.cursor() as cur:
        cur.execute("UPDATE raw.hubspot_deals SET hubspot_owner_id = NULL WHERE id = %s", (deal,))
    admin.commit()
    got = rows(
        MCP_URL, "SELECT manager_id, manager_name FROM business.open_deals WHERE deal_id = %s", deal
    )
    assert got == [(None, None)]


def test_roles_have_no_admin_rights(admin: Any) -> None:
    got = rows(
        ADMIN_URL,
        "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolbypassrls FROM pg_roles"
        " WHERE rolname IN (%s, %s) ORDER BY rolname",
        MCP,
        SYNC,
    )
    assert got == [(MCP, False, False, False, False), (SYNC, False, False, False, False)]
    assert not rows(
        ADMIN_URL,
        "SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member"
        " WHERE r.rolname IN (%s, %s)",
        MCP,
        SYNC,
    )


def test_setup_takes_over_a_schema_made_earlier(admin: Any) -> None:
    with admin.cursor() as cur:
        cur.execute(
            "DROP SCHEMA core; CREATE SCHEMA core"
        )  # owned by the admin, as after a manual attempt
    admin.commit()
    setup_roles(admin)
    assert rows(
        ADMIN_URL, "SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = 'core'"
    ) == [(SYNC,)]


def test_setup_strips_rights_from_a_role_made_earlier(admin: Any) -> None:
    with admin.cursor() as cur:
        cur.execute(f"ALTER ROLE {SYNC} CREATEDB CREATEROLE")
    admin.commit()
    setup_roles(admin)
    got = rows(
        ADMIN_URL, "SELECT rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = %s", SYNC
    )
    assert got == [(False, False)]


def open_reader() -> Any:
    reader = psycopg2.connect(MCP_URL)  # reads, then leaves its transaction open
    with reader.cursor() as cur:
        cur.execute("SELECT count(*) FROM business.open_deals")
    return reader


def test_unchanged_layers_do_not_wait_for_an_open_reader(config: Config) -> None:
    run(config)
    reader, c = open_reader(), psycopg2.connect(SYNC_URL)
    try:
        with c.cursor() as cur:
            cur.execute("SET lock_timeout = '1s'")
        assert layers.build(c, layers.sql_texts(config)) is False
    finally:
        c.close()
        reader.close()


def test_a_failed_rebuild_keeps_the_old_views(config: Config) -> None:
    run(config)
    before = rows(MCP_URL, "SELECT count(*) FROM business.open_deals")
    broken = {**layers.sql_texts(config), "business": "CREATE VIEW business.x AS SELECT nope;"}
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(errors.UndefinedColumn):
            layers.build(c, broken)
    finally:
        c.close()
    assert rows(MCP_URL, "SELECT count(*) FROM business.open_deals") == before


def test_a_rebuild_waits_for_readers_only_so_long(config: Config, monkeypatch: Any) -> None:
    run(config)
    monkeypatch.setattr(layers, "LOCK_TIMEOUT", "1s")
    changed = {**layers.sql_texts(config)}
    changed["business"] += "\n-- a new version\n"
    reader, c = open_reader(), psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(errors.LockNotAvailable):
            layers.build(c, changed)
    finally:
        c.close()
        reader.close()


VIEWDEFS = """
SELECT schemaname, viewname,
       pg_get_viewdef(format('%%I.%%I', schemaname, viewname)::regclass, true)
FROM pg_views WHERE schemaname IN ('core', 'business') ORDER BY 1, 2
"""


def test_an_edited_file_in_the_folder_rebuilds_the_views(config: Config, tmp_path: Path) -> None:
    import shutil
    from dataclasses import replace

    folder = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), folder)
    (folder / "translate").mkdir()
    view = folder / "translate" / "people_count.sql"
    view.write_text("CREATE VIEW core.people_count AS SELECT count(*) AS n FROM core.people;")
    mine = replace(config, deployment=folder)
    run(mine)
    assert rows(SYNC_URL, "SELECT n FROM core.people_count") == [(len(COMPANY.contacts),)]
    view.write_text("CREATE VIEW core.people_count AS SELECT count(*) AS people FROM core.people;")
    run(mine, SYNC_AT + timedelta(hours=1))
    assert rows(SYNC_URL, "SELECT people FROM core.people_count") == [(len(COMPANY.contacts),)]


def test_status_shows_each_source_the_views_and_the_refusal(
    config: Config, capsys: pytest.CaptureFixture[str]
) -> None:
    from seamjoin import cli

    assert cli.status(config) == 1
    assert capsys.readouterr().out == "No sync has run yet.\n"
    run(config)
    sync._record_failure(
        config.db_url, ms(SYNC_AT), "SyncAlreadyRunning", {"seamjoin": (sync.REFUSED,)}
    )
    assert cli.status(config) == 0
    out = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in out[:3]] == [
        "hubspot contacts",
        "hubspot deals",
        "settings, views and questions",
    ]
    assert all(line.endswith(": ok") for line in out[:3]) and len(out) == 4
    assert out[3].startswith("Latest refused sync (another was running): ")
    sync._record_failure(config.db_url, ms(SYNC_AT), "PipelineStepFailed", {"hubspot": ("deals",)})
    assert cli.status(config) == 1
    assert "failed (PipelineStepFailed)" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("CREATE VIEW business.mine AS SELECT 1 AS one;", "business.mine"),
        ("CREATE TABLE core.mine (one int);", "core.mine"),
        ("CREATE VIEW raw.mine AS SELECT 1 AS one;", "raw.mine"),
        ("CREATE FUNCTION core.mine() RETURNS int LANGUAGE sql AS 'SELECT 1';", r"core.mine\(\)"),
    ],
)
def test_translate_sql_may_create_views_in_core_only(
    config: Config, tmp_path: Path, sql: str, named: str
) -> None:
    import shutil
    from dataclasses import replace

    run(config)
    before = rows(SYNC_URL, VIEWDEFS)
    folder = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), folder)
    (folder / "translate").mkdir()
    (folder / "translate" / "mine.sql").write_text(sql)
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(ConfigError, match=rf"translate/mine\.sql .*'{named}'"):
            layers.build(c, layers.sql_texts(replace(config, deployment=folder)))
    finally:
        c.close()
    assert rows(SYNC_URL, VIEWDEFS) == before  # the old views stay


def test_a_function_replaced_by_a_file_and_a_file_that_fails_are_named(config: Config) -> None:
    run(config)
    c = psycopg2.connect(SYNC_URL)
    make = "CREATE OR REPLACE FUNCTION core.there() RETURNS int LANGUAGE sql {} AS 'SELECT 1'"
    try:
        with c.cursor() as cur:
            cur.execute(make.format(""))
        c.commit()
        for text, says in (
            (
                make.format("SECURITY DEFINER"),
                r"mine\.sql changed or dropped \['core\.there\(\)'\]",
            ),
            ("CREATE VIEW core.mine AS SELECT * FROM raw.nope", 'mine.sql: relation "raw.nope"'),
        ):
            with pytest.raises(ConfigError, match=says):
                layers.build(c, {**layers.sql_texts(config), "translate/mine.sql": text})
            c.rollback()
    finally:
        with c.cursor() as cur:
            cur.execute("DROP FUNCTION IF EXISTS core.there()")
        c.commit()
        c.close()
