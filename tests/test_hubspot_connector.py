"""Failure tests for the HubSpot connector against the emulator and a real Postgres.

Oracle: reconciliation (a separate function) compares the full id set in the emulator with
`raw`; every test ends with zero lost ids and zero duplicates. Needs Postgres from
`docker compose up -d` (or SEAMJOIN_TEST_DB_URL) as a user that may create databases and roles
(CREATEDB, CREATEROLE): each session gets its own (tests/testdb.py). Without them the tests skip.
"""

import os
import re
import signal
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO, demo_config, hubspot_only
from testdb import ADMIN_URL

from seamjoin import sync
from seamjoin.config import Config, ConfigError, SyncError
from seamjoin.connectors import hubspot
from seamjoin.connectors.hubspot import HubSpot, reconcile
from seamjoin.demo.company import ARCHIVED_DEAL_ID, generate
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.meta import Run

pytestmark = pytest.mark.db

DB_URL = ADMIN_URL  # this session's own database
TOKEN = "test-token"
COMPANY = generate(1, datetime(2026, 12, 1, tzinfo=UTC))
SYNC_AT = datetime(2026, 12, 2, tzinfo=UTC)
SYNC_MS = int(SYNC_AT.timestamp() * 1000)
ANCHOR = SYNC_AT - timedelta(days=1)
PROPERTIES = tomllib.loads((DEMO / "seamjoin.toml").read_text())["hubspot"]  # fields per object


# The results of the source's syncs, without the marks of their start (test_sync_state.py)
RESULTS = "FROM meta.sync_runs WHERE source <> 'seamjoin' AND error IS DISTINCT FROM 'started'"
TABLES = ("hubspot_contacts", "hubspot_deals", "hubspot_owners", "hubspot_deal_stages")
V, TS = "character varying", "timestamp with time zone"
RAW_TYPES = {
    "hubspot_contacts": {
        "id": V, "firstname": V, "lastname": V, "email": V, "phone": V, "createdate": TS,
        "lastmodifieddate": TS,
    },
    "hubspot_deals": {
        "id": V, "dealname": V, "dealstage": V, "pipeline": V, "hubspot_owner_id": V,
        "createdate": TS, "hs_lastmodifieddate": TS,
    },
    "hubspot_owners": {"id": V, "first_name": V, "last_name": V},
    "hubspot_deal_stages": {
        "pipeline_id": V, "id": V, "label": V, "display_order": "bigint", "is_closed": "boolean",
        "stage_group": V,
    },
}  # fmt: skip


def _connect() -> Any:
    try:
        return psycopg2.connect(DB_URL, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("no Postgres: run `docker compose up -d`")


@pytest.fixture
def conn(test_database: None) -> Iterator[Any]:
    c = _connect()
    with c.cursor() as cur:
        cur.execute(
            "DROP SCHEMA IF EXISTS raw CASCADE; DROP SCHEMA IF EXISTS raw_staging CASCADE;"
            " DROP SCHEMA IF EXISTS meta CASCADE"
        )
    c.commit()
    yield c
    c.close()


@pytest.fixture
def state() -> HubSpotState:
    return HubSpotState.from_company(COMPANY, ANCHOR)


@pytest.fixture
def config(state: HubSpotState, tmp_path: Path) -> Iterator[Config]:
    with serve(state, TOKEN) as base:
        yield demo_config(DB_URL, TOKEN, base, str(tmp_path / "dlt"))


def client(config: Config, page: int = 200) -> HubSpot:
    return HubSpot(config, search_page=page, search_interval_s=0, backoff_factor=0.01)


def run(config: Config, page: int = 200, at_ms: int = SYNC_MS) -> list[Run]:
    return sync.run(config, now_ms=at_ms, hub=client(config, page))


def raw_ids(conn: Any, obj: str) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT id FROM raw.hubspot_{obj}")
        return [r[0] for r in cur.fetchall()]


def source_ids(state: HubSpotState, obj: str) -> set[str]:
    return {i for i, r in state.records[obj].items() if not r.archived}


def assert_in_step(conn: Any, state: HubSpotState, runs: list[Run]) -> None:
    assert [(r.object, r.ok, r.lost_ids) for r in runs] == [
        ("contacts", True, ()),
        ("deals", True, ()),
    ]
    for obj in ("contacts", "deals"):
        ids = raw_ids(conn, obj)
        assert len(ids) == len(set(ids)), f"duplicates in raw.hubspot_{obj}"
        assert set(ids) == source_ids(state, obj)


def test_first_sync_copies_everything(conn: Any, state: HubSpotState, config: Config) -> None:
    runs = run(config)
    assert_in_step(conn, state, runs)
    assert ARCHIVED_DEAL_ID not in raw_ids(conn, "deals")
    with conn.cursor() as cur:
        cur.execute("SELECT id, first_name, last_name FROM raw.hubspot_owners ORDER BY id")
        assert cur.fetchall() == [(m.id, m.first_name, m.last_name) for m in COMPANY.managers]
        cur.execute("SELECT id FROM raw.hubspot_deal_stages WHERE is_closed ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["declined", "done"]
        cur.execute(f"SELECT ok, as_of {RESULTS} ORDER BY id")
        rows = cur.fetchall()
    assert [r[0] for r in rows] == [True, True]
    assert rows[0][1] == SYNC_AT - timedelta(minutes=5)  # the search-lag margin


def test_second_sync_reads_only_changes(conn: Any, state: HubSpotState, config: Config) -> None:
    run(config)
    deal = next(iter(source_ids(state, "deals")))
    state.set_now(SYNC_AT)  # the change happens after the first sync's upper bound
    state.update("deals", deal, dealname="Renamed")
    runs = run(config, at_ms=SYNC_MS + 3_600_000)
    assert_in_step(conn, state, runs)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, dealname FROM raw.hubspot_deals WHERE _dlt_load_id = "
            "(SELECT max(_dlt_load_id) FROM raw.hubspot_deals)"  # the links load comes after
        )
        assert cur.fetchall() == [(deal, "Renamed")]
        cur.execute(
            "SELECT count(*) FROM raw.hubspot_contacts WHERE _dlt_load_id = "
            "(SELECT max(_dlt_load_id) FROM raw.hubspot_deals)"
        )
        assert cur.fetchone()[0] == 0


def test_change_during_read_loses_nothing(
    conn: Any, state: HubSpotState, config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    order = sorted(state.records["contacts"].values(), key=lambda r: (r.updated, int(r.id)))
    first, later = order[0].id, order[30].id
    hub = client(config, page=5)
    read = hub.changed

    def changed(object_type: str, lower_ms: int, upper_ms: int) -> Iterator[dict[str, Any]]:
        # The change lands after the first page of contacts, whatever order dlt reads its
        # resources in (counting requests broke when that order moved).
        for i, record in enumerate(read(object_type, lower_ms, upper_ms)):
            yield record
            if object_type == "contacts" and i == 4:
                state.set_now(SYNC_AT)
                state.update("contacts", first, lastname="Moved")
                state.update("contacts", later, lastname="Moved")

    monkeypatch.setattr(hub, "changed", changed)
    runs = sync.run(config, now_ms=SYNC_MS, hub=hub)
    # `later` changed after the upper bound before it was read: it belongs to the next sync,
    # and reconciliation does not count it as lost. Nothing else is missing.
    assert all(r.ok for r in runs)
    assert set(raw_ids(conn, "contacts")) == source_ids(state, "contacts") - {later}
    runs = run(config, page=5, at_ms=SYNC_MS + 3_600_000)
    assert_in_step(conn, state, runs)
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM raw.hubspot_contacts WHERE lastname = 'Moved' ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == sorted([first, later])


@pytest.mark.parametrize("retry_after", [None, 0, 1])
def test_429_is_retried(
    conn: Any, state: HubSpotState, config: Config, retry_after: int | None
) -> None:
    state.fail_next(3, retry_after=retry_after)
    started = time.monotonic()
    assert_in_step(conn, state, run(config))
    if retry_after:  # three waits of Retry-After seconds, not the test's tiny backoff
        assert time.monotonic() - started >= 3 * retry_after


def test_25000_records(conn: Any, state: HubSpotState, config: Config) -> None:
    state.add_contacts(25_000, timedelta(seconds=1))
    assert_in_step(conn, state, run(config))
    assert len(raw_ids(conn, "contacts")) == len(COMPANY.contacts) + 25_000


def test_page_of_equal_timestamps(conn: Any, state: HubSpotState, config: Config) -> None:
    state.add_contacts(30)  # 30 contacts share one millisecond; pages hold 10
    assert_in_step(conn, state, run(config, page=10))


def test_equal_timestamps_past_the_search_cap(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    state.add_contacts(10_050)  # more than 10,000 share one millisecond: walked by id
    assert_in_step(conn, state, run(config))


def test_page_of_equal_timestamps_then_the_next_millisecond(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    state.add_contacts(30)
    state.set_now(ANCHOR + timedelta(milliseconds=1))
    state.add_contacts(3, start=6_000_000)  # one millisecond later than the full pages
    assert_in_step(conn, state, run(config, page=10))


def test_archived_and_deleted_leave_raw(conn: Any, state: HubSpotState, config: Config) -> None:
    run(config)
    deals = sorted(source_ids(state, "deals"))
    contact = min(source_ids(state, "contacts"))
    state.archive("deals", deals[0])
    state.delete("deals", deals[1])
    state.archive("contacts", contact)
    runs = run(config, at_ms=SYNC_MS + 3_600_000)
    assert_in_step(conn, state, runs)
    assert [(r.object, r.deleted) for r in runs] == [("contacts", 1), ("deals", 2)]
    assert [r.raw_count for r in runs] == [len(source_ids(state, o)) for o in ("contacts", "deals")]


def test_missing_field_stops_the_sync_naming_it(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    # Caught against HubSpot's property list before anything is read.
    state.drop_property("deals", "dealstage")
    with pytest.raises(Exception) as caught:
        run(config)
    assert "property dealstage missing" in chain(caught.value)


def test_reconcile_reports_absent_and_stale_records(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    absent, stale = sorted(source_ids(state, "deals"))[:2]
    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (absent,))
        cur.execute(  # raw holds an older version: a change the read missed
            "UPDATE raw.hubspot_deals SET hs_lastmodifieddate = hs_lastmodifieddate"
            " - interval '1 millisecond' WHERE id = %s",
            (stale,),
        )
    conn.commit()
    runs = reconcile(client(config), conn, SYNC_MS)
    assert [(r.object, r.lost_ids) for r in runs] == [
        ("contacts", ()),
        ("deals", tuple(sorted([absent, stale]))),
    ]
    assert not runs[1].ok


def test_empty_source_list_deletes_nothing(conn: Any, state: HubSpotState, config: Config) -> None:
    run(config)
    for rec in list(state.records["deals"].values()):
        state.delete("deals", rec.id)
    runs = reconcile(client(config), conn, SYNC_MS)
    assert (runs[1].deleted, runs[1].refused_empty_source, runs[1].ok) == (0, True, False)
    assert len(raw_ids(conn, "deals")) == len(
        source_ids(HubSpotState.from_company(COMPANY, ANCHOR), "deals")
    )


def raw_columns(conn: Any, table: str) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns"
            " WHERE table_schema = 'raw' AND table_name = %s AND column_name NOT LIKE '\\_dlt%%'",
            (table,),
        )
        return dict(cur.fetchall())


def test_account_with_no_contacts_and_no_owners_syncs(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    # dlt creates a table only from data: before the tables were declared, this account failed
    # every sync on a missing raw.hubspot_contacts (measured 20.12.2026).
    for rec in list(state.records["contacts"].values()):
        state.delete("contacts", rec.id)
    state.owners.clear()
    assert_in_step(conn, state, run(config))
    assert raw_ids(conn, "contacts") == []
    with conn.cursor() as cur:
        cur.execute("SELECT count(*), count(manager_name) FROM business.open_deals")
        open_deals, named = cur.fetchone()
        cur.execute("SELECT count(*) FROM core.people")
        assert cur.fetchone() == (0,)
    conn.commit()  # a read left open would hold the lock the next sync needs
    assert (open_deals > 0, named) == (True, 0)
    # The first contact arrives into the table the empty sync created.
    state.set_now(SYNC_AT)
    state.add_contacts(1)
    assert_in_step(conn, state, run(config, at_ms=SYNC_MS + 3_600_000))
    assert raw_ids(conn, "contacts") == ["5000000"]


def test_tables_have_the_declared_types_with_or_without_data(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    # The types dlt inferred before the columns were declared (measured 20.12.2026): an install
    # made earlier keeps its tables as they are.
    run(config)
    assert {t: raw_columns(conn, t) for t in TABLES} == RAW_TYPES
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA raw CASCADE; DROP SCHEMA meta CASCADE")
    conn.commit()
    for obj in ("contacts", "deals"):
        for rec in list(state.records[obj].values()):
            state.delete(obj, rec.id)
    state.owners.clear()
    assert_in_step(conn, state, run(config))
    assert {t: raw_columns(conn, t) for t in TABLES[:3]} == {t: RAW_TYPES[t] for t in TABLES[:3]}


def test_empty_stage_list_stops_the_sync_and_keeps_the_stages(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    state.pipelines.clear()
    with pytest.raises(Exception) as caught:
        run(config, at_ms=SYNC_MS + 3_600_000)
    assert "HubSpot listed no deal stages" in chain(caught.value)
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM raw.hubspot_deal_stages WHERE is_closed ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["declined", "done"]
        cur.execute(f"SELECT error {RESULTS} ORDER BY id DESC LIMIT 1")
        assert cur.fetchone() == ("PipelineStepFailed",)


def test_record_exactly_at_the_upper_bound(conn: Any, state: HubSpotState, config: Config) -> None:
    state.set_now(SYNC_AT - timedelta(minutes=5))  # == this sync's upper bound
    state.add_contacts(1)
    runs = run(config)
    assert all(r.ok for r in runs)  # not read (< bound) and not counted lost (< bound)
    assert "5000000" not in raw_ids(conn, "contacts")
    assert_in_step(conn, state, run(config, at_ms=SYNC_MS + 3_600_000))


def test_a_package_left_by_a_crash_does_not_stand_in_for_new_changes(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    import dlt

    from seamjoin.connectors.hubspot import resources

    pipeline = dlt.pipeline(  # a crash after extract and normalize, before load
        pipeline_name="seamjoin_hubspot",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="raw",
        pipelines_dir=str(sync._work(config)),
    )
    pipeline.extract(resources(client(config), SYNC_MS - 300_000))
    pipeline.normalize()
    deal = min(source_ids(state, "deals"))
    state.set_now(SYNC_AT)
    state.update("deals", deal, dealname="Renamed")
    runs = run(config, at_ms=SYNC_MS + 3_600_000)
    assert_in_step(conn, state, runs)
    with conn.cursor() as cur:
        cur.execute("SELECT dealname FROM raw.hubspot_deals WHERE id = %s", (deal,))
        assert cur.fetchone() == ("Renamed",)


def test_change_after_upper_bound_is_not_a_loss(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    state.set_now(SYNC_AT)  # newer than the upper bound: belongs to the next sync
    state.add_contacts(1)
    runs = run(config)
    assert all(r.ok for r in runs)
    assert "5000000" not in raw_ids(conn, "contacts")


def test_kill_9_mid_sync_then_rerun(conn: Any, state: HubSpotState, config: Config) -> None:
    state.add_contacts(2_000, timedelta(seconds=1))
    env = {
        **os.environ,
        "SEAMJOIN_DB_URL": DB_URL,
        "SEAMJOIN_HUBSPOT_TOKEN": TOKEN,
        "SEAMJOIN_HUBSPOT_BASE_URL": config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
        "SEAMJOIN_PIPELINES_DIR": str(config.pipelines_dir),
        "SEAMJOIN_DEPLOYMENT": str(hubspot_only()),
    }
    child = subprocess.Popen(
        [sys.executable, "-m", "seamjoin.sync"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    calls, killed = 0, threading.Event()

    def kill() -> None:
        nonlocal calls
        calls += 1
        if calls == 5 and not killed.is_set():  # mid-way through the contact pages
            os.kill(child.pid, signal.SIGKILL)
            killed.set()

    state.on_request(kill)
    child.wait(timeout=120)
    assert killed.is_set() and child.returncode == -signal.SIGKILL
    assert_in_step(conn, state, sync.run(config, hub=client(config)))


def chain(exc: BaseException | None) -> str:
    parts = []
    while exc is not None:
        parts.append(str(exc))
        exc = exc.__cause__ or exc.__context__
    return " | ".join(parts)


def test_searches_are_paced_to_five_per_second(state: HubSpotState, config: Config) -> None:
    hub = HubSpot(config, search_interval_s=0.2)
    started = time.monotonic()
    for _ in range(3):
        list(hub.changed("deals", 0, SYNC_MS))
    assert time.monotonic() - started >= 0.4  # three searches: two pauses


def test_reader_yields_each_record_once(state: HubSpotState, config: Config) -> None:
    state.add_contacts(30)  # one millisecond, three pages: the walk re-reads its boundary
    ids = [r["id"] for r in client(config, page=10).changed("contacts", 0, SYNC_MS)]
    assert len(ids) == len(set(ids)) == len(state.records["contacts"])


def test_equal_timestamp_walk_repeats_after_a_shift(config: Config, state: HubSpotState) -> None:
    for rec in list(state.records["contacts"].values()):
        state.delete("contacts", rec.id)
    state.add_contacts(30)  # only these: the first page is the equal-millisecond page
    calls = 0

    def shift() -> None:
        nonlocal calls
        calls += 1
        if calls == 4:  # before the walk's second offset page: one record leaves the value
            state.set_now(SYNC_AT)
            state.update("contacts", "5000000", lastname="Moved")

    state.on_request(shift)
    ids = {r["id"] for r in client(config, page=10).changed("contacts", 0, SYNC_MS)}
    assert ids == {str(5_000_000 + i) for i in range(30)}


def test_walk_by_id_survives_shifts_on_every_pass(config: Config, state: HubSpotState) -> None:
    # Found by review: with an offset walk, these moves made record #20 skipped twice.
    for rec in list(state.records["contacts"].values()):
        state.delete("contacts", rec.id)
    state.add_contacts(30)
    calls = 0

    def leave(*ids: int) -> None:
        state.set_now(SYNC_AT)
        for i in ids:
            state.update("contacts", str(5_000_000 + i), lastname="Moved")

    def shift() -> None:
        nonlocal calls
        calls += 1
        if calls == 5:
            leave(0)
        if calls == 6:
            leave(*range(1, 10))
        if calls == 7:
            leave(10)

    state.on_request(shift)
    ids = {r["id"] for r in client(config, page=10).changed("contacts", 0, SYNC_MS)}
    assert {str(5_000_000 + i) for i in range(11, 30)} <= ids


def test_raw_columns_are_exactly_the_requested_properties(conn: Any, config: Config) -> None:
    run(config)
    for obj in ("contacts", "deals"):
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw'"
                " AND table_name = %s AND column_name NOT LIKE '\\_dlt%%'",
                (f"hubspot_{obj}",),
            )
            got = {r[0] for r in cur.fetchall()}
        assert got == {"id", *PROPERTIES[obj]}, obj


def test_a_lost_record_is_read_again_by_the_same_sync(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    # The cursor is already past both records: only reconciliation knows they are wrong.
    run(config)
    absent, stale = sorted(source_ids(state, "deals"))[:2]
    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (absent,))
        cur.execute(
            "UPDATE raw.hubspot_deals SET dealname = 'Old', hs_lastmodifieddate ="
            " hs_lastmodifieddate - interval '1 millisecond' WHERE id = %s",
            (stale,),
        )
    conn.commit()
    runs = run(config, at_ms=SYNC_MS + 3_600_000)  # nothing changed in HubSpot since
    assert_in_step(conn, state, runs)
    with conn.cursor() as cur:
        cur.execute("SELECT dealname FROM raw.hubspot_deals WHERE id = %s", (stale,))
        assert cur.fetchone() == (state.records["deals"][stale].props["dealname"],)
        cur.execute(f"SELECT object, lost, ok {RESULTS} ORDER BY id")
        # after the first sync's two rows: the state after the second read, not before it
        assert cur.fetchall()[2:] == [("contacts", 0, True), ("deals", 0, True)]


def test_a_second_sync_at_once_refuses_and_the_first_finishes(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    reading, release = threading.Event(), threading.Event()

    def hold() -> None:  # the first sync's first request waits: it is in its reading phase
        if not reading.is_set():
            reading.set()
            release.wait(30)

    state.on_request(hold)
    got: list[list[Run]] = []
    first = threading.Thread(target=lambda: got.append(run(config)))
    first.start()
    try:
        assert reading.wait(30)
        with pytest.raises(sync.SyncAlreadyRunning):
            run(config)  # the same database and the same dlt folder, as two cron runs
        with conn.cursor() as cur:  # a table lock in meta, which the MCP role cannot reach
            cur.execute(
                "SELECT locktype, relation::regclass::text, mode FROM pg_locks"
                " WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                " AND (locktype = 'advisory' OR relation = to_regclass(%s))",
                (sync.LOCK,),
            )
            assert cur.fetchall() == [("relation", sync.LOCK, "ExclusiveLock")]
        conn.commit()
    finally:
        release.set()
        first.join(60)
    assert_in_step(conn, state, got[0])
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw._dlt_loads")
        # two loads: changes, then links (a first sync has deals to link)
        assert cur.fetchone() == (2,)
        cur.execute(
            "SELECT object, ok, error FROM meta.sync_runs WHERE error IS DISTINCT FROM 'started'"
            " ORDER BY id"
        )
        assert cur.fetchall() == [
            (sync.REFUSED, False, "SyncAlreadyRunning"), ("contacts", True, None),
            ("deals", True, None), ("views", True, None),
        ]  # fmt: skip


def test_a_failed_second_read_is_a_failure_of_the_source(
    conn: Any, state: HubSpotState, config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    run(config)
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM raw.hubspot_deals WHERE id = %s", (min(source_ids(state, "deals")),)
        )
    conn.commit()

    def broken(*_: Any) -> None:
        raise RuntimeError("second read failed")

    monkeypatch.setattr(hubspot, "reread", broken)
    with pytest.raises(RuntimeError):
        run(config, at_ms=SYNC_MS + 3_600_000)
    with conn.cursor() as cur:
        cur.execute(f"SELECT object, error {RESULTS} ORDER BY id DESC LIMIT 2")
        assert sorted(cur.fetchall()) == [("contacts", "RuntimeError"), ("deals", "RuntimeError")]


TELEMETRY_HOST = "telemetry.scalevector.ai"  # dlt's default telemetry endpoint (dlt 1.33)


def deployment_with(tmp_path: Path, extra: str = "") -> Path:
    """A copy of the demo's HubSpot-only folder; `extra` is appended to its seamjoin.toml, whose
    last section is [hubspot.deals]."""
    folder = tmp_path / "deployment"
    folder.mkdir()
    (folder / "seamjoin.toml").write_text((hubspot_only() / "seamjoin.toml").read_text() + extra)
    return folder


def test_a_field_added_to_the_config_reaches_raw(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    deal = min(source_ids(state, "deals"))
    state.update("deals", deal, closedate="2026-11-20T10:00:00.000Z")
    folder = deployment_with(tmp_path, 'closedate = "time"\n')
    added = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                        str(config.pipelines_dir), folder)  # fmt: skip
    assert_in_step(conn, state, run(added))
    with conn.cursor() as cur:
        cur.execute(
            "SELECT data_type FROM information_schema.columns WHERE table_schema = 'raw'"
            " AND table_name = 'hubspot_deals' AND column_name = 'closedate'"
        )
        assert cur.fetchall() == [(TS,)]
        cur.execute("SELECT closedate FROM raw.hubspot_deals WHERE id = %s", (deal,))
        assert cur.fetchone() == (datetime(2026, 11, 20, 10, tzinfo=UTC),)


def test_a_field_whose_type_changed_stops_the_sync_until_raw_is_dropped(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    base, work = config.env["SEAMJOIN_HUBSPOT_BASE_URL"], str(config.pipelines_dir)
    deal = min(source_ids(state, "deals"))
    state.update("deals", deal, closedate="2026-11-20T10:00:00.000Z")
    folder = deployment_with(tmp_path, 'closedate = "time"\n')
    run(demo_config(DB_URL, TOKEN, base, work, folder))
    toml = folder / "seamjoin.toml"
    for old, new, kind in (("time", "text", "text"), ("text", "time", "timestamp")):  # and back
        toml.write_text(toml.read_text().replace(f'closedate = "{old}"', f'closedate = "{new}"'))
        config = demo_config(DB_URL, TOKEN, base, work, folder)
        with pytest.raises(SyncError, match=f"closedate is read as {kind} but raw") as caught:
            run(config)
        steps = re.search(r"run: (DROP TABLE.*?), and sync", str(caught.value))
        assert steps
        with conn.cursor() as cur:
            cur.execute(steps[1])
        conn.commit()
        assert_in_step(conn, state, run(config))
    with conn.cursor() as cur:
        cur.execute("SELECT closedate FROM raw.hubspot_deals WHERE id = %s", (deal,))
        assert cur.fetchone() == (datetime(2026, 11, 20, 10, tzinfo=UTC),)


@pytest.mark.parametrize("name", ["is_vip_", "2nd_phone", "a" * 64])
def test_a_field_the_loader_would_rename_is_refused(
    config: Config, tmp_path: Path, name: str
) -> None:
    renamed = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                          str(config.pipelines_dir), deployment_with(tmp_path, f'{name} = "text"\n'))  # fmt: skip
    with pytest.raises(ConfigError, match=f"field {name} is not supported"):
        run(renamed)


def test_half_of_a_cut_emoji_does_not_stop_the_sync(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    deal = min(source_ids(state, "deals"))
    state.update("deals", deal, dealname="Boiler \ud83d \U0001f600")
    state.owners[0]["firstName"] = "Ann \ud83d"
    assert all(r.ok for r in run(config))
    with conn.cursor() as cur:
        cur.execute("SELECT dealname FROM raw.hubspot_deals WHERE id = %s", (deal,))
        assert cur.fetchone() == ("Boiler \ufffd \U0001f600",)
        cur.execute(
            "SELECT first_name FROM raw.hubspot_owners WHERE id = %s", (state.owners[0]["id"],)
        )
        assert cur.fetchone() == ("Ann \ufffd",)


@pytest.mark.parametrize("token", ["pat-n\u0430-SECRET", "pat-na SECRET", "pat\nSECRET"])
def test_a_key_that_cannot_be_one_is_refused_and_not_shown(config: Config, token: str) -> None:
    wrong = replace(config, env={**config.env, "SEAMJOIN_HUBSPOT_TOKEN": token})
    with pytest.raises(ConfigError, match="SEAMJOIN_HUBSPOT_TOKEN is not a HubSpot key") as caught:
        sync.run(wrong)
    assert "SECRET" not in chain(caught.value)


@pytest.mark.parametrize("text", ["next spring", "2026-01-01x10:00", "1200"])
def test_a_text_in_a_time_field_stops_the_sync_and_is_not_shown(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path, text: str
) -> None:
    deal = min(source_ids(state, "deals"))
    state.update("deals", deal, closedate=text)
    timed = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                        str(config.pipelines_dir), deployment_with(tmp_path, 'closedate = "time"\n'))  # fmt: skip
    with pytest.raises(Exception) as caught:
        run(timed)
    said = chain(caught.value)
    assert f'HubSpot deals {deal}: closedate is "time"' in said and text not in said


def test_a_configured_field_hubspot_lacks_stops_the_sync_by_name(
    conn: Any, config: Config, tmp_path: Path
) -> None:
    folder = deployment_with(tmp_path, 'no_such_field = "text"\n')
    lacking = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                          str(config.pipelines_dir), folder)  # fmt: skip
    with pytest.raises(Exception) as caught:
        run(lacking)
    assert "property no_such_field missing" in chain(caught.value)


def test_a_connector_failure_is_recorded_for_that_connector_only(
    conn: Any, state: HubSpotState, config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from seamjoin import connectors

    def broken(*_: Any) -> list[Run]:
        raise RuntimeError("other source unreachable")

    other = SimpleNamespace(
        NAME="other", objects=lambda _: ("things",), check=lambda _: None, sync=broken
    )
    monkeypatch.setattr(connectors, "CONNECTORS", (other, hubspot))  # the failing one first
    both = replace(config, settings={**config.settings, "other": {}})
    with pytest.raises(RuntimeError, match="other source unreachable"):
        sync.run(both, now_ms=SYNC_MS, hub=client(config))
    with conn.cursor() as cur:
        cur.execute(f"SELECT source, object, ok, error {RESULTS} ORDER BY id")
        assert cur.fetchall() == [
            ("other", "things", False, "RuntimeError"),
            ("hubspot", "contacts", True, None),
            ("hubspot", "deals", True, None),
        ]
    assert set(raw_ids(conn, "deals")) == source_ids(state, "deals")


def test_a_deployment_without_a_known_source_is_refused(config: Config) -> None:

    with pytest.raises(ConfigError, match=r"configures no source: expected one of \[hubspot\]"):
        sync.run(replace(config, settings={}), now_ms=SYNC_MS)


def test_a_sync_sends_nothing_to_dlt_telemetry(
    conn: Any, state: HubSpotState, config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    from urllib.parse import urlsplit

    import requests
    from dlt.common.runtime import telemetry
    from requests.adapters import HTTPAdapter

    hosts: list[str | None] = []
    send = HTTPAdapter.send

    def spy(self: HTTPAdapter, request: Any, *args: Any, **kwargs: Any) -> Any:
        host = urlsplit(request.url).hostname
        hosts.append(host)
        if host == TELEMETRY_HOST:
            raise requests.ConnectionError("blocked by the test")
        return send(self, request, *args, **kwargs)

    monkeypatch.setattr(HTTPAdapter, "send", spy)
    assert_in_step(conn, state, run(config))
    telemetry.stop_telemetry()  # waits for telemetry still queued
    assert "127.0.0.1" in hosts  # the spy saw the sync's own requests
    assert TELEMETRY_HOST not in hosts


def test_a_sync_never_loads_the_json_library_with_known_defects(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    assert_in_step(conn, state, run(config))
    assert "simplejson" in sys.modules and "orjson" not in sys.modules


def test_the_command_reads_the_folder_and_its_env_file(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    folder = deployment_with(tmp_path)
    (folder / ".env").write_text(
        f"SEAMJOIN_DB_URL={DB_URL}\nSEAMJOIN_HUBSPOT_TOKEN={TOKEN}\n"
        f"SEAMJOIN_HUBSPOT_BASE_URL={config.env['SEAMJOIN_HUBSPOT_BASE_URL']}\n"
        f"SEAMJOIN_PIPELINES_DIR={config.pipelines_dir}\n"
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith("SEAMJOIN_")}
    command = [sys.executable, "-m", "seamjoin.cli"]
    done = subprocess.run(
        [*command, "sync", "--deployment", str(folder)], check=False, env=env, timeout=120
    )
    assert done.returncode == 0
    assert set(raw_ids(conn, "deals")) == source_ids(state, "deals")
    status = subprocess.run(
        [*command, "status", "--deployment", str(folder)], check=False, env=env, timeout=60,
        capture_output=True, text=True,
    )  # fmt: skip
    assert status.returncode == 0, status.stderr
    lines = status.stdout.splitlines()
    assert [line.split(":")[0] for line in lines[:2]] == ["hubspot contacts", "hubspot deals"]
    assert all(line.endswith(": ok") for line in lines[:2])
    assert len(lines) == 3 and lines[2].startswith("settings, views and questions: ")
    assert lines[2].endswith(": ok")


def test_an_added_field_reaches_existing_rows(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    run(config)
    deal = min(source_ids(state, "deals"))
    # set in HubSpot without a change to the record: an incremental read would not see it
    state.records["deals"][deal].props["closedate"] = "2026-11-20T10:00:00.000Z"
    folder = deployment_with(tmp_path, 'closedate = "time"\n')
    added = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                        str(config.pipelines_dir), folder)  # fmt: skip
    assert_in_step(conn, state, run(added, at_ms=SYNC_MS + 3_600_000))
    with conn.cursor() as cur:
        cur.execute("SELECT closedate FROM raw.hubspot_deals WHERE id = %s", (deal,))
        assert cur.fetchone() == (datetime(2026, 11, 20, 10, tzinfo=UTC),)


def test_a_field_hubspot_lacks_is_named_when_no_record_changed(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    state.drop_property("deals", "dealstage")  # no record changes: nothing will be read
    with pytest.raises(hubspot.SyncError, match="property dealstage missing from HubSpot"):
        run(config, at_ms=SYNC_MS + 3_600_000)


@pytest.mark.parametrize("field", ["phone", "email", "dealname", "pipeline", "createdate"])
def test_a_field_the_core_reads_cannot_be_left_out(
    conn: Any, config: Config, tmp_path: Path, field: str
) -> None:
    # On a database that has it, it would stay as it was, or empty for new rows, without a word.
    run(config)
    folder = deployment_with(tmp_path)
    toml = folder / "seamjoin.toml"
    kept = [li for li in toml.read_text().splitlines() if not li.startswith(f"{field} = ")]
    toml.write_text("\n".join(kept))
    without = demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                          str(config.pipelines_dir), folder)  # fmt: skip
    with pytest.raises(ConfigError, match=rf"^seamjoin.toml: \[hubspot\.\w+\] .*{field}") as e:
        run(without, at_ms=SYNC_MS + 3_600_000)
    assert "\n" not in str(e.value)


def test_a_configuration_error_stops_the_sync_before_it_begins(conn: Any, config: Config) -> None:
    # nothing is marked as started; the command itself then leaves its mark (test_sync_state)

    run(config)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM meta.sync_runs")
        before = cur.fetchone()
    conn.commit()
    no_token = {k: v for k, v in config.env.items() if k != "SEAMJOIN_HUBSPOT_TOKEN"}
    with pytest.raises(ConfigError, match="^missing setting: SEAMJOIN_HUBSPOT_TOKEN$"):
        sync.run(replace(config, env=no_token), now_ms=SYNC_MS + 3_600_000)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM meta.sync_runs")
        assert cur.fetchone() == before


# Deal to contact links: raw.hubspot_deal_contacts, core.deal_contacts.

BATCH_READ = "/batch/read"
FIRST_LINKS = {(d.id, d.contact_id) for d in COMPANY.deals if not d.archived}
LATER = SYNC_MS + 3_600_000  # a sync after a change made at SYNC_AT
LATER2 = SYNC_MS + 2 * 3_600_000


def association_requests(state: HubSpotState) -> int:
    return sum(1 for method, path in state.requests if method == "POST" and BATCH_READ in path)


def deal_links(conn: Any) -> set[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute("SELECT deal_id, person_id FROM core.deal_contacts")
        got = set(cur.fetchall())
    conn.commit()  # a read left open would hold the lock the next sync needs
    return got


def test_links_reach_core_one_row_per_deal_and_contact(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    deal = min(source_ids(state, "deals"))
    spare = max(source_ids(state, "contacts"))
    state.link(deal, spare)  # two contacts on one deal
    assert_in_step(conn, state, run(config))
    expected = FIRST_LINKS | {(deal, spare)}
    assert deal_links(conn) == expected
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM core.deal_contacts")
        assert cur.fetchone() == (len(expected),)  # no duplicate rows
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'core'"
            " AND table_name = 'deal_contacts' ORDER BY ordinal_position"
        )
        assert [r[0] for r in cur.fetchall()] == ["deal_id", "person_id"]
    conn.commit()


def test_a_link_added_or_removed_alone_shows_after_the_next_sync(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    deal = min(source_ids(state, "deals"))
    first = next(c for d, c in FIRST_LINKS if d == deal)
    other = next(c for c in sorted(source_ids(state, "contacts")) if c != first)
    before = state.records["deals"][deal].props["dealname"]
    state.set_now(SYNC_AT)
    state.link(deal, other)  # nothing else about the deal changes
    assert state.records["deals"][deal].props["dealname"] == before
    run(config, at_ms=LATER)
    assert deal_links(conn) == FIRST_LINKS | {(deal, other)}
    state.set_now(SYNC_AT + timedelta(hours=1))
    state.unlink(deal, first)
    run(config, at_ms=LATER2)
    assert deal_links(conn) == (FIRST_LINKS - {(deal, first)}) | {(deal, other)}
    state.set_now(SYNC_AT + timedelta(hours=2))
    state.unlink(deal, other)  # the deal ends with no links: its row is replaced, not kept
    run(config, at_ms=LATER2 + 3_600_000)
    assert deal_links(conn) == FIRST_LINKS - {(deal, first)}


def test_a_deployment_from_before_links_gets_every_deals_links(
    conn: Any, state: HubSpotState, config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = hubspot.resources
    with monkeypatch.context() as earlier:  # the version before links: no link table, no read
        earlier.setattr(
            hubspot, "resources", lambda *a: [r for r in real(*a) if "deal_contacts" not in r.name]
        )
        earlier.setattr(hubspot, "deals_to_link", lambda _: [])
        earlier.setattr(hubspot, "drop_orphan_links", lambda _: None)
        earlier.setattr(sync.layers, "build", lambda *_: False)  # its views read the new table
        earlier.setattr(sync.layers, "check_questions", lambda *_: None)  # which read the views
        run(config)
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('raw.hubspot_deal_contacts')")
        assert cur.fetchone() == (None,)
    conn.commit()
    run(config, at_ms=LATER)  # no deal changed since
    assert association_requests(state) == 1
    assert deal_links(conn) == FIRST_LINKS


def test_a_deal_or_contact_reconciliation_removed_leaves_no_row(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    first, second = sorted(FIRST_LINKS)[:2]
    gone_deal, gone_contact = first[0], second[1]
    state.archive("deals", gone_deal)
    state.delete("contacts", gone_contact)
    state.set_now(SYNC_AT)
    run(config, at_ms=LATER)
    got = deal_links(conn)
    assert got == {(d, c) for d, c in FIRST_LINKS if d != gone_deal and c != gone_contact}
    assert not any(d == gone_deal or c == gone_contact for d, c in got)


@pytest.mark.parametrize(("changed", "requests"), [(0, 0), (3, 1), (1000, 1), (1001, 2)])
def test_requests_per_sync_are_changed_deals_over_1000_rounded_up(
    conn: Any, state: HubSpotState, config: Config, changed: int, requests: int
) -> None:
    state.add_deals(1200)
    total = len(source_ids(state, "deals"))
    run(config)
    assert association_requests(state) == -(-total // 1000) == 2  # the first sync reads every deal
    state.set_now(SYNC_AT)
    for deal in sorted(source_ids(state, "deals"))[:changed]:
        state.update("deals", deal, dealname="Renamed")
    before = association_requests(state)
    run(config, at_ms=LATER)
    assert association_requests(state) - before == requests


def test_a_first_sync_of_2540_deals_makes_three_requests(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    state.add_deals(2500)
    assert len(source_ids(state, "deals")) == 2540
    run(config)
    assert association_requests(state) == 3


def test_a_sync_with_nothing_changed_makes_no_association_request(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    before = association_requests(state)
    run(config, at_ms=LATER)
    assert association_requests(state) == before


def drop_error(_: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"].pop()  # a deal asked for, answered nowhere
    return 207, p


def drop_result(_: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["results"].pop()
    return 207, p


def edit_result(key: str, value: Any) -> Any:
    def edit(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p["results"][0][key] = value
        return status, p

    return edit


def edit_to(value: Any) -> Any:
    def edit(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p["results"][0]["to"][0]["toObjectId"] = value
        return status, p

    return edit


def edit_error(key: str, value: Any) -> Any:
    def edit(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p["errors"][0][key] = value
        return status, p

    return edit


def edit_top(key: str, value: Any) -> Any:
    def edit(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p[key] = value
        return status, p

    return edit


def doubled_result(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["results"].append(p["results"][0])
    return status, p


def result_also_in_errors(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"][0]["context"]["fromObjectId"] = [p["results"][0]["from"]["id"]]
    return status, p


def unasked_result(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["results"][0]["from"]["id"] = "1"
    return status, p


def with_status(code: int) -> Any:
    return lambda _, p: (code, p)


def no_context_ids(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"][0]["context"]["fromObjectId"] = []
    return status, p


def unasked_error(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"][0]["context"]["fromObjectId"] = ["1"]
    return status, p


def string_ids_error(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"][0]["context"]["fromObjectId"] = [5]
    return status, p


def doubled_error(status: int, p: dict[str, Any]) -> tuple[int, Any]:
    p["errors"].append(p["errors"][0])
    return status, p


GUARDS = {
    "status 202": (with_status(202), "unexpected HTTP status 202"),
    "no results list": (edit_top("results", {}), "no `results` list"),
    "errors not a list": (edit_top("errors", {}), "`errors` is not a list"),
    "from.id not a string": (edit_result("from", {"id": 5}), "no string from.id"),
    "result not asked for": (unasked_result, "was not asked for"),
    "result twice": (doubled_result, "appears twice in `results`"),
    "result with paging": (edit_result("paging", {"next": {"after": "x"}}), "carries paging"),
    "to not a list": (edit_result("to", {}), "`to` is not a list"),
    "toObjectId a string": (edit_to("5"), "no integer toObjectId"),
    "toObjectId a bool": (edit_to(True), "no integer toObjectId"),
    "toObjectId missing": (edit_to(None), "no integer toObjectId"),
    "error not an object": (edit_top("errors", ["x"]), "not an object"),
    "another error category": (edit_error("category", "VALIDATION_ERROR"), "VALIDATION_ERROR"),
    "another error subcategory": (edit_error("subCategory", "crm.other"), "crm.other"),
    "no deal ids in an error": (no_context_ids, "no context.fromObjectId"),
    "ids of an error not strings": (string_ids_error, "no context.fromObjectId"),
    "error for a deal not asked for": (unasked_error, "was not asked for"),
    "deal in results and errors": (result_also_in_errors, "in `results` and in `errors`"),
    "deal twice in errors": (doubled_error, "in `results` and in `errors`, or twice"),
    "deal in neither": (drop_error, "is in neither"),
}


@pytest.mark.parametrize("name", GUARDS)
def test_an_answer_the_sync_does_not_understand_is_a_sync_error_naming_it(
    state: HubSpotState, config: Config, name: str
) -> None:
    change, message = GUARDS[name]
    linked = min(d for d, _ in FIRST_LINKS)
    unlinked = "6000000"
    state.add_deals(1)
    state.rewrite_associations = change
    with pytest.raises(hubspot.SyncError, match="deal-contact associations") as caught:
        client(config).deal_contacts([linked, unlinked])
    assert message in str(caught.value)
    assert f"from deal {linked}" in str(caught.value)  # where


def test_an_empty_to_list_and_a_missing_errors_key_are_read_as_no_links(
    state: HubSpotState, config: Config
) -> None:
    def shape(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p["results"] = [{"from": {"id": "6000000"}, "to": []}]
        del p["errors"]
        return 200, p

    state.add_deals(1)
    state.rewrite_associations = shape
    assert client(config).deal_contacts(["6000000"]) == {"6000000": []}


def test_an_answer_it_does_not_understand_stops_the_sync_and_stores_no_links(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    state.rewrite_associations = edit_result("paging", {"next": {"after": "x"}})
    with pytest.raises(Exception) as caught:
        run(config)
    text = chain(caught.value)
    assert "HubSpot deal-contact associations" in text and "carries paging" in text
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.hubspot_deal_contacts")
        assert cur.fetchone() == (0,)  # nothing partial: the batch is stored whole or not at all
        cur.execute(f"SELECT error {RESULTS} ORDER BY id DESC LIMIT 1")
        assert cur.fetchone() == ("PipelineStepFailed",)
    conn.commit()
    state.rewrite_associations = None  # the next sync reads them
    run(config, at_ms=LATER)
    assert deal_links(conn) == FIRST_LINKS


def test_a_contact_listed_twice_for_a_deal_is_one_link(state: HubSpotState, config: Config) -> None:
    def twice(status: int, p: dict[str, Any]) -> tuple[int, Any]:
        p["results"][0]["to"].append(p["results"][0]["to"][0])
        return status, p

    deal = min(d for d, _ in FIRST_LINKS)
    state.rewrite_associations = twice
    got = client(config).deal_contacts([deal])
    assert got == {deal: [next(c for d, c in FIRST_LINKS if d == deal)]}


def test_the_link_read_asks_for_the_deals_left_in_raw_after_the_last_check(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    brought_back, deleted = sorted(source_ids(state, "deals"))[:2]
    with conn.cursor() as cur:  # raw lacks one deal (the second read restores it) and still
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (brought_back,))
        cur.execute(  # holds one that HubSpot archived (reconciliation deletes it); neither
            "DELETE FROM raw.hubspot_deal_contacts WHERE deal_id = ANY(%s)",  # has a link row
            ([brought_back, deleted],),
        )
    conn.commit()
    state.archive("deals", deleted)
    asked = len(state.association_asks)
    run(config, at_ms=LATER)
    assert state.association_asks[asked:] == [[brought_back]]
    assert (brought_back, next(c for d, c in FIRST_LINKS if d == brought_back)) in deal_links(conn)


def test_link_rows_of_a_deal_raw_no_longer_holds_are_deleted_from_raw(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    gone = min(source_ids(state, "deals"))
    state.archive("deals", gone)
    asked = len(state.association_asks)
    run(config, at_ms=LATER)  # no deal changed: nothing is read, the orphan is still deleted
    assert state.association_asks[asked:] == []
    with conn.cursor() as cur:
        cur.execute("SELECT deal_id FROM raw.hubspot_deal_contacts")
        assert {r[0] for r in cur.fetchall()} == source_ids(state, "deals")
    conn.commit()


def test_a_rejected_link_answer_in_a_later_sync_keeps_the_old_rows_and_the_next_sync_fixes_them(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    run(config)
    deal = min(source_ids(state, "deals"))
    spare = max(source_ids(state, "contacts"))
    state.set_now(SYNC_AT)
    state.link(deal, spare)
    state.rewrite_associations = edit_result("paging", {"next": {"after": "x"}})
    with pytest.raises(Exception) as caught:
        run(config, at_ms=LATER)
    assert "carries paging" in chain(caught.value)
    assert deal_links(conn) == FIRST_LINKS  # the old rows stay
    with conn.cursor() as cur:
        cur.execute(f"SELECT object, ok, error {RESULTS} ORDER BY id DESC LIMIT 2")
        assert sorted(cur.fetchall()) == [
            ("contacts", False, "PipelineStepFailed"), ("deals", False, "PipelineStepFailed"),
        ]  # fmt: skip
    conn.commit()
    state.rewrite_associations = None
    run(config, at_ms=LATER2)
    assert deal_links(conn) == FIRST_LINKS | {(deal, spare)}


# Stage groups: [hubspot.stage_groups], raw.hubspot_deal_stages.stage_group, core.deals.stage_group.

AFTER = '[hubspot.stage_groups]\nafter_inspection = ["inspection", "estimate"]\n'


def with_groups(tmp_path: Path, config: Config, groups: str) -> Config:
    """The demo's HubSpot folder with its [hubspot.stage_groups] section replaced by `groups`
    (whole section text, or "" for none)."""
    text = (hubspot_only() / "seamjoin.toml").read_text()
    start = text.index("[hubspot.stage_groups]")
    end = text.index("\n\n", start)
    folder = tmp_path / "groups"
    folder.mkdir()
    (folder / "seamjoin.toml").write_text(text[:start] + groups + text[end:])
    return demo_config(DB_URL, TOKEN, config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
                       str(config.pipelines_dir), folder)  # fmt: skip


def deal_loads(conn: Any) -> dict[str, str]:
    """Deal id to the load that wrote its row."""
    with conn.cursor() as cur:
        cur.execute("SELECT id, _dlt_load_id FROM raw.hubspot_deals")
        got = dict(cur.fetchall())
    conn.commit()
    return got


def deal_groups(conn: Any) -> dict[str, str | None]:
    with conn.cursor() as cur:
        cur.execute("SELECT stage, stage_group FROM core.deals")
        got = dict(cur.fetchall())
    conn.commit()  # an open read would block the next sync's ALTER TABLE
    return got


@pytest.mark.parametrize(
    ("groups", "message"),
    [
        ('[hubspot.stage_groups]\nAfter = ["a"]\n', "the name must be words"),
        ('[hubspot.stage_groups]\nafter__x = ["a"]\n', "the name must be words"),
        ('[hubspot.stage_groups]\n"after-x" = ["a"]\n', "the name must be words"),
        ('[hubspot.stage_groups]\nafter2 = ["a"]\n', "the name must be words"),
        ("[hubspot.stage_groups]\nafter = []\n", "non-empty list"),
        ('[hubspot.stage_groups]\nafter = "a"\n', "non-empty list"),
        ("[hubspot.stage_groups]\nafter = [1]\n", "non-empty list"),
        ('[hubspot.stage_groups]\nafter = [""]\n', "non-empty list"),
        ('[hubspot.stage_groups]\nafter = [" inspection"]\n', "no spaces around"),
        ('[hubspot.stage_groups]\nafter = ["a", "a"]\n', "distinct"),
        ('[hubspot.stage_groups]\nx = ["a"]\ny = ["b", "a"]\n', "stage a is also in group x"),
    ],
)
def test_a_wrong_stage_group_setting_stops_the_sync_before_anything_is_written(
    conn: Any, config: Config, tmp_path: Path, groups: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        run(with_groups(tmp_path, config, groups))
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('meta.sync_runs'), to_regclass('raw.hubspot_deals')")
        assert cur.fetchone() == (None, None)


@pytest.mark.parametrize("groups", ["", AFTER, AFTER + 'later = ["approved", "done"]\n'])
def test_a_right_stage_group_setting_or_none_is_accepted(
    conn: Any, config: Config, tmp_path: Path, groups: str
) -> None:
    hubspot.check(with_groups(tmp_path, config, groups))


def test_a_named_stage_hubspot_does_not_list_stops_the_sync_before_anything_is_loaded(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    run(config)
    before = deal_groups(conn), deal_loads(conn)
    changed = next(iter(state.records["deals"].values()))
    changed.updated = SYNC_AT + timedelta(
        minutes=30
    )  # a change the stopped sync must not half-load
    named = with_groups(tmp_path, config, AFTER.replace('"estimate"', '"no_such_stage"'))
    with pytest.raises(Exception) as caught:
        run(named, at_ms=LATER)
    assert "no deal stage 'no_such_stage'" in chain(caught.value)
    assert "after_inspection" in chain(caught.value)
    assert (deal_groups(conn), deal_loads(conn)) == before


def test_stage_rows_and_deals_carry_their_group_or_null(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    run(config)
    with conn.cursor() as cur:
        cur.execute("SELECT id, stage_group FROM raw.hubspot_deal_stages")
        got = dict(cur.fetchall())
    conn.commit()
    assert got == {
            "request": None, "inspection": "after_inspection", "estimate": "after_inspection",
            "approved": None, "done": None, "declined": None,
        }  # fmt: skip
    groups = deal_groups(conn)
    assert {s for s, g in groups.items() if g} == {"inspection", "estimate"}
    assert {g for g in groups.values() if g} == {"after_inspection"}
    run(with_groups(tmp_path, config, ""), at_ms=LATER)  # no section: as before, no group
    assert set(deal_groups(conn).values()) == {None}


def test_changing_only_the_config_changes_the_answer_for_deals_that_did_not_change(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    run(config)
    before, loads = deal_groups(conn), deal_loads(conn)
    other = with_groups(tmp_path, config, '[hubspot.stage_groups]\nlate = ["approved"]\n')
    run(other, at_ms=LATER)
    assert deal_loads(conn) == loads  # no deal was read again
    after = deal_groups(conn)
    assert {s for s, g in before.items() if g} == {"inspection", "estimate"}
    assert {s for s, g in after.items() if g} == {"approved"}
    assert set(after.values()) == {None, "late"}


def test_a_stage_id_in_two_pipelines_gives_both_stages_its_group(
    conn: Any, state: HubSpotState, config: Config, tmp_path: Path
) -> None:
    first = state.pipelines[0]
    state.pipelines.append({**first, "id": "second", "stages": [
        {**s, "id": "special" if s["id"] == "estimate" else s["id"]} for s in first["stages"]
    ]})  # fmt: skip
    grouped = with_groups(tmp_path, config, AFTER.replace('"estimate"', '"special"'))
    run(grouped)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT pipeline_id, id FROM raw.hubspot_deal_stages WHERE stage_group IS NOT NULL"
            " ORDER BY 1, 2"
        )
        # "inspection" is in both pipelines, "special" only in the second: listed once is enough
        assert cur.fetchall() == [("default", "inspection"), ("second", "inspection"),
                                  ("second", "special")]  # fmt: skip


@pytest.mark.parametrize("groups", ["", AFTER])
def test_a_database_without_the_group_column_gets_it_on_the_next_sync(
    conn: Any,
    state: HubSpotState,
    config: Config,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    groups: str,
) -> None:
    deployment = with_groups(tmp_path, config, groups)
    real_columns, real_stages, real_texts = (
        hubspot.source.columns,
        HubSpot.stages,
        sync.layers.sql_texts,
    )

    def old_columns(types: dict[str, str]) -> Any:
        return real_columns({k: v for k, v in types.items() if k != "stage_group"})

    def old_stages(self: HubSpot) -> Iterator[dict[str, Any]]:
        for row in real_stages(self):
            row.pop("stage_group")
            yield row

    def old_texts(c: Config) -> dict[str, str]:
        texts = real_texts(c)
        assert " s.stage_group," in texts["hubspot"]
        texts["hubspot"] = texts["hubspot"].replace(" s.stage_group,", "")
        return texts

    with monkeypatch.context() as before:  # the version before: no column, a core without it
        before.setattr(hubspot.source, "columns", old_columns)
        before.setattr(HubSpot, "stages", old_stages)
        before.setattr(sync.layers, "sql_texts", old_texts)
        run(deployment)
    assert "stage_group" not in raw_columns(conn, "hubspot_deal_stages")
    conn.commit()
    run(deployment, at_ms=LATER)  # the current version, nothing changed in HubSpot
    assert "stage_group" in raw_columns(conn, "hubspot_deal_stages")
    expected = {"inspection", "estimate"} if groups else set()
    assert {s for s, g in deal_groups(conn).items() if g} == expected
