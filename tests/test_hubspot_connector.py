"""Failure tests for the HubSpot connector against the emulator and a real Postgres.

Oracle: reconciliation (a separate function) compares the full id set in the emulator with
`raw`; every test ends with zero lost ids and zero duplicates. Needs Postgres from
`docker compose up -d` (or SEAMJOIN_TEST_DB_URL) as a user that may create databases and roles
(CREATEDB, CREATEROLE): each session gets its own (tests/testdb.py). Without them the tests skip.
"""

import os
import signal
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO, demo_config
from testdb import ADMIN_URL

from seamjoin import sync
from seamjoin.config import Config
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
    "hubspot_owners": {"id": V, "first_name": V, "last_name": V, "email": V},
    "hubspot_deal_stages": {
        "pipeline_id": V, "id": V, "label": V, "display_order": "bigint", "is_closed": "boolean",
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
        cur.execute("DROP SCHEMA IF EXISTS raw CASCADE; DROP SCHEMA IF EXISTS meta CASCADE")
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
        cur.execute("SELECT id, first_name, last_name, email FROM raw.hubspot_owners ORDER BY id")
        assert cur.fetchall() == [
            (m.id, m.first_name, m.last_name, m.email) for m in COMPANY.managers
        ]
        cur.execute("SELECT id FROM raw.hubspot_deal_stages WHERE is_closed ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["declined", "done"]
        cur.execute("SELECT ok, as_of FROM meta.sync_runs ORDER BY id")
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
            "(SELECT max(load_id) FROM raw._dlt_loads)"
        )
        assert cur.fetchall() == [(deal, "Renamed")]
        cur.execute(
            "SELECT count(*) FROM raw.hubspot_contacts WHERE _dlt_load_id = "
            "(SELECT max(load_id) FROM raw._dlt_loads)"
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
    with conn.cursor() as cur:
        cur.execute("SELECT object, lost, lost_ids, ok FROM meta.sync_runs ORDER BY id DESC")
        assert cur.fetchone() == ("deals", 2, sorted([absent, stale]), False)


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
        cur.execute("SELECT error FROM meta.sync_runs ORDER BY id DESC LIMIT 1")
        assert cur.fetchone() == ("PipelineStepFailed",)


def test_record_exactly_at_the_upper_bound(conn: Any, state: HubSpotState, config: Config) -> None:
    state.set_now(SYNC_AT - timedelta(minutes=5))  # == this sync's upper bound
    state.add_contacts(1)
    runs = run(config)
    assert all(r.ok for r in runs)  # not read (< bound) and not counted lost (< bound)
    assert "5000000" not in raw_ids(conn, "contacts")
    assert_in_step(conn, state, run(config, at_ms=SYNC_MS + 3_600_000))


def test_interrupted_load_is_finished_before_new_changes(
    conn: Any, state: HubSpotState, config: Config
) -> None:
    import dlt

    from seamjoin.connectors.hubspot import resources

    pipeline = dlt.pipeline(  # a crash after extract and normalize, before load
        pipeline_name="seamjoin_hubspot",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="raw",
        pipelines_dir=config.pipelines_dir,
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
        "SEAMJOIN_DEPLOYMENT": str(DEMO),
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
        cur.execute("SELECT object, lost, ok FROM meta.sync_runs ORDER BY id")
        # first sync; this sync's check (both lost); the check after the second read
        assert cur.fetchall()[2:] == [
            ("contacts", 0, True), ("deals", 2, False), ("contacts", 0, True), ("deals", 0, True),
        ]  # fmt: skip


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
        assert cur.fetchone() == (1,)  # one load: as a single sync
        cur.execute("SELECT object, ok, error FROM meta.sync_runs ORDER BY id")
        assert cur.fetchall() == [
            (sync.REFUSED, False, "SyncAlreadyRunning"), ("contacts", True, None),
            ("deals", True, None),
        ]  # fmt: skip


def test_a_failed_second_read_is_a_failure_before_the_check(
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
        cur.execute("SELECT object, error FROM meta.sync_runs ORDER BY id DESC LIMIT 2")
        assert sorted(cur.fetchall()) == [("contacts", "RuntimeError"), ("deals", "RuntimeError")]


TELEMETRY_HOST = "telemetry.scalevector.ai"  # dlt's default telemetry endpoint (dlt 1.33)


def deployment_with(tmp_path: Path, extra: str = "") -> Path:
    """A copy of the demo folder; `extra` is appended to its seamjoin.toml, whose last section
    is [hubspot.deals]."""
    folder = tmp_path / "deployment"
    folder.mkdir()
    (folder / "seamjoin.toml").write_text((DEMO / "seamjoin.toml").read_text() + extra)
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
    from dataclasses import replace
    from types import SimpleNamespace

    from seamjoin import connectors

    def broken(*_: Any) -> list[Run]:
        raise RuntimeError("other source unreachable")

    other = SimpleNamespace(NAME="other", OBJECTS=("things",), check=lambda _: None, sync=broken)
    monkeypatch.setattr(connectors, "CONNECTORS", (other, hubspot))  # the failing one first
    both = replace(config, settings={**config.settings, "other": {}})
    with pytest.raises(RuntimeError, match="other source unreachable"):
        sync.run(both, now_ms=SYNC_MS, hub=client(config))
    with conn.cursor() as cur:
        cur.execute("SELECT source, object, ok, error FROM meta.sync_runs ORDER BY id")
        assert cur.fetchall() == [
            ("other", "things", False, "RuntimeError"),
            ("hubspot", "contacts", True, None),
            ("hubspot", "deals", True, None),
        ]
    assert set(raw_ids(conn, "deals")) == source_ids(state, "deals")


def test_a_deployment_without_a_known_source_is_refused(config: Config) -> None:
    from dataclasses import replace

    from seamjoin.config import ConfigError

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
    assert lines[-1].startswith("Not stored: a failure after the last check")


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


def test_a_configuration_error_writes_nothing_to_meta(conn: Any, config: Config) -> None:
    from dataclasses import replace

    from seamjoin.config import ConfigError

    run(config)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM meta.sync_runs")
        before = cur.fetchone()
    conn.commit()  # an open read would block a failure record's ALTER TABLE: a hang, not a red
    no_token = {k: v for k, v in config.env.items() if k != "SEAMJOIN_HUBSPOT_TOKEN"}
    with pytest.raises(ConfigError, match="^missing setting: SEAMJOIN_HUBSPOT_TOKEN$"):
        sync.run(replace(config, env=no_token), now_ms=SYNC_MS + 3_600_000)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM meta.sync_runs")
        assert cur.fetchone() == before
