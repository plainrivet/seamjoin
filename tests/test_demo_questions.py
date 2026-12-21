"""The demo's four questions over two sources: stuck_deals, missed_visits, repeat_repairs and
repair_then_deal, each through the real MCP tool, against a database the sync built.

Each question is two files in examples/demo/questions/ and nothing in src/: these tests hold them
to their definitions. The expected values never come from the SQL:
  * the generator's seeded truth (seeds 5, 11 and 14), with the details of each row counted again
    in Python from the generated records;
  * a small world built here by hand (`edge`), each client of which is one case at a limit, and a
    larger one (`bulk`) for the cut at 100 rows; their expected answers are written out below.
The data time is moved with `world.data_time(...)` (it writes meta.sync_runs, where the sync
writes it), so one sync serves every case of a world. Days, weeks and quarters are on Kyiv's
clock, which is the MCP session's zone.
Needs Postgres from `docker compose up -d`, like test_layers.
"""

import asyncio
import json
import os
import re
import secrets
import shutil
import tempfile
import time
import tomllib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO
from mcp import Client
from psycopg2 import sql
from test_demo_bookings import clients as visit_clients
from test_demo_bookings import kyiv_days_before, last_inspections, ref
from test_layers import MCP_URL, TOKEN, setup_roles
from test_matching import MATCH_SQL, VISITS_SQL, demo_env, sync_demo
from testdb import ADMIN_URL, MAINTENANCE_URL, MCP, SYNC

from seamjoin import questions as question_files
from seamjoin import sync
from seamjoin.config import read_settings
from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import generate
from seamjoin.demo.company import CANARY_PII_EMAIL, Company, Contact, Deal, Manager
from seamjoin.demo.company import generate as generate_company
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.mcp.server import CLIENT_TEXT, build_server

pytestmark = pytest.mark.db

KYIV = ZoneInfo("Europe/Kyiv")
NOW = datetime(2026, 12, 1, tzinfo=UTC)  # the generator's `now`: a Tuesday
SEEDS = [5, 11, 14]
TOOLS = ("stuck_deals", "missed_visits", "repeat_repairs", "repair_then_deal")
OPEN = ("request", "inspection", "estimate", "approved")


def kyiv(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    """A wall-clock time in Kyiv, as the UTC instant it is."""
    return datetime(year, month, day, hour, minute, tzinfo=KYIV).astimezone(UTC)


# --- a database with the demo folder synced into it -------------------------------------------


@dataclass
class World:
    ask: Callable[..., dict[str, Any]]
    data_time: Callable[..., Any]
    visits: list[dict[str, Any]]
    company: Company
    secrets_: list[str] = field(default_factory=list)  # texts no answer may hold
    truth: dict[str, Any] = field(default_factory=dict)


def rebuild_roles() -> None:
    conn = psycopg2.connect(ADMIN_URL, connect_timeout=3)
    with conn.cursor() as cur:
        for schema in ("business", "core", "raw", "raw_staging", "meta"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        for role in (MCP, SYNC):
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
            if cur.fetchone():
                cur.execute(f"DROP OWNED BY {role}; DROP ROLE {role}")
    conn.commit()
    setup_roles(conn)
    conn.commit()
    conn.close()


STAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")


def timed(value: Any) -> Any:
    """The answer as JSON gives it, with its UTC time stamps read back as datetimes."""
    if isinstance(value, str) and STAMP.fullmatch(value):
        return datetime.fromisoformat(value)
    if isinstance(value, list):
        return [timed(v) for v in value]
    if isinstance(value, dict):
        return {k: timed(v) for k, v in value.items()}
    return value


SOURCES = {"deals": ("hubspot", "deals"), "contacts": ("hubspot", "contacts")}
SOURCES["visits"] = ("postgres", "visits")


def sync_world(
    company: Company,
    visits: list[dict[str, Any]],
    at: datetime,
    links: list[tuple[str, str]] | None = None,
    truth: dict[str, Any] | None = None,
) -> Iterator[World]:
    """Sync the demo folder (both sources) once, with the data time `at`; yield the world."""
    rebuild_roles()
    state = HubSpotState.from_company(company, at)
    state.set_now(at - timedelta(hours=1))  # a link moves the deal's change time to "now"
    for deal_id, contact_id in links or []:
        state.link(deal_id, contact_id)
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"
    bookings_db.create_database(MAINTENANCE_URL, name)
    url = bookings_db.database_url(MAINTENANCE_URL, name)
    bookings_db.load_visits(url, visits)
    scratch = Path(tempfile.mkdtemp(prefix="seamjoin_dq_"))
    admin = psycopg2.connect(ADMIN_URL)
    admin.autocommit = True
    server = build_server(DEMO)
    try:
        with serve(state, TOKEN) as base:
            env = demo_env(base, scratch, SEAMJOIN_BOOKINGS_URL=url)
            sync_demo(env, at + timedelta(milliseconds=sync.SEARCH_LAG_MS))  # the data time: `at`

        def ask(tool: str, **args: int) -> dict[str, Any]:
            async def go() -> Any:
                async with Client(server) as c:
                    return await c.call_tool(tool, args)

            out = asyncio.run(go())
            assert not out.is_error, out.content
            return timed(dict(out.structured_content))  # type: ignore[no-any-return]

        @contextmanager
        def data_time(everything: datetime | None = None, **each: datetime) -> Iterator[None]:
            """Set the data time of the sources (`deals`, `contacts`, `visits`, or all at once)
            for the calls inside, then put it back."""
            chosen = dict.fromkeys(SOURCES, everything) if everything else {}
            chosen |= each
            with admin.cursor() as cur:
                cur.execute("SELECT id, as_of FROM meta.sync_runs")
                before = cur.fetchall()
                for key, when in chosen.items():
                    cur.execute(
                        "UPDATE meta.sync_runs SET as_of = %s WHERE (source, object) = (%s, %s)",
                        (when, *SOURCES[key]),
                    )
            try:
                yield
            finally:
                with admin.cursor() as cur:
                    for id_, was in before:
                        cur.execute(
                            "UPDATE meta.sync_runs SET as_of = %s WHERE id = %s", (was, id_)
                        )

        with admin.cursor() as cur:
            cur.execute("SELECT DISTINCT as_of FROM meta.sync_runs WHERE object <> 'sync'")
            assert [r[0] for r in cur.fetchall()] == [at], "the sources share one data time"
        yield World(ask, data_time, visits, company, truth=truth or {})
    finally:
        admin.close()
        drop = psycopg2.connect(MAINTENANCE_URL)
        drop.autocommit = True
        with drop.cursor() as cur:
            cur.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
        drop.close()
        shutil.rmtree(scratch, ignore_errors=True)


@pytest.fixture(scope="module")
def mcp_url(test_database: None) -> Iterator[None]:
    patch = pytest.MonkeyPatch()
    patch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    yield
    patch.undo()


@pytest.fixture(scope="module", params=SEEDS, ids=[f"seed{s}" for s in SEEDS])
def seeded(request: pytest.FixtureRequest, mcp_url: None) -> Iterator[World]:
    data = generate(request.param, NOW)
    yield from sync_world(
        generate_company(request.param, NOW), data["visits"], NOW, truth=data["truth"]
    )


# --- the hand-built worlds ------------------------------------------------------------------------


def phone(n: int) -> str:
    return f"+380{500_000_000 + n}"


def national(n: int) -> str:
    return f"0{500_000_000 + n}"


CANARY_EMAIL = "canary.4c1d@example.org"
CANARY_ADDRESS = "Canary Street 99, apt 9, Kyiv"
MANAGERS = (
    Manager("1001", "Anna", "Hill", "anna.hill@example.com"),
    Manager("1002", "Boris", "Stone", "boris.stone@example.org"),
)
AS = kyiv(2027, 1, 14, 12, 0)  # Thursday noon in Kyiv; the week starts on Monday 11 January


def ago(days: float, minutes: int = 0, base: datetime = AS) -> datetime:
    """`days` wall-clock days (and `minutes` more) before `base` on Kyiv's clock."""
    return (base.astimezone(KYIV) - timedelta(days=days)).astimezone(UTC) - timedelta(
        minutes=minutes
    )


@dataclass
class Who:
    """How a person writes themselves into the bookings: a name, a phone text, an e-mail text."""

    name: str
    phone: str | None = None
    email: str | None = None


def by_phone(n: int, name: str) -> Who:
    return Who(name, national(n))  # the bookings write the national form; HubSpot the full one


class Data:
    """A CRM and a bookings database, written by hand."""

    def __init__(self, base: datetime = AS) -> None:
        self.base = base  # the data time: nothing is recorded as changed after it
        self.contacts: list[Contact] = []
        self.deals: list[Deal] = []
        self.links: list[tuple[str, str]] = []
        self.visits: list[dict[str, Any]] = []
        self.secrets: list[str] = [CANARY_EMAIL, CANARY_ADDRESS]

    def contact(self, id_: str, name: str, n: int | None = None, email: str | None = None) -> str:
        first, _, last = name.partition(" ")
        number = phone(n) if n is not None else None
        stamp = self.base - timedelta(days=400)
        self.contacts.append(Contact(id_, first, last, number, email, stamp, stamp))
        if number:
            self.secrets.append(re.sub(r"\D", "", number)[-7:])
        return id_

    def deal(
        self, id_: str, contacts: list[str], stage: str, manager: str, created: datetime
    ) -> str:
        updated = min(created, self.base - timedelta(days=1))
        self.deals.append(Deal(id_, f"Deal {id_}", stage, manager, contacts[0], created, updated))
        self.links += [(id_, c) for c in contacts[1:]]
        return id_

    def visit(self, who: Who, start: datetime, kind: str, status: str) -> str:
        stamp = min(start, self.base) - timedelta(days=1)
        self.visits.append(
            {
                "id": len(self.visits) + 1,
                "client_name": who.name,
                "phone": who.phone,
                "email": who.email,
                "address": CANARY_ADDRESS,
                "starts_at": start,
                "type": kind,
                "status": status,
                "created_at": stamp,
                "changed_at": stamp,
            }
        )
        return str(len(self.visits))

    def company(self) -> Company:
        return Company(MANAGERS, tuple(self.contacts), tuple(self.deals), ())


class Edge:
    """The ids of the cases of the hand-built world, by what they are for."""

    many_keyless: list[str]
    many_open: list[str]


def edge_data() -> tuple[Data, Edge]:
    d, e = Data(), Edge()
    long_ago = kyiv(2026, 1, 10, 10, 0)

    def inspections(who: Who, *days: float) -> None:
        for n_days in days:
            d.visit(who, ago(n_days), "inspection", "done")

    # --- stuck_deals: a deal in a stage after the inspection, the client's last done inspection ---
    for n, who in (
        (1, "Exact Edge"), (2, "Minute Over"), (3, "Recent Last"), (4, "Old Then Missed"),
        (5, "Pair Old"), (6, "Pair Recent"), (7, "Twin Oldest"), (8, "Twin Older"),
        (9, "Solo Old"), (11, "Shared Phone"), (12, "Wrong Stage"), (13, "Closed Deal"),
        (14, "Approved Deal"), (15, "No Done Inspection"), (17, "Hidden Recent"),
        (18, "Late Deal"), (19, "Autumn Clock"), (20, "Spring Clock"),
    ):  # fmt: skip
        d.contact(str(100 + n), who, n)
    d.contact("10", "Pair Nothing")  # a second contact of a deal, with no visits at all
    d.contact("211", "Shared Phone", 11)  # the second contact with this phone: ambiguous
    e.exact = d.deal("7001", ["101"], "inspection", "1001", long_ago)
    inspections(by_phone(1, "Exact Edge"), 14)
    e.minute = d.deal("7002", ["102"], "estimate", "1002", long_ago)
    d.visit(by_phone(2, "Minute Over"), ago(14, 1), "inspection", "done")
    e.recent = d.deal("7003", ["103"], "inspection", "1001", long_ago)
    inspections(by_phone(3, "Recent Last"), 60, 5)
    e.old_missed = d.deal("7004", ["104"], "inspection", "1001", long_ago)
    who = by_phone(4, "Old Then Missed")
    inspections(who, 20)
    d.visit(who, ago(2), "inspection", "scheduled")  # a later one that is not done
    d.visit(who, ago(1), "repair", "done")
    e.pair_recent = d.deal("7005", ["105", "106"], "inspection", "1002", long_ago)
    inspections(by_phone(5, "Pair Old"), 30)
    inspections(by_phone(6, "Pair Recent"), 3)
    e.twins = d.deal("7006", ["107", "108"], "estimate", "1001", long_ago)
    inspections(by_phone(7, "Twin Oldest"), 40)
    inspections(by_phone(8, "Twin Older"), 25)
    e.solo = d.deal("7007", ["109", "10"], "inspection", "1002", long_ago)
    inspections(by_phone(9, "Solo Old"), 33)
    e.ambiguous = d.deal("7008", ["111"], "inspection", "1001", long_ago)
    inspections(by_phone(11, "Shared Phone"), 40)
    d.deal("7009", ["112"], "request", "1001", long_ago)
    inspections(by_phone(12, "Wrong Stage"), 40)
    d.deal("7010", ["113"], "done", "1001", long_ago)
    inspections(by_phone(13, "Closed Deal"), 40)
    d.deal("7011", ["114"], "approved", "1001", long_ago)
    inspections(by_phone(14, "Approved Deal"), 40)
    d.deal("7012", ["115"], "inspection", "1001", long_ago)
    d.visit(by_phone(15, "No Done Inspection"), ago(40), "inspection", "missed")
    d.visit(by_phone(15, "No Done Inspection"), ago(30), "inspection", "scheduled")
    e.hidden = d.deal("7014", ["117"], "inspection", "1002", ago(10))
    inspections(by_phone(17, "Hidden Recent"), 30, 3)
    e.late = d.deal("7015", ["118"], "estimate", "1001", ago(2))
    inspections(by_phone(18, "Late Deal"), 30)
    e.autumn = d.deal("7016", ["119"], "inspection", "1001", long_ago)
    d.visit(by_phone(19, "Autumn Clock"), kyiv(2026, 10, 20, 10, 0), "inspection", "done")
    e.spring = d.deal("7017", ["120"], "inspection", "1002", long_ago)
    d.visit(by_phone(20, "Spring Clock"), kyiv(2027, 3, 22, 10, 0), "inspection", "done")
    # --- missed_visits: the week of Monday 11 January 2027 and others ---
    for n, who, deal in (
        (21, "Open Deal", ("7101", "request", "1001", kyiv(2026, 12, 1))),
        (22, "Closed Only", ("7102", "done", "1001", kyiv(2026, 12, 1))),
        (25, "Late Open", ("7105", "inspection", "1002", ago(1))),
        (29, "Many Visits", ("7106", "request", "1001", kyiv(2026, 12, 1))),
    ):  # fmt: skip
        d.contact(str(100 + n), who, n)
        d.deal(deal[0], [str(100 + n)], deal[1], deal[2], deal[3])
    d.contact("124", "Pair Open", 24)
    d.contact("224", "Pair Open", 24)  # two contacts, one phone: the match is ambiguous
    d.deal("7103", ["124"], "request", "1001", kyiv(2026, 12, 1))
    d.deal("7104", ["224"], "request", "1001", kyiv(2026, 12, 1))
    w = by_phone(21, "Open Deal")
    e.m_monday = d.visit(w, kyiv(2027, 1, 11, 0, 0), "repair", "missed")  # the week's first minute
    e.m_late_open = d.visit(by_phone(25, "Late Open"), kyiv(2027, 1, 11, 9, 0), "repair", "missed")
    e.m_closed = d.visit(by_phone(22, "Closed Only"), kyiv(2027, 1, 12, 9, 0), "repair", "missed")
    e.m_walk_in = d.visit(by_phone(23, "Walk In"), kyiv(2027, 1, 12, 10, 0), "repair", "missed")
    e.m_pair = d.visit(by_phone(24, "Pair Open"), kyiv(2027, 1, 13, 9, 0), "repair", "cancelled")
    walk = by_phone(28, "Later Visits")
    d.visit(walk, kyiv(2027, 1, 15, 10, 0), "repair", "missed")  # after the data time: not yet
    e.m_cancelled_later = d.visit(walk, kyiv(2027, 1, 15, 11, 0), "repair", "cancelled")
    e.m_sunday = d.visit(w, kyiv(2027, 1, 17, 23, 59), "inspection", "cancelled")  # last minute
    other = by_phone(27, "Other Status")
    d.visit(other, kyiv(2027, 1, 12, 8, 0), "repair", "done")
    d.visit(other, kyiv(2027, 1, 14, 18, 0), "repair", "scheduled")
    e.m_week_before = d.visit(Who("Sunday Night"), kyiv(2027, 1, 10, 23, 59), "repair", "cancelled")
    e.m_week_start = d.visit(Who("Monday Early"), kyiv(2027, 1, 4, 0, 0), "repair", "missed")
    e.m_two_back = d.visit(Who("Sunday Night Two"), kyiv(2027, 1, 3, 23, 59), "repair", "missed")
    for label, when, status in (  # weeks with a clock change: 169 and 167 hours
        ("fall_before", kyiv(2026, 10, 18, 23, 59), "missed"),
        ("fall_first", kyiv(2026, 10, 19, 0, 0), "missed"),
        ("fall_last", kyiv(2026, 10, 25, 23, 59), "cancelled"),
        ("fall_next", kyiv(2026, 10, 26, 0, 0), "missed"),
        ("spring_before", kyiv(2027, 3, 21, 23, 59), "missed"),
        ("spring_first", kyiv(2027, 3, 22, 0, 0), "missed"),
        ("spring_last", kyiv(2027, 3, 28, 23, 59), "cancelled"),
        ("spring_next", kyiv(2027, 3, 29, 0, 0), "missed"),
    ):  # fmt: skip
        setattr(e, label, d.visit(Who(label), when, "repair", status))
    week = kyiv(2026, 11, 2, 7, 0)  # twenty-five visits in the week of Monday 2 November 2026
    e.many_keyless = [
        d.visit(Who(f"Keyless {i}"), week + timedelta(minutes=10 * i), "repair", "missed")
        for i in range(3)
    ]
    e.many_open = [
        d.visit(by_phone(29, "Many Visits"), week + timedelta(hours=1, minutes=10 * i),
                "repair", "missed")
        for i in range(22)
    ]  # fmt: skip
    # --- repeat_repairs ---
    for n, who in (
        (31, "Exact Limit"), (32, "Minute Old"), (33, "Closed Deal Repairs"),
        (34, "Late Deal Repairs"), (38, "Mixed Visits"), (40, "Four Repairs"),
        (41, "Recent Pair"), (42, "Limit Pair"), (43, "Just Out Pair"), (44, "Fall Window"),
    ):  # fmt: skip
        d.contact(str(100 + n), who, n)
    d.contact("139", "Email Only", email=CANARY_EMAIL)

    def repairs(who: Who, *when: datetime, status: str = "done") -> None:
        for at in when:
            d.visit(who, at, "repair", status)

    repairs(by_phone(31, "Exact Limit"), ago(365), ago(100), ago(10))
    repairs(by_phone(32, "Minute Old"), ago(365, 1), ago(100), ago(11))
    d.deal("7301", ["133"], "done", "1001", kyiv(2026, 6, 1))
    repairs(by_phone(33, "Closed Deal Repairs"), ago(30), ago(20), ago(9))
    d.visit(by_phone(33, "Closed Deal Repairs"), ago(400), "installation", "done")
    d.deal("7302", ["134"], "request", "1001", ago(1))
    repairs(by_phone(34, "Late Deal Repairs"), ago(30), ago(20), ago(11))
    d.visit(by_phone(34, "Late Deal Repairs"), ago(400), "installation", "done")  # not repair first
    repairs(by_phone(35, "No Contact"), ago(12), ago(70), ago(180))
    d.contact("136", "Twin Repairs", 36)
    d.contact("236", "Twin Repairs", 36)
    repairs(by_phone(36, "Twin Repairs"), ago(15), ago(45), ago(300))
    d.contact("137", "Twin With Deal", 37)
    d.contact("237", "Twin With Deal", 37)
    d.deal("7303", ["237"], "request", "1002", kyiv(2026, 6, 1))
    repairs(by_phone(37, "Twin With Deal"), ago(15), ago(45), ago(300))
    d.visit(by_phone(37, "Twin With Deal"), ago(400), "installation", "done")
    mixed = by_phone(38, "Mixed Visits")
    repairs(mixed, ago(8), ago(40), ago(90), ago(-1))  # the last is after the data time
    repairs(mixed, ago(50), status="missed")
    repairs(mixed, ago(60), status="cancelled")
    repairs(mixed, ago(-2), status="scheduled")
    d.visit(mixed, ago(70), "inspection", "done")
    repairs(Who("Email Only", None, f"  {CANARY_EMAIL.upper()} "), ago(9), ago(33), ago(77))
    # the same person twice in the CRM: the deal and one repair are behind the second contact
    d.contacts = [c for c in d.contacts if c.id != "140"]
    d.contact("140", "Four Repairs", 40, "four.repairs@example.org")
    d.contact("240", "Four Repairs Copy", None, "four.repairs@example.org")
    d.deal("7304", ["240"], "request", "1001", kyiv(2026, 6, 1))
    repairs(Who("Four Repairs", None, "four.repairs@example.org"), ago(3))
    repairs(by_phone(40, "Four Repairs"), ago(5), ago(25), ago(200), ago(300))
    repairs(by_phone(41, "Recent Pair"), ago(29), ago(1), ago(30, 1))
    repairs(by_phone(42, "Limit Pair"), ago(30), ago(2))
    repairs(by_phone(43, "Just Out Pair"), ago(30, 1), ago(3))
    # exactly 14 days before 3 November 10:00 on the wall clock; 14 days and an hour in UTC
    repairs(by_phone(44, "Fall Window"), kyiv(2026, 10, 20, 10, 0), kyiv(2026, 11, 1, 10, 0))
    # --- repair_then_deal: the first done visit is a repair, the first deal came after it ---
    for n, who in (
        (51, "Minute After"), (52, "Same Moment"), (53, "Inspection First"), (54, "After Missed"),
        (55, "Deal First"), (56, "Shared Earlier"), (57, "Shared Later"), (58, "Quarter Start"),
        (59, "Quarter Before"), (60, "Quarter End"), (61, "Next Quarter"), (62, "Tied Visits"),
        (65, "No Deal"), (68, "Deal Soon"), (70, "Closed First"),
    ):  # fmt: skip
        d.contact(str(100 + n), who, n)
    d.contact("163", "Ambiguous Repair", 63)
    d.contact("263", "Ambiguous Repair", 63)
    d.contact("164", "Ambiguous Inspection", 64)
    d.contact("264", "Ambiguous Inspection", 64)

    def first_repair(n: int, who: str, repair: datetime, *, other: datetime | None = None) -> None:
        w = by_phone(n, who)
        if other:
            d.visit(w, other, "inspection", "done")
        d.visit(w, repair, "repair", "done")

    first_repair(51, "Minute After", kyiv(2027, 1, 5, 10, 0))
    e.minute_after = d.deal("7401", ["151"], "request", "1001", kyiv(2027, 1, 5, 10, 1))
    first_repair(52, "Same Moment", kyiv(2027, 1, 6, 10, 0))
    d.deal("7402", ["152"], "request", "1001", kyiv(2027, 1, 6, 10, 0))
    first_repair(53, "Inspection First", kyiv(2027, 1, 7, 10, 0), other=kyiv(2026, 12, 20, 10, 0))
    d.deal("7410", ["153"], "request", "1001", kyiv(2027, 1, 8, 10, 0))
    w = by_phone(54, "After Missed")
    d.visit(w, kyiv(2026, 12, 10, 10, 0), "inspection", "missed")
    d.visit(w, kyiv(2027, 1, 3, 10, 0), "repair", "done")
    e.after_missed = d.deal("7411", ["154"], "approved", "1002", kyiv(2027, 1, 4, 10, 0))
    first_repair(55, "Deal First", kyiv(2027, 1, 9, 10, 0))
    d.deal("7412", ["155"], "request", "1001", kyiv(2027, 1, 8, 10, 0))
    d.deal("7413", ["155"], "request", "1001", kyiv(2027, 1, 10, 10, 0))
    first_repair(56, "Shared Earlier", kyiv(2027, 1, 2, 10, 0))
    first_repair(57, "Shared Later", kyiv(2027, 1, 3, 10, 0))
    e.shared = d.deal("7405", ["156", "157"], "request", "1002", kyiv(2027, 1, 5, 12, 0))
    first_repair(58, "Quarter Start", kyiv(2026, 6, 1, 10, 0))
    e.q_start = d.deal("7406", ["158"], "request", "1001", kyiv(2026, 10, 1, 0, 0))
    first_repair(59, "Quarter Before", kyiv(2026, 6, 2, 10, 0))
    e.q_before = d.deal("7407", ["159"], "request", "1001", kyiv(2026, 9, 30, 23, 59))
    first_repair(60, "Quarter End", kyiv(2026, 12, 1, 10, 0))
    e.q_end = d.deal("7408", ["160"], "request", "1002", kyiv(2026, 12, 31, 23, 59))
    first_repair(61, "Next Quarter", kyiv(2026, 12, 2, 10, 0))
    e.q_next = d.deal("7409", ["161"], "request", "1001", kyiv(2027, 1, 1, 0, 0))
    tied = by_phone(62, "Tied Visits")
    d.visit(tied, kyiv(2027, 1, 4, 11, 0), "repair", "done")
    d.visit(tied, kyiv(2027, 1, 4, 11, 0), "inspection", "done")
    d.deal("7414", ["162"], "request", "1001", kyiv(2027, 1, 6, 11, 0))
    first_repair(63, "Ambiguous Repair", kyiv(2027, 1, 2, 9, 0))
    d.deal("7415", ["163"], "request", "1001", kyiv(2027, 1, 6, 9, 0))
    first_repair(64, "Ambiguous Inspection", kyiv(2027, 1, 3, 9, 0), other=kyiv(2026, 12, 3, 9, 0))
    d.deal("7416", ["164"], "request", "1001", kyiv(2027, 1, 6, 9, 0))
    first_repair(65, "No Deal", kyiv(2027, 1, 3, 9, 0))
    d.visit(by_phone(66, "Walk In Repair"), kyiv(2027, 1, 3, 9, 0), "repair", "done")
    first_repair(68, "Deal Soon", kyiv(2027, 1, 1, 10, 0))
    e.deal_soon = d.deal("7418", ["168"], "request", "1001", kyiv(2027, 1, 10, 10, 0))
    first_repair(70, "Closed First", kyiv(2027, 1, 2, 15, 0))
    e.closed_first = d.deal("7419", ["170"], "declined", "1002", kyiv(2027, 1, 3, 15, 0))
    # --- what the review found: partly ambiguous matches, other names, no owner, ambiguous last ---
    for n, who in (
        (81, "No Owner"), (82, "Orphan Owner"), (83, "Inspected Pair"), (84, "Repair Only Pair"),
        (88, "Twin Many"), (90, "Candidate Fits"), (93, "Candidate Misses"),
    ):  # fmt: skip
        d.contact(str(100 + n), who, n)
    d.contact("288", "Twin Many", 88)
    d.contact("290", "Candidate Fits", 90)
    d.contact("293", "Candidate Misses", 93)
    ghost = "1999"  # an owner that is not among the managers
    e.no_owner = d.deal("7501", ["181"], "inspection", ghost, long_ago)
    inspections(by_phone(81, "No Owner"), 45)
    first_repair(82, "Orphan Owner", kyiv(2027, 1, 2, 11, 0))
    e.orphan = d.deal("7502", ["182"], "request", ghost, kyiv(2027, 1, 6, 11, 0))
    e.pair_repair_only = d.deal("7503", ["183", "184"], "inspection", "1001", long_ago)
    inspections(by_phone(83, "Inspected Pair"), 30)
    repairs(by_phone(84, "Repair Only Pair"), ago(1))
    # a contact with a phone and an e-mail: later visits with only the e-mail are the same client
    # under another name, and without the phone
    mail = {n: f"person.{n}@example.org" for n in (85, 86, 87, 91, 92, 94, 96)}
    d.contact("185", "Name Shifter", 85, mail[85])
    d.contact("186", "Repair Shifter", 86, mail[86])
    d.contact("187", "First Shifter", 87, mail[87])
    e.shifter = d.deal("7505", ["185"], "inspection", "1001", long_ago)
    d.visit(Who("Old Name", national(85)), ago(50), "inspection", "done")
    d.visit(Who("New Name", None, mail[85]), ago(40), "inspection", "done")
    repairs(Who("Old Repairer", national(86)), ago(40), ago(20))
    repairs(Who("New Repairer", None, mail[86]), ago(5))
    d.visit(Who("Old First", national(87)), kyiv(2027, 1, 2, 12, 0), "repair", "done")
    d.visit(Who("New First", None, mail[87]), kyiv(2027, 1, 4, 12, 0), "repair", "done")
    e.shifted = d.deal("7507", ["187"], "request", "1001", kyiv(2027, 1, 6, 12, 0))
    # ambiguous more often than the sure clients repair, and a candidate who has a deal
    repairs(by_phone(88, "Twin Many"), ago(100), ago(150), ago(200), ago(250), ago(300))
    # a client listed because one candidate's own first deal fits, though the other's came earlier
    first_repair(90, "Candidate Fits", kyiv(2027, 1, 3, 13, 0))
    d.deal("7590", ["190"], "request", "1001", kyiv(2026, 12, 20, 10, 0))
    e.fits = d.deal("7591", ["290"], "request", "1002", kyiv(2027, 1, 8, 10, 0))
    first_repair(93, "Candidate Misses", kyiv(2027, 1, 3, 14, 0))
    d.deal("7593", ["193"], "request", "1001", kyiv(2026, 12, 21, 10, 0))
    d.deal("7594", ["293"], "request", "1002", kyiv(2026, 12, 22, 10, 0))
    # the e-mail of a contact is shared: the visits with only it are ambiguous, those with the
    # phone are not
    d.contact("191", "Maybe Later", 91, mail[91])
    d.contact("291", "Maybe Other", None, mail[91])
    # the deal's second contact has a possible inspection of its own, older than the first one's
    d.contact("391", "Maybe Second", None, "maybe.second@example.org")
    d.contact("491", "Maybe Second Other", None, "maybe.second@example.org")
    d.visit(Who("Maybe Second", None, "maybe.second@example.org"), ago(10), "inspection", "done")
    e.maybe = d.deal("7511", ["191", "391"], "inspection", "1001", long_ago)
    inspections(by_phone(91, "Maybe Later"), 30)
    maybe = Who("Maybe Later", None, mail[91])
    d.visit(maybe, ago(60), "inspection", "done")  # before the sure one: it changes nothing
    d.visit(maybe, ago(3), "inspection", "done")
    d.visit(maybe, ago(2), "repair", "done")
    d.visit(maybe, ago(1), "inspection", "scheduled")
    d.visit(maybe, ago(-1), "inspection", "done")  # after the data time
    e.only_candidates = d.deal("7512", ["291"], "inspection", "1002", long_ago)
    d.contact("192", "Maybe Earlier", 92, mail[92])
    d.contact("292", "Maybe Other Earlier", None, mail[92])
    e.maybe_earlier = d.deal("7513", ["192"], "inspection", "1001", long_ago)
    inspections(by_phone(92, "Maybe Earlier"), 20)
    d.visit(Who("Maybe Earlier", None, mail[92]), ago(60), "inspection", "done")  # older: no news
    d.contact("194", "Earlier Unknown", 94, mail[94])
    d.contact("294", "Earlier Other", None, mail[94])
    first_repair(94, "Earlier Unknown", kyiv(2027, 1, 2, 14, 0))
    e.earlier = d.deal("7595", ["194"], "request", "1001", kyiv(2027, 1, 9, 14, 0))
    d.contact("196", "Earlier Later", 96, mail[96])
    d.contact("296", "Earlier Other Later", None, mail[96])
    first_repair(96, "Earlier Later", kyiv(2027, 1, 2, 15, 0))
    e.earlier_later = d.deal("7596", ["196"], "request", "1001", kyiv(2027, 1, 9, 15, 0))
    d.visit(
        Who("Earlier Later", None, mail[96]), kyiv(2027, 1, 5, 9, 0), "inspection", "done"
    )  # after
    d.deal("7417", ["263"], "request", "1001", kyiv(2027, 1, 7, 9, 0))  # both candidates fit
    other = Who("Earlier Unknown", None, mail[94])
    d.visit(other, kyiv(2026, 12, 15, 9, 0), "inspection", "done")
    d.visit(other, kyiv(2026, 12, 10, 9, 0), "inspection", "done")
    d.visit(other, kyiv(2026, 12, 5, 9, 0), "inspection", "missed")  # not done: not a visit
    d.visit(other, kyiv(2027, 1, 5, 9, 0), "repair", "done")  # after the first repair
    # a phone that nobody has, and the e-mail of a contact with a deal: it is not looked up
    d.contact("197", "Phone Mismatch", None, "mismatch@example.org")
    d.deal("7597", ["197"], "request", "1001", kyiv(2026, 6, 1))
    repairs(Who("Phone Mismatch", national(97), "mismatch@example.org"), ago(7), ago(50), ago(80))
    # one phone shared by twenty-two contacts, in a week of its own
    for i in range(22):
        d.contact(str(400 + i), f"Crowd {i}", 95)
    crowd = by_phone(95, "Crowd")
    e.crowd = [
        d.visit(crowd, kyiv(2026, 12, 8, 10, 0) + timedelta(hours=i), "repair", "missed")
        for i in range(2)
    ]
    e.strangers = [
        d.visit(
            Who(f"Stranger {i}"),
            kyiv(2026, 11, 10, 8, 0) + timedelta(minutes=i),
            "repair",
            "missed",
        )
        for i in range(21)
    ]  # twenty-one visits of nobody in the week of Monday 9 November
    e.nobody = d.visit(Who("No Phone No Mail"), kyiv(2026, 12, 9, 10, 0), "repair", "missed")
    # the canary: an e-mail and an address in the data that no answer may show
    d.visit(Who("Canary Client", None, CANARY_EMAIL), ago(500), "installation", "done")
    return d, e


@pytest.fixture(scope="module")
def edge(mcp_url: None) -> Iterator[tuple[World, Edge]]:
    data, ids = edge_data()
    for world in sync_world(data.company(), data.visits, AS, data.links):
        world.secrets_ = data.secrets
        yield world, ids


# --- the generated company: each question against the generator's truth ----------------------------


def digits_of(visit: dict[str, Any]) -> str:
    return re.sub(r"\D", "", visit["phone"] or "")


def local_days(later: datetime, earlier: datetime) -> int:
    """Whole days between two instants on Kyiv's wall clock."""
    a = later.astimezone(KYIV).replace(tzinfo=None)
    return (a - earlier.astimezone(KYIV).replace(tzinfo=None)).days


def test_stuck_deals_are_the_generators_truth(seeded: World) -> None:
    a = seeded.ask("stuck_deals")
    truth = seeded.truth["stuck_deals"]
    assert a["days"] == truth["days"] == 14 and a["warning"] is None
    assert sorted(r["deal_id"] for r in a["deals"]) == truth["deal_ids"] and truth["deal_ids"]
    assert {r["total"] for r in a["deals"]} == {len(a["deals"])}
    # the facts of each row, counted again from the records
    inspected = last_inspections(seeded.company, seeded.visits)
    by_id = {d.id: d for d in seeded.company.deals}
    names = {m.id: f"{m.first_name} {m.last_name}" for m in seeded.company.managers}
    for r in a["deals"]:
        deal = by_id[r["deal_id"]]
        assert r["inspected_at"] == inspected[r["deal_id"]]
        assert r["days_since_inspection"] == local_days(NOW, inspected[r["deal_id"]])
        assert (r["manager_id"], r["manager_name"]) == (deal.manager_id, names[deal.manager_id])
        assert r["deal_name"] == deal.name
    waits = [r["inspected_at"] for r in a["deals"]]
    assert waits == sorted(waits)
    per: dict[str, int] = {}
    for r in a["deals"]:
        per[r["manager_id"]] = per.get(r["manager_id"], 0) + 1
    assert {m["manager_id"]: m["stuck_deals"] for m in a["per_manager"]} == per


def test_missed_visits_are_the_generators_truth(seeded: World) -> None:
    a = seeded.ask("missed_visits")
    truth = seeded.truth["missed_visits"]
    (row,) = a["weeks"]
    assert (row["week_starts_at"], row["week_ends_at"]) == (
        seeded.truth["week"]["starts_at"],
        seeded.truth["week"]["ends_at"],
    )
    assert row["total_visits"] == truth["total"] and truth["total"] > 0
    assert row["total_visit_ids"] == [str(i) for i in truth["visit_ids"]][:20]
    assert row["with_open_deal"] == truth["with_open_deal"] > 0
    assert row["ambiguous"] == truth["ambiguous"] > 0
    # which visits those are: the week's visits whose client the generator matched
    matching = seeded.truth["matching"]
    client_of = {v["id"]: ref(c) for c in visit_clients(seeded.visits) for v in c}
    in_week = sorted(truth["visit_ids"])
    ambiguous = [v for v in in_week if str(client_of[v]) in matching["ambiguous"]]
    assert row["ambiguous_visit_ids"] == [str(v) for v in ambiguous][:20]
    open_ids = [
        v
        for v in in_week
        if str(client_of[v]) in matching["unambiguous"]
        and any(
            d.contact_id == matching["unambiguous"][str(client_of[v])]
            and d.stage in OPEN
            and not d.archived
            for d in seeded.company.deals
        )
    ]
    assert row["with_open_deal_visit_ids"] == [str(v) for v in open_ids][:20]
    assert len(open_ids) == truth["with_open_deal"]


def repair_expectation(world: World, client_ref: int, match: str) -> dict[str, Any]:
    (client,) = [c for c in visit_clients(world.visits) if ref(c) == client_ref]
    limit = kyiv_days_before(NOW, 365)
    repairs = sorted(
        (v for v in client if v["type"] == "repair" and v["status"] == "done"
         and limit <= v["starts_at"] <= NOW),
        key=lambda v: (-v["starts_at"].timestamp(), v["id"]),
    )  # fmt: skip
    with_phone = [v for v in repairs if digits_of(v)]
    candidates = world.truth["matching"]["ambiguous"].get(str(client_ref), [])
    return {
        "client_name": repairs[0]["client_name"],
        "phone_last_four": digits_of(with_phone[0])[-4:] if with_phone else None,
        "match": match,
        "candidate_contact_ids": candidates if match == "ambiguous" else [],
        "candidates_with_deal": [],
        "duplicate_contact_ids": [],
        "repairs": len(repairs),
        "repair_visit_ids": [str(v["id"]) for v in repairs][:20],
        "last_repair_at": repairs[0]["starts_at"],
    }


def test_repeat_repairs_are_the_generators_truth(seeded: World) -> None:
    a = seeded.ask("repeat_repairs")
    truth = seeded.truth["repeat_repair_no_deal"]
    assert (a["times"], a["days"]) == (truth["times"], truth["days"]) == (3, 365)
    unambiguous = seeded.truth["matching"]["unambiguous"]
    expected = [
        repair_expectation(seeded, r, "unambiguous" if str(r) in unambiguous else "none")
        for r in truth["client_refs"]
    ] + [repair_expectation(seeded, r, "ambiguous") for r in truth["ambiguous_client_refs"]]
    assert {e["match"] for e in expected} == {"unambiguous", "none", "ambiguous"}
    got = [
        {k: v for k, v in r.items() if k not in ("total", "ambiguous_total")} for r in a["clients"]
    ]

    def key(r: dict[str, Any]) -> list[str]:
        return list(r["repair_visit_ids"])

    # the generator's ambiguous clients have no deal for any candidate; a listed ambiguous client
    # that has one is told apart by candidates_with_deal
    sure = [r for r in got if r["match"] != "ambiguous"]
    assert sorted(sure, key=key) == sorted(
        (e for e in expected if e["match"] != "ambiguous"), key=key
    )
    unsure = [r for r in got if r["match"] == "ambiguous"]
    assert sorted((r for r in unsure if not r["candidates_with_deal"]), key=key) == sorted(
        (e for e in expected if e["match"] == "ambiguous"), key=key
    )
    assert {r["total"] for r in a["clients"]} == {len(sure)}
    assert {r["ambiguous_total"] for r in a["clients"]} == {len(unsure)}
    # the main answer first, the ambiguous clients after it; each part by repairs, latest first
    main = [r for r in a["clients"] if r["match"] != "ambiguous"]
    assert a["clients"][: len(main)] == main
    order = [(r["repairs"], r["last_repair_at"]) for r in main]
    assert order == sorted(order, reverse=True)


def test_repair_then_deal_is_the_generators_truth(seeded: World) -> None:
    a = seeded.ask("repair_then_deal")
    truth = seeded.truth["repair_first_then_deal"]
    assert a["quarters_ago"] == truth["quarters_ago"] == 0
    assert sorted(r["deal_id"] for r in a["deals"]) == truth["deal_ids"] and truth["deal_ids"]
    assert all(r["match"] == "unambiguous" for r in a["deals"])
    assert {r["ambiguous_total"] for r in a["deals"]} == {0} and {
        r["total"] for r in a["deals"]
    } == {len(truth["deal_ids"])}
    assert {m["manager_id"]: m["deals"] for m in a["per_manager"]} == truth["deals_by_manager"]
    deals = {d.id: d for d in seeded.company.deals}
    contact_of = seeded.truth["matching"]["unambiguous"]
    clients = {ref(c): c for c in visit_clients(seeded.visits)}
    for r in a["deals"]:
        deal = deals[r["deal_id"]]
        assert r["deal_created_at"] == deal.created_at and r["deal_name"] == deal.name
        assert r["manager_id"] == deal.manager_id
        (client,) = [
            clients[int(k)]
            for k, c in contact_of.items()
            if c == deal.contact_id and int(k) in truth["client_refs"]
        ]
        first = min(v["starts_at"] for v in client if v["status"] == "done")
        assert r["first_repair_at"] == first < deal.created_at


# --- answers hold no e-mail, no full phone, no address; client text is marked ------------------------


def every_answer(world: World) -> Iterator[dict[str, Any]]:
    for tool in TOOLS:
        yield world.ask(tool)
    yield world.ask("repeat_repairs", times=1, days=3650)
    yield world.ask("stuck_deals", days=1)
    yield world.ask("missed_visits", weeks_ago=1)
    yield world.ask("repair_then_deal", quarters_ago=1)


def test_no_answer_holds_an_email_a_full_phone_or_an_address(seeded: World) -> None:
    banned = [CANARY_PII_EMAIL, "canary.8e4b@example.org"]
    banned += [d[-7:] for v in seeded.visits if (d := digits_of(v))]
    banned += [v["address"] for v in seeded.visits if v["address"]]
    for answer in every_answer(seeded):
        text = json.dumps(answer, default=str)
        assert "@" not in text
        assert [s for s in banned if s in text] == []


def test_the_hand_built_world_leaks_nothing_either(edge: tuple[World, Edge]) -> None:
    world, _ = edge
    with world.data_time(kyiv(2027, 2, 1)):
        answers = list(every_answer(world))
    text = json.dumps(answers, default=str)
    assert "@" not in text
    assert [s for s in world.secrets_ if s in text] == []
    assert "Email Only" in text  # the client who writes an e-mail only is there, by name alone


def test_names_are_client_text_and_nothing_else_is(mcp_url: None) -> None:
    async def schemas() -> dict[str, Any]:
        async with Client(build_server(DEMO)) as c:
            return {t.name: t for t in (await c.list_tools()).tools}

    tools = asyncio.run(schemas())
    marked = {}
    for name in TOOLS:
        schema = tools[name].output_schema
        assert schema is not None
        marked[name] = sorted(
            f"{model}.{prop}"
            for model, body in schema["$defs"].items()
            for prop, spec in body.get("properties", {}).items()
            if CLIENT_TEXT in spec.get("description", "")
        )
    assert marked == {
        "stuck_deals": [
            "ManagerCount.manager_name", "StuckDeal.client_name", "StuckDeal.deal_name",
            "StuckDeal.manager_name", "StuckDeal.stage",
        ],
        "missed_visits": [],
        "repeat_repairs": ["RepeatRepairClient.client_name"],
        "repair_then_deal": [
            "ManagerCount.manager_name", "RepairThenDeal.client_name",
            "RepairThenDeal.deal_name", "RepairThenDeal.manager_name",
        ],
    }  # fmt: skip


def test_each_description_names_its_default_and_what_it_does_not_answer(
    mcp_url: None,
) -> None:
    async def listing() -> dict[str, str]:
        async with Client(build_server(DEMO)) as c:
            return {t.name: t.description or "" for t in (await c.list_tools()).tools}

    said = asyncio.run(listing())
    defaults = {
        "stuck_deals": "(14 by default)",
        "missed_visits": "`weeks_ago` is 0 by default",
        "repeat_repairs": "(3 by default) in the `days` days (365 by default)",
        "repair_then_deal": "`quarters_ago` is 0, the default",
    }
    for name, text in defaults.items():
        assert text in " ".join(said[name].split()), name
        first = " ".join(said[name].split("\n\n")[0].split())  # the paragraph shown alone
        assert "Does not answer" in first, name


# --- stuck_deals: the hand-built world -------------------------------------------------------------


def listed(answer: dict[str, Any]) -> list[str]:
    return [r["deal_id"] for r in answer["deals"]]


def test_stuck_deals_default(edge: tuple[World, Edge]) -> None:
    world, e = edge
    a = world.ask("stuck_deals")
    assert a["data_as_of"] == AS and a["warning"] is None
    rows = [
        (r["deal_id"], r["manager_id"], r["manager_name"], r["client_name"], r["phone_last_four"],
         r["inspected_at"], r["days_since_inspection"], r["stage"], r["total"])
        for r in a["deals"]
    ]  # fmt: skip
    assert rows == [
        (e.autumn, "1001", "Anna Hill", "Autumn Clock", "0019", kyiv(2026, 10, 20, 10), 86, "Inspection", 11),
        (e.no_owner, "1999", None, "No Owner", "0081", ago(45), 45, "Inspection", 11),
        (e.shifter, "1001", "Anna Hill", "New Name", "0085", ago(40), 40, "Inspection", 11),
        (e.solo, "1002", "Boris Stone", "Solo Old", "0009", ago(33), 33, "Inspection", 11),
        (e.late, "1001", "Anna Hill", "Late Deal", "0018", ago(30), 30, "Estimate", 11),
        (e.pair_repair_only, "1001", "Anna Hill", "Inspected Pair", "0083", ago(30), 30, "Inspection", 11),
        (e.maybe, "1001", "Anna Hill", "Maybe Later", "0091", ago(30), 30, "Inspection", 11),
        (e.twins, "1001", "Anna Hill", "Twin Older", "0008", ago(25), 25, "Estimate", 11),
        (e.old_missed, "1001", "Anna Hill", "Old Then Missed", "0004", ago(20), 20, "Inspection", 11),
        (e.maybe_earlier, "1001", "Anna Hill", "Maybe Earlier", "0092", ago(20), 20, "Inspection", 11),
        (e.minute, "1002", "Boris Stone", "Minute Over", "0002", ago(14, 1), 14, "Estimate", 11),
    ]  # fmt: skip
    # a deal with no owner among the managers is a row; its owner is named by id only
    assert [(m["manager_id"], m["manager_name"], m["stuck_deals"]) for m in a["per_manager"]] == [
        ("1001", "Anna Hill", 8),
        ("1002", "Boris Stone", 2),
        ("1999", None, 1),
    ]
    # not listed: exactly 14 days, a recent last inspection, a pair with one recent, a shared
    # phone, other stages, a client with no done inspection, a spring inspection after data_as_of
    for name in ("exact", "recent", "pair_recent", "ambiguous", "hidden", "spring"):
        assert getattr(e, name) not in [r[0] for r in rows], name


def test_stuck_deals_exactly_at_a_threshold_is_not_over_it(edge: tuple[World, Edge]) -> None:
    world, e = edge
    first = [e.autumn, e.no_owner, e.shifter]
    assert listed(world.ask("stuck_deals", days=33)) == first  # 33 days exactly: not over
    assert listed(world.ask("stuck_deals", days=32)) == [*first, e.solo]
    assert listed(world.ask("stuck_deals", days=20)) == [
        *first, e.solo, e.late, e.pair_repair_only, e.maybe, e.twins,
    ]  # fmt: skip
    assert e.old_missed in listed(world.ask("stuck_deals", days=19))
    a = world.ask("stuck_deals", days=1)
    assert {e.exact, e.recent, e.hidden} <= set(listed(a))
    assert a["days"] == 1


def test_a_deal_with_several_contacts_is_one_deal_by_its_latest_inspection(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    a = world.ask("stuck_deals", days=1)
    ids = listed(a)
    assert ids.count(e.twins) == ids.count(e.solo) == ids.count(e.pair_recent) == 1
    by = {r["deal_id"]: r for r in a["deals"]}
    assert by[e.twins]["client_name"] == "Twin Older"  # the later of 40 and 25 days
    assert by[e.pair_recent]["client_name"] == "Pair Recent"  # 3 days: a recent one keeps it
    assert by[e.pair_recent]["days_since_inspection"] == 3
    assert by[e.solo]["client_name"] == "Solo Old"  # the other contact has no visit at all
    stuck = listed(world.ask("stuck_deals", days=10))
    assert e.pair_recent not in stuck and e.twins in stuck  # 3 days is not over 10
    # a contact that only had a repair does not stand for the deal, and does not remove it
    assert (by[e.pair_repair_only]["client_name"], by[e.pair_repair_only]["days_since_inspection"]) == (
        "Inspected Pair", 30,
    )  # fmt: skip


def test_a_visit_that_may_be_a_later_inspection_of_the_deals_client_is_shown(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    a = world.ask("stuck_deals")
    by = {r["deal_id"]: r for r in a["deals"]}
    # the e-mail of "Maybe Later" is shared by two contacts: its done inspection 3 days ago may be
    # the same client's, so the deal may not be stuck; the inspection 60 days ago, the repair,
    # the one not done and the one after the data time say nothing
    assert by[e.maybe]["inspected_at"] == ago(30)
    assert by[e.maybe]["possible_later_inspection_at"] == ago(3)
    # "Maybe Earlier": its ambiguous inspection is older than the sure one: nothing to tell
    assert [r["possible_later_inspection_at"] for r in a["deals"] if r["deal_id"] != e.maybe] == [
        None
    ] * 10
    # a deal all of whose contacts are such candidates is not listed
    assert e.only_candidates not in by
    # when the visits are known only up to 5 days before, the older one, of the second contact
    with world.data_time(visits=AS - timedelta(days=5)):
        early = {r["deal_id"]: r for r in world.ask("stuck_deals")["deals"]}
    assert early[e.maybe]["possible_later_inspection_at"] == ago(10)


def test_the_two_sources_have_different_data_times(edge: tuple[World, Edge]) -> None:
    world, e = edge
    early = AS - timedelta(days=5)  # Saturday 9 January noon: the earlier of the two
    for kind in ({"visits": early}, {"deals": early, "contacts": early}):
        with world.data_time(**kind):
            a = world.ask("stuck_deals")
        assert a["data_as_of"] == early
        by = {r["deal_id"]: r for r in a["deals"]}
        assert listed(a) == [
            e.autumn, e.no_owner, e.shifter, e.solo, e.pair_recent, e.hidden,
            e.pair_repair_only, e.maybe, e.twins, e.old_missed, e.maybe_earlier,
        ]  # fmt: skip
        # a visit 3 days before the usual data time is after this one: not seen
        assert by[e.hidden]["days_since_inspection"] == 25
        assert by[e.pair_recent]["client_name"] == "Pair Old"
        assert e.late not in by  # its deal was created after this data time
        assert e.minute not in by  # 9 days only


def test_the_clock_of_a_day_is_the_wall_clock_across_a_daylight_saving_change(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    # autumn: 20 October 10:00 to 3 November 10:00 is 14 days on the wall clock, 14 days and an
    # hour in UTC (the clocks went back on 25 October)
    with world.data_time(kyiv(2026, 11, 3, 10, 0)):
        assert listed(world.ask("stuck_deals")) == []
        a = world.ask("stuck_deals", days=13)
    assert [(r["deal_id"], r["days_since_inspection"]) for r in a["deals"]] == [(e.autumn, 14)]
    # spring: 22 March 10:00 to 5 April 10:30 is 14 days and half an hour on the wall clock, 13
    # days and a half hour in UTC (the clocks went forward on 28 March)
    with world.data_time(kyiv(2027, 4, 5, 10, 30)):
        a = world.ask("stuck_deals")
        later = world.ask("stuck_deals", days=15)
    assert (e.spring, 14) in [(r["deal_id"], r["days_since_inspection"]) for r in a["deals"]]
    assert e.spring not in listed(later)


# --- missed_visits ------------------------------------------------------------------------------------


def one(world: World, **args: int) -> dict[str, Any]:
    (row,) = world.ask("missed_visits", **args)["weeks"]
    return row  # type: ignore[no-any-return]


def test_missed_visits_this_week(edge: tuple[World, Edge]) -> None:
    world, e = edge
    row = one(world)
    assert (row["week_starts_at"], row["week_ends_at"]) == (kyiv(2027, 1, 11), kyiv(2027, 1, 18))
    assert row["total_visits"] == 7
    assert row["total_visit_ids"] == [
        e.m_monday, e.m_late_open, e.m_closed, e.m_walk_in, e.m_pair, e.m_cancelled_later,
        e.m_sunday,
    ]  # fmt: skip
    assert row["with_open_deal"] == 3  # a closed deal and a visit with no contact are not
    assert row["with_open_deal_visit_ids"] == [e.m_monday, e.m_late_open, e.m_sunday]
    assert row["ambiguous"] == 1  # two contacts with open deals: still not "has an open deal"
    assert row["ambiguous_visit_ids"] == [e.m_pair]


def test_the_week_runs_from_monday_00_00_to_sunday_24_00_on_kyivs_clock(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    assert {e.m_monday, e.m_sunday} <= set(one(world)["total_visit_ids"])
    before = one(world, weeks_ago=1)  # Sunday 23:59 is the week before, Monday 00:00 starts it
    assert before["total_visit_ids"] == [e.m_week_start, e.m_week_before]
    assert e.m_week_before not in one(world)["total_visit_ids"]
    assert one(world, weeks_ago=2)["total_visit_ids"] == [e.m_two_back]
    assert (before["week_starts_at"], before["week_ends_at"]) == (
        kyiv(2027, 1, 4),
        kyiv(2027, 1, 11),
    )


@pytest.mark.parametrize(
    ("as_of", "first", "last", "after", "starts", "ends"),
    [
        # the clocks go back on Sunday 25 October 2026: the week has 169 hours
        (kyiv(2026, 10, 28, 12), "fall_first", "fall_last", "fall_next",
         datetime(2026, 10, 18, 21, tzinfo=UTC), datetime(2026, 10, 25, 22, tzinfo=UTC)),
        # the clocks go forward on Sunday 28 March 2027: the week has 167 hours
        (kyiv(2027, 3, 31, 12), "spring_first", "spring_last", "spring_next",
         datetime(2027, 3, 21, 22, tzinfo=UTC), datetime(2027, 3, 28, 21, tzinfo=UTC)),
    ],
    ids=["fall", "spring"],
)  # fmt: skip
def test_a_week_with_a_clock_change_runs_from_monday_to_sunday_all_the_same(
    edge: tuple[World, Edge], as_of: datetime, first: str, last: str, after: str,
    starts: datetime, ends: datetime,
) -> None:  # fmt: skip
    world, e = edge
    with world.data_time(as_of):
        row = one(world, weeks_ago=1)
        this = one(world)
    assert row["total_visit_ids"] == [getattr(e, first), getattr(e, last)]
    assert (row["week_starts_at"], row["week_ends_at"]) == (starts, ends)
    assert this["total_visit_ids"] == [getattr(e, after)]


def test_the_week_ends_on_sunday_not_at_the_data_time(edge: tuple[World, Edge]) -> None:
    world, e = edge
    with world.data_time(kyiv(2027, 1, 20, 12)):  # the next week
        row = one(world, weeks_ago=1)
        empty = one(world)
    # seven as before, and the missed visit of the 15th, which has happened by now
    assert row["total_visits"] == 8 and row["total_visit_ids"][-1] == e.m_sunday
    assert row["total_visit_ids"][:2] == [e.m_monday, e.m_late_open]
    assert (empty["total_visits"], empty["total_visit_ids"]) == (0, [])  # the week of 18 January


def test_the_week_is_the_one_of_the_data_time_by_kyivs_date_not_utcs(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    # Monday 18 January 01:00 in Kyiv is still Sunday the 17th, 23:00, in UTC
    with world.data_time(kyiv(2027, 1, 18, 1, 0)):
        row = one(world)
    assert (row["week_starts_at"], row["week_ends_at"]) == (kyiv(2027, 1, 18), kyiv(2027, 1, 25))


def test_a_visit_after_the_data_time_is_not_missed_yet_but_a_cancelled_one_counts(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    with world.data_time(kyiv(2027, 1, 11, 12)):  # Monday noon
        row = one(world)
    # the missed visits of Tuesday 12 are after it; the cancelled ones of 13, 15 and 17 are not
    assert row["total_visit_ids"] == [
        e.m_monday, e.m_late_open, e.m_pair, e.m_cancelled_later, e.m_sunday,
    ]  # fmt: skip
    # the deal of "Late Open" was created on the 13th: after this data time, so not yet a deal
    assert row["with_open_deal_visit_ids"] == [e.m_monday, e.m_sunday]
    assert row["ambiguous_visit_ids"] == [e.m_pair]


def test_two_sources_with_different_data_times_use_the_earlier_one(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    as_of = kyiv(2027, 1, 11, 12)
    for kind in ({"visits": as_of}, {"deals": as_of}, {"contacts": as_of}):
        with world.data_time(**kind):
            a = world.ask("missed_visits")
        assert a["data_as_of"] == as_of
        assert a["weeks"][0]["total_visit_ids"][:2] == [e.m_monday, e.m_late_open]
        assert e.m_closed not in a["weeks"][0]["total_visit_ids"]


def test_a_list_of_visit_ids_stops_at_twenty_and_the_count_does_not(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    row = one(world, weeks_ago=10)  # the week of Monday 2 November 2026
    assert row["total_visits"] == 25 and row["with_open_deal"] == 22
    assert row["total_visit_ids"] == (e.many_keyless + e.many_open)[:20]
    assert row["with_open_deal_visit_ids"] == e.many_open[:20]
    assert row["ambiguous"] == 0 and row["ambiguous_visit_ids"] == []


def test_the_visits_of_no_contact_and_of_ambiguous_ones_are_told_apart(
    edge: tuple[World, Edge],
) -> None:
    world, e = edge
    row = one(world)
    assert (row["no_contact"], row["no_contact_visit_ids"]) == (
        2,
        [e.m_walk_in, e.m_cancelled_later],
    )
    assert row["ambiguous_candidate_ids"] == ["124", "224"]  # distinct, whichever visit
    assert row["ambiguous"] == 1 and row["ambiguous_visit_ids"] == [e.m_pair]
    # twenty-two contacts share one phone: two visits, twenty candidates named
    crowd = one(world, weeks_ago=5)
    assert crowd["ambiguous_visit_ids"] == e.crowd
    assert crowd["ambiguous_candidate_ids"] == [str(400 + i) for i in range(20)]
    assert (crowd["no_contact"], crowd["no_contact_visit_ids"]) == (1, [e.nobody])
    # one contact, no open deal: every visit is in exactly one of the four counts
    for w in (row, crowd):
        parts = ("with_open_deal", "no_open_deal", "ambiguous", "no_contact")
        assert sum(w[p] for p in parts) == w["total_visits"]
        assert sorted(v for p in parts for v in w[f"{p}_visit_ids"]) == sorted(w["total_visit_ids"])
        assert w["cannot_tell"] == w["ambiguous"] + w["no_contact"]
        assert w["all_other_visits"] == w["total_visits"] - w["with_open_deal"]
    assert row["no_open_deal"] > 0 and row["with_open_deal"] > 0
    strangers = one(world, weeks_ago=9)
    assert strangers["no_contact"] == 21 and strangers["no_contact_visit_ids"] == e.strangers[:20]


# --- repeat_repairs ---------------------------------------------------------------------------------


def names(a: dict[str, Any]) -> list[str]:
    return [r["client_name"] for r in a["clients"]]


def test_repeat_repairs_default(edge: tuple[World, Edge]) -> None:
    world, _ = edge
    a = world.ask("repeat_repairs")
    assert (a["times"], a["days"]) == (3, 365)
    rows = {r["client_name"]: r for r in a["clients"]}
    # `total` counts the clients that are not ambiguous, `ambiguous_total` the others
    assert {r["total"] for r in a["clients"]} == {8}
    assert {r["ambiguous_total"] for r in a["clients"]} == {3}
    assert [(n, rows[n]["repairs"], rows[n]["match"]) for n in names(a)] == [
        ("Four Repairs", 4, "unambiguous"), ("Recent Pair", 3, "unambiguous"),
        ("New Repairer", 3, "unambiguous"), ("Phone Mismatch", 3, "none"),
        ("Mixed Visits", 3, "unambiguous"), ("Email Only", 3, "unambiguous"),
        ("Exact Limit", 3, "unambiguous"), ("No Contact", 3, "none"),
        # after all the others, though one has more repairs than any of them
        ("Twin Many", 5, "ambiguous"), ("Twin Repairs", 3, "ambiguous"),
        ("Twin With Deal", 3, "ambiguous"),
    ]  # fmt: skip
    assert rows["Four Repairs"]["last_repair_at"] == ago(5)
    assert [r["phone_last_four"] for r in a["clients"]] == [
        "0040",
        "0041",
        "0086",
        "0097",
        "0038",
        None,
        "0031",
        "0035",
        "0088",
        "0036",
        "0037",
    ]  # an e-mail only has none; the client of two names has the newest name, the older phone
    assert rows["New Repairer"]["last_repair_at"] == ago(5)
    assert rows["Exact Limit"]["last_repair_at"] == ago(10)
    assert rows["Mixed Visits"]["last_repair_at"] == ago(8)  # not the ones after the data time
    assert len(rows["Mixed Visits"]["repair_visit_ids"]) == 3  # nor the missed or cancelled ones
    # the candidates of an ambiguous client, and which of them has a deal; a sure client has none
    assert [(r["candidate_contact_ids"], r["candidates_with_deal"]) for r in a["clients"]] == (
        [([], [])] * 8 + [(["188", "288"], []), (["136", "236"], []), (["137", "237"], ["237"])]
    )
    # a sure client whose contact's e-mail another contact has: that one may hold the deal
    assert {
        n: r["duplicate_contact_ids"] for n, r in rows.items() if r["duplicate_contact_ids"]
    } == {"Four Repairs": ["240"]}
    assert rows["Twin Repairs"]["repairs"] == len(rows["Twin Repairs"]["repair_visit_ids"]) == 3
    # not listed: a closed deal, an open deal, and a repair that came after the data time
    for name in ("Closed Deal Repairs", "Late Deal Repairs"):
        assert name not in rows, name


def test_a_client_that_a_phone_nobody_has_gives_is_listed_though_its_e_mail_has_a_deal(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    row = next(
        r for r in world.ask("repeat_repairs")["clients"] if r["client_name"] == "Phone Mismatch"
    )
    # the e-mail of the visits belongs to a contact with a deal, but a phone that gives a key is
    # looked up alone: the match is none, and the description says no deal could be found
    assert (row["match"], row["repairs"], row["phone_last_four"]) == ("none", 3, "0097")


def test_a_repair_exactly_at_the_limit_counts_and_one_minute_older_does_not(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    assert "Exact Limit" in names(world.ask("repeat_repairs"))  # exactly 365 days before
    assert "Minute Old" not in names(world.ask("repeat_repairs"))  # 365 days and a minute
    assert names(world.ask("repeat_repairs", days=366)) == [
        "Four Repairs", "Recent Pair", "New Repairer", "Phone Mismatch", "Mixed Visits",
        "Email Only", "Exact Limit", "Minute Old", "No Contact", "Twin Many", "Twin Repairs",
        "Twin With Deal",
    ]  # fmt: skip
    assert "Exact Limit" not in names(world.ask("repeat_repairs", days=364))


def test_repeat_repairs_with_other_parameters(edge: tuple[World, Edge]) -> None:
    world, _ = edge
    a = world.ask("repeat_repairs", times=2, days=30)
    assert (a["times"], a["days"]) == (2, 30)
    # "Limit Pair" has a repair exactly 30 days before; "Just Out Pair" one a minute older
    assert [(r["client_name"], r["repairs"]) for r in a["clients"]] == [
        ("Recent Pair", 2), ("Limit Pair", 2), ("Four Repairs", 2), ("New Repairer", 2),
    ]  # fmt: skip
    four = world.ask("repeat_repairs", times=4)
    assert names(four) == ["Four Repairs", "Twin Many"]  # the ambiguous one after the sure one
    assert (four["clients"][0]["total"], four["clients"][0]["ambiguous_total"]) == (1, 1)
    five = world.ask("repeat_repairs", times=5)
    assert names(five) == ["Twin Many"] and five["clients"][0]["total"] == 0
    assert names(world.ask("repeat_repairs", times=6)) == []


def test_a_deal_created_after_the_data_time_is_not_a_deal_yet(edge: tuple[World, Edge]) -> None:
    world, _ = edge
    assert "Late Deal Repairs" not in names(world.ask("repeat_repairs"))
    with world.data_time(deals=AS - timedelta(days=3)):
        a = world.ask("repeat_repairs")
    row = next(r for r in a["clients"] if r["client_name"] == "Late Deal Repairs")
    assert (row["repairs"], row["last_repair_at"]) == (3, ago(11))


def test_the_window_of_days_is_on_the_wall_clock_across_a_clock_change(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    with world.data_time(kyiv(2026, 11, 3, 10, 0)):
        a = world.ask("repeat_repairs", times=2, days=14)
    # 20 October 10:00 is exactly 14 days before on the wall clock (14 days and an hour in UTC)
    assert [(r["client_name"], r["repairs"]) for r in a["clients"]] == [("Fall Window", 2)]


# --- repair_then_deal -------------------------------------------------------------------------------


def row_of(a: dict[str, Any]) -> list[tuple[Any, ...]]:
    return [
        (r["deal_id"], r["client_name"], r["manager_id"], r["first_repair_at"],
         r["deal_created_at"], r["match"])
        for r in a["deals"]
    ]  # fmt: skip


def test_repair_then_deal_this_quarter(edge: tuple[World, Edge]) -> None:
    world, e = edge
    a = world.ask("repair_then_deal")
    assert a["quarters_ago"] == 0
    assert row_of(a) == [
        (e.q_next, "Next Quarter", "1001", kyiv(2026, 12, 2, 10), kyiv(2027, 1, 1), "unambiguous"),
        (e.closed_first, "Closed First", "1002", kyiv(2027, 1, 2, 15), kyiv(2027, 1, 3, 15), "unambiguous"),
        (e.after_missed, "After Missed", "1002", kyiv(2027, 1, 3, 10), kyiv(2027, 1, 4, 10), "unambiguous"),
        (e.minute_after, "Minute After", "1001", kyiv(2027, 1, 5, 10), kyiv(2027, 1, 5, 10, 1), "unambiguous"),
        (e.shared, "Shared Earlier", "1002", kyiv(2027, 1, 2, 10), kyiv(2027, 1, 5, 12), "unambiguous"),
        (e.orphan, "Orphan Owner", "1999", kyiv(2027, 1, 2, 11), kyiv(2027, 1, 6, 11), "unambiguous"),
        (e.shifted, "New First", "1001", kyiv(2027, 1, 2, 12), kyiv(2027, 1, 6, 12), "unambiguous"),
        (e.earlier, "Earlier Unknown", "1001", kyiv(2027, 1, 2, 14), kyiv(2027, 1, 9, 14), "unambiguous"),
        (e.earlier_later, "Earlier Later", "1001", kyiv(2027, 1, 2, 15), kyiv(2027, 1, 9, 15), "unambiguous"),
        (e.deal_soon, "Deal Soon", "1001", kyiv(2027, 1, 1, 10), kyiv(2027, 1, 10, 10), "unambiguous"),
        (None, "Ambiguous Repair", None, kyiv(2027, 1, 2, 9), None, "ambiguous"),
        (None, "Candidate Fits", None, kyiv(2027, 1, 3, 13), None, "ambiguous"),
    ]  # fmt: skip
    # `total` counts the rows that are not ambiguous, `ambiguous_total` the others
    assert {r["total"] for r in a["deals"]} == {10}
    assert {r["ambiguous_total"] for r in a["deals"]} == {2}
    # the last four digits of the phone as the client's newest visit with one wrote it
    assert [r["phone_last_four"] for r in a["deals"]] == [
        "0061",
        "0070",
        "0054",
        "0051",
        "0056",
        "0082",
        "0087",
        "0094",
        "0096",
        "0068",
        "0063",
        "0090",
    ]
    # a deal with no owner among the managers is a row, owner named by id only
    orphan = next(r for r in a["deals"] if r["deal_id"] == e.orphan)
    assert (orphan["manager_id"], orphan["manager_name"]) == ("1999", None)
    assert [r["candidate_contact_ids"] for r in a["deals"]] == [[]] * 10 + [
        ["163", "263"], ["190", "290"],
    ]  # fmt: skip
    assert all(r["deal_name"] is None for r in a["deals"] if r["match"] == "ambiguous")
    # the deals are counted per manager; the ambiguous clients have none, and are apart
    assert [
        (m["match"], m["manager_id"], m["manager_name"], m["deals"]) for m in a["per_manager"]
    ] == [
        ("unambiguous", "1001", "Anna Hill", 6),
        ("unambiguous", "1002", "Boris Stone", 3),
        ("ambiguous", None, None, 2),
        ("unambiguous", "1999", None, 1),
    ]
    # not listed: a same-moment deal, a first visit that was an inspection, a first deal before
    # the repair, no deal, no visit that is done, a missed visit first, tied visits, and the
    # ambiguous client whose candidates' first deals both came before the repair
    got = [r["client_name"] for r in a["deals"]]
    for name in ("Same Moment", "Inspection First", "Deal First", "No Deal", "Walk In Repair",
                 "Tied Visits", "Ambiguous Inspection", "Candidate Misses"):  # fmt: skip
        assert name not in got, name


def test_an_ambiguous_client_is_a_row_when_the_first_deal_of_one_candidate_fits(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    rows = {r["client_name"]: r for r in world.ask("repair_then_deal")["deals"]}
    # "Candidate Fits": one candidate's first deal is before the repair, the other's is after it
    assert rows["Candidate Fits"]["match"] == "ambiguous"
    # "Candidate Misses": both candidates' first deals are before it: no row
    assert "Candidate Misses" not in rows
    # the deal that fits is not named: which candidate the client is, is not known
    assert (rows["Candidate Fits"]["deal_id"], rows["Candidate Fits"]["deal_created_at"]) == (
        None,
        None,
    )


def test_a_visit_that_may_be_the_clients_and_came_first_is_shown(edge: tuple[World, Edge]) -> None:
    world, _ = edge
    rows = {r["client_name"]: r for r in world.ask("repair_then_deal")["deals"]}
    # the e-mail of "Earlier Unknown" is shared by two contacts: its done inspections of December
    # (the earlier of 5, 10 and 15 December that was done is the 10th) may be the same person's
    assert rows["Earlier Unknown"]["possible_earlier_visit_at"] == kyiv(2026, 12, 10, 9)
    assert [
        r["possible_earlier_visit_at"]
        for r in rows.values()
        if r["client_name"] != "Earlier Unknown"
    ] == [None] * 11


@pytest.mark.parametrize(
    ("quarters_ago", "expected"),
    [
        (
            0,
            [
                "7409",
                "7419",
                "7411",
                "7401",
                "7405",
                "7502",
                "7507",
                "7595",
                "7596",
                "7418",
                None,
                None,
            ],
        ),
        (1, ["7406", "7408"]),  # 1 October 00:00 to 31 December 23:59, by Kyiv's clock
        (2, ["7407"]),  # up to 30 September 23:59
        (3, []),
    ],
)
def test_the_quarter_runs_by_kyivs_calendar(
    edge: tuple[World, Edge], quarters_ago: int, expected: list[str | None]
) -> None:
    world, _ = edge
    a = world.ask("repair_then_deal", quarters_ago=quarters_ago)
    assert a["quarters_ago"] == quarters_ago
    assert [r["deal_id"] for r in a["deals"]] == expected
    sure = len([i for i in expected if i])
    assert [(r["total"], r["ambiguous_total"]) for r in a["deals"]] == [
        (sure, len(expected) - sure)
    ] * len(expected)


def test_the_quarter_is_the_one_of_the_data_time_by_kyivs_date_not_utcs(
    edge: tuple[World, Edge],
) -> None:
    world, _ = edge
    # 1 April 01:00 in Kyiv is still 31 March, 22:00, in UTC: the quarter before is the first one
    with world.data_time(kyiv(2027, 4, 1, 1, 0)):
        got = [r["deal_id"] for r in world.ask("repair_then_deal", quarters_ago=1)["deals"]]
    assert got == [
        "7409",
        "7419",
        "7411",
        "7401",
        "7405",
        "7502",
        "7507",
        "7595",
        "7596",
        "7418",
        None,
        None,
    ]


def test_a_deal_after_the_data_time_is_not_a_first_deal_yet(edge: tuple[World, Edge]) -> None:
    world, e = edge
    assert e.deal_soon in [r["deal_id"] for r in world.ask("repair_then_deal")["deals"]]
    with world.data_time(deals=kyiv(2027, 1, 8, 12)):
        a = world.ask("repair_then_deal")
    assert a["data_as_of"] == kyiv(2027, 1, 8, 12)
    assert [r["deal_id"] for r in a["deals"]] == [
        e.q_next, e.closed_first, e.after_missed, e.minute_after, e.shared, e.orphan, e.shifted,
        None, None,
    ]  # fmt: skip
    assert {(r["total"], r["ambiguous_total"]) for r in a["deals"]} == {(7, 2)}
    with world.data_time(visits=kyiv(2027, 1, 4, 12)):  # a repair after it has not happened
        got = [r["deal_id"] for r in world.ask("repair_then_deal")["deals"]]
    assert got == [e.q_next, e.closed_first, e.after_missed]


# --- the limit of 100 rows ---------------------------------------------------------------------------

BULK_AS = kyiv(2019, 6, 1, 12, 0)


def bulk_data() -> Data:
    """A hundred and five of everything, in 2019: deals waiting since February, whose clients'
    first done visit was a repair in January; missed visits in one March week; clients with one
    repair and no deal."""
    d = Data(BULK_AS)
    for k in range(1, 106):
        d.contact(str(1000 + k), f"Bulk {k}", k)
        made = kyiv(2019, 2, 1, 10, 0) + timedelta(minutes=k)
        d.deal(str(8000 + k), [str(1000 + k)], "inspection", "1001", made)
        who = by_phone(k, f"Bulk {k}")
        d.visit(who, kyiv(2019, 1, 10, 10, 0), "repair", "done")
        d.visit(who, kyiv(2019, 2, 10, 10, 0) + timedelta(minutes=k), "inspection", "done")
        d.visit(
            Who(f"Missed {k}"), kyiv(2019, 3, 5, 9, 0) + timedelta(minutes=k), "repair", "missed"
        )
        d.visit(
            Who(f"Repaired {k}"), kyiv(2019, 5, 10, 10, 0) + timedelta(minutes=k), "repair", "done"
        )
    for k in range(3):  # three ambiguous clients: a repair in January, a deal in February
        d.contact(str(2000 + k), f"Twin {k}", 300 + k)
        d.contact(str(2100 + k), f"Twin {k}", 300 + k)
        d.visit(by_phone(300 + k, f"Twin {k}"), kyiv(2019, 1, 10, 10, 0), "repair", "done")
        d.deal(str(8500 + k), [str(2000 + k)], "request", "1001", kyiv(2019, 2, 2, 10, 0))
    return d


@pytest.fixture(scope="module")
def bulk(mcp_url: None) -> Iterator[World]:
    data = bulk_data()
    yield from sync_world(data.company(), data.visits, BULK_AS)


def test_a_question_that_can_return_many_rows_cuts_at_100_and_says_so(bulk: World) -> None:
    a = bulk.ask("stuck_deals")
    assert len(a["deals"]) == 100 and {r["total"] for r in a["deals"]} == {105}
    assert sum(m["stuck_deals"] for m in a["per_manager"]) == 100  # per_manager counts the listed
    waits = [r["inspected_at"] for r in a["deals"]]
    assert waits == sorted(waits)  # the cut leaves out the newest waits
    b = bulk.ask("repair_then_deal", quarters_ago=1)
    # the ambiguous clients are dropped first: 105 sure ones are more than the list holds, and the
    # three ambiguous ones are counted all the same, apart from them
    assert len(b["deals"]) == 100 and {r["total"] for r in b["deals"]} == {105}
    assert {r["ambiguous_total"] for r in b["deals"]} == {3}
    assert {r["match"] for r in b["deals"]} == {"unambiguous"}
    c = bulk.ask("repeat_repairs", times=1)
    assert len(c["clients"]) == 100 and {r["total"] for r in c["clients"]} == {105}
    assert {r["ambiguous_total"] for r in c["clients"]} == {3}
    assert {r["match"] for r in c["clients"]} == {"none"}
    row = bulk.ask("missed_visits", weeks_ago=12)["weeks"][0]
    assert row["total_visits"] == 105 and len(row["total_visit_ids"]) == 20


# --- volume ---------------------------------------------------------------------------------------------

VOLUME_AS = datetime(2026, 12, 1, tzinfo=UTC)


@pytest.fixture(scope="module")
def volume(test_database: None) -> Iterator[Any]:
    """A database of its own with the stand-in `core` tables of a large company: 20,000 contacts,
    100,000 visits, 15,000 deals; match.sql and the questions' views built over them."""
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"
    bookings_db.create_database(MAINTENANCE_URL, name)
    conn = psycopg2.connect(bookings_db.database_url(MAINTENANCE_URL, name))
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA core; CREATE SCHEMA business; CREATE SCHEMA raw")
    cur.execute("CREATE TABLE core.people (person_id text, phone text, email text)")
    cur.execute(
        "CREATE TABLE raw.postgres_visits (id bigint, client_name text, phone text, email text,"
        " starts_at timestamptz, type text, status text, changed_at timestamptz)"
    )
    cur.execute(VISITS_SQL)
    cur.execute(
        "CREATE TABLE core.managers (manager_id text, first_name text, last_name text, email text)"
    )
    cur.execute(
        "CREATE TABLE core.deals (deal_id text, name text, stage text, stage_label text,"
        " is_open boolean, stage_group text, manager_id text, created_at timestamptz,"
        " last_changed_at timestamptz)"
    )
    cur.execute("CREATE TABLE core.deal_contacts (deal_id text, person_id text)")
    cur.execute(  # no arguments: a percent sign is written once
        "INSERT INTO core.people SELECT i::text,"
        " CASE WHEN i % 3 <> 0 THEN '+3800' || lpad(((i - (i % 53 = 0)::int) * 7)::text, 8, '0') END,"
        " CASE WHEN i % 3 <> 1 THEN 'p' || i || '@example.org' END FROM generate_series(1, 20000) i"
    )
    cur.execute(
        "INSERT INTO raw.postgres_visits SELECT v, 'Client ' || (v %% 24000),"
        " CASE WHEN v %% 10 < 6 THEN '00' || lpad((((v %% 24000) + 1) * 7)::text, 8, '0') || ' ' END,"
        " CASE WHEN v %% 10 IN (6, 7) THEN upper('p' || ((v %% 24000) + 1) || '@example.org') END,"
        " %s - make_interval(mins => (v * 7919) %% 1000000) + interval '9 days',"
        " (ARRAY['inspection', 'repair', 'installation'])[1 + v %% 3],"
        " (ARRAY['done', 'scheduled', 'done', 'missed', 'done', 'cancelled', 'done'])[1 + (v / 3) %% 7],"
        " %s FROM generate_series(1, 100000) v",
        (VOLUME_AS, VOLUME_AS),
    )
    cur.execute(
        "INSERT INTO core.deals SELECT i::text, 'Deal ' || i,"
        " (ARRAY['request', 'inspection', 'estimate', 'approved', 'done', 'declined'])[1 + i %% 6],"
        " 'Stage', i %% 6 < 4,"
        " CASE WHEN i %% 6 IN (1, 2) THEN 'after_inspection' END, (1001 + i %% 4)::text,"
        " %s - make_interval(mins => (i * 104729) %% 900000), %s FROM generate_series(1, 15000) i",
        (VOLUME_AS, VOLUME_AS),
    )
    cur.execute(
        "INSERT INTO core.deal_contacts SELECT i::text, ((i * 7) % 20000 + 1)::text"
        " FROM generate_series(1, 15000) i"
    )
    cur.execute(  # a deal with a second contact now and then
        "INSERT INTO core.deal_contacts SELECT i::text, ((i * 11 + 5) % 20000 + 1)::text"
        " FROM generate_series(1, 15000, 10) i"
    )
    cur.execute(
        "INSERT INTO core.managers SELECT (1000 + i)::text, 'Manager', i::text, NULL"
        " FROM generate_series(1, 4) i"
    )
    cur.execute(MATCH_SQL)
    found = question_files.load(DEMO, read_settings(DEMO))
    for q in found:
        if q.views:
            cur.execute(q.views)
    cur.execute("SET timezone = 'Europe/Kyiv'")
    cur.execute("SET jit = off")  # as the server's session
    cur.execute("ANALYZE")
    yield cur, {q.name: q for q in found}
    conn.close()
    drop = psycopg2.connect(MAINTENANCE_URL)
    drop.autocommit = True
    with drop.cursor() as dropping:
        dropping.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
        )
    drop.close()


@pytest.mark.parametrize("tool", TOOLS)
def test_each_question_answers_in_under_five_seconds_over_100000_visits(
    volume: Any, tool: str, capsys: pytest.CaptureFixture[str]
) -> None:
    cur, found = volume
    q = found[tool]
    args = {"as_of": VOLUME_AS} | {n: p.default for n, p in q.spec.parameters.items()}
    best, got = float("inf"), []
    for _ in range(2):
        started = time.perf_counter()
        cur.execute(q.select, args)
        got = cur.fetchall()
        best = min(best, time.perf_counter() - started)
    with capsys.disabled():
        print(
            f"{tool} over 20000 contacts and 100000 visits: {best * 1000:.0f} ms, {len(got)} rows"
        )
    assert got  # the data has an answer to every question
    assert best < 5.0  # the MCP statement timeout


def test_stuck_deals_names_the_stages_the_folder_calls_after_the_inspection() -> None:
    """The model read "a stage after the inspection" as more stages than the two there are."""
    config = tomllib.loads((DEMO / "seamjoin.toml").read_text())
    stages = config["hubspot"]["stage_groups"]["after_inspection"]
    question = tomllib.loads((DEMO / "questions" / "stuck_deals.toml").read_text())
    named = " or ".join(s.capitalize() for s in stages)
    assert f"in the stage {named}, and no other," in " ".join(question["description"].split())
