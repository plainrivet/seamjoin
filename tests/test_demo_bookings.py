"""The demo bookings database: the generator, its seeded answers, and the loader.

The seeded answers are checked against counts written here from the definitions of the questions.
They read the generated visits and the CRM contacts and deals of the same company; they do not use
the generator's own selection code, and they do not use SQL.
"""

import os
import re
import secrets
import subprocess
import sys
from collections import defaultdict
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import Any
from unittest import mock
from zoneinfo import ZoneInfo

import psycopg2  # type: ignore[import-untyped]
import pytest
from psycopg2 import sql
from test_demo_company import banned
from testdb import ADMIN_URL, MAINTENANCE_URL, SERVER_URL

from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import (
    CANARY_BOOKING_INJECTION,
    CANARY_BOOKING_PII_EMAIL,
    CANARY_BOOKING_PII_NAME,
    CANARY_BOOKING_PII_PHONE,
    VISIT_STATUSES,
    VISIT_TYPES,
    generate,
    quarter_bounds,
    to_json,
    week_bounds,
)
from seamjoin.demo.company import Company, Contact, Deal
from seamjoin.demo.company import generate as generate_company

NOW = datetime(2026, 12, 1, tzinfo=UTC)  # a Tuesday: Monday 30 November is already past
KYIV = ZoneInfo("Europe/Kyiv")
MINUTE = timedelta(minutes=1)
DAY = timedelta(days=1)
OPEN = ("request", "inspection", "estimate", "approved")
STUCK_DAYS = 14
REPEAT_DAYS = 365
# Seeds for which the CRM data seats every role (no unseated role): the first deal of the quarter
# is scarce, and the contact of the archived deal must have no other deal.
SEEDS = [5, 11, 14, 16, 19]
SOURCE = Path(__file__).parent.parent / "src" / "seamjoin" / "demo" / "bookings.py"

Visit = dict[str, Any]


@pytest.fixture(scope="module", params=SEEDS)
def world(request: pytest.FixtureRequest) -> tuple[Company, dict[str, Any]]:
    return generate_company(request.param, NOW), generate(request.param, NOW)


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text)


# --- the key rule and the definitions, written again here from the specification ----------------


def key(phone: str | None, email: str | None) -> str | None:
    digits = re.sub(r"\D", "", phone or "")
    if digits:
        return "tel+" + (digits if digits.startswith("380") else "380" + digits[1:])
    if email and email.strip():
        return "mail:" + email.strip().lower()
    return None


def kyiv_days_before(now: datetime, days: int) -> datetime:
    """Days are wall-clock days in Kyiv."""
    return (now.astimezone(KYIV) - timedelta(days=days)).astimezone(UTC)


def contact_keys(c: Contact) -> list[str]:
    """A contact is found by its phone and by its e-mail; a visit has one key: phone, else e-mail."""
    return [k for k in (key(c.phone, None), key(None, c.email)) if k]


def contacts_by_key(company: Company) -> dict[str, list[Contact]]:
    found: dict[str, list[Contact]] = defaultdict(list)
    for c in company.contacts:
        for k in contact_keys(c):
            found[k].append(c)
    return found


def live_deals(company: Company, contact_id: str) -> list[Deal]:
    deals = [d for d in company.deals if d.contact_id == contact_id and not d.archived]
    return sorted(deals, key=lambda d: d.created_at)


def clients(visits: list[Visit]) -> list[list[Visit]]:
    """People of the bookings app: visits with one key are one person; no key, one person a visit."""
    groups: dict[str, list[Visit]] = defaultdict(list)
    alone: list[list[Visit]] = []
    for v in visits:
        k = key(v["phone"], v["email"])
        if k is None:
            alone.append([v])
        else:
            groups[k].append(v)
    return [*groups.values(), *alone]


def ref(client: list[Visit]) -> int:
    return min(v["id"] for v in client)


def client_key(client: list[Visit]) -> str | None:
    return key(client[0]["phone"], client[0]["email"])


def week(now: datetime) -> tuple[datetime, datetime]:
    today = now.astimezone(KYIV).date()
    monday = today - timedelta(days=today.weekday())
    return (
        datetime.combine(monday, time(), KYIV),
        datetime.combine(monday + timedelta(days=7), time(), KYIV),
    )


def quarter(now: datetime) -> tuple[datetime, datetime]:
    local = now.astimezone(KYIV)
    first = 3 * ((local.month - 1) // 3) + 1
    after = datetime(local.year + (first == 10), (first + 3 - 1) % 12 + 1, 1, tzinfo=KYIV)
    return datetime(local.year, first, 1, tzinfo=KYIV), after


def last_done(client: list[Visit], kind: str) -> datetime | None:
    starts = [v["starts_at"] for v in client if v["type"] == kind and v["status"] == "done"]
    return max(starts) if starts else None


def by_client_key(visits: list[Visit]) -> dict[str | None, list[Visit]]:
    return {client_key(c): c for c in clients(visits) if client_key(c)}


def last_inspections(company: Company, visits: list[Visit]) -> dict[str, datetime]:
    """Open deals after the inspection, whose contact is matched to a client who has a done
    inspection: deal id -> start of that client's last done inspection."""
    people, owners = by_client_key(visits), contacts_by_key(company)
    found = {}
    for d in company.deals:
        contact = next(c for c in company.contacts if c.id == d.contact_id)
        if d.archived or d.stage not in ("inspection", "estimate"):
            continue
        mine = [k for k in contact_keys(contact) if len(owners[k]) == 1 and k in people]
        if last := last_done([v for k in mine for v in people[k]], "inspection"):
            found[d.id] = last
    return found


def stuck_ids(lasts: dict[str, datetime], now: datetime = NOW) -> list[str]:
    limit = kyiv_days_before(now, STUCK_DAYS)
    return sorted(deal for deal, last in lasts.items() if last < limit)


def count_missed(company: Company, visits: list[Visit], now: datetime = NOW) -> dict[str, Any]:
    ws, we = week(now)
    owners = contacts_by_key(company)
    hit = [
        v for v in visits if v["status"] in ("missed", "cancelled") and ws <= v["starts_at"] < we
    ]
    with_open = ambiguous = 0
    for v in hit:
        k = key(v["phone"], v["email"])
        found = owners.get(k, []) if k else []
        ambiguous += len(found) > 1
        with_open += len(found) == 1 and any(
            d.stage in OPEN for d in live_deals(company, found[0].id)
        )
    return {
        "total": len(hit),
        "with_open_deal": with_open,
        "ambiguous": ambiguous,
        "visit_ids": sorted(v["id"] for v in hit),
    }


def repair_clients(
    company: Company, visits: list[Visit], times: int = 3, now: datetime = NOW
) -> dict[str, list[int]]:
    """Clients with `times` done repairs in the window and no deal, and the near-misses."""
    owners = contacts_by_key(company)
    window_start = kyiv_days_before(now, REPEAT_DAYS)
    found: dict[str, list[int]] = defaultdict(list)
    for client in clients(visits):
        k = client_key(client)
        done = [v["starts_at"] for v in client if v["type"] == "repair" and v["status"] == "done"]
        inside = [s for s in done if window_start <= s <= now]
        candidates = owners.get(k, []) if k else []
        deals = [d for c in candidates for d in live_deals(company, c.id)]
        if len(inside) >= times:
            if not candidates:
                found["unmatched"].append(ref(client))
            elif deals:
                found[
                    "closed_deals" if all(d.stage not in OPEN for d in deals) else "deals"
                ].append(ref(client))
            else:
                found["matched" if len(candidates) == 1 else "ambiguous"].append(ref(client))
        elif len(inside) == times - 1 and not deals:
            found["outside" if len(done) >= times else "two"].append(ref(client))
    return {name: sorted(refs) for name, refs in found.items()}


def count_repair_first(
    company: Company, visits: list[Visit], now: datetime = NOW
) -> dict[str, Any]:
    qs, qe = quarter(now)
    owners = contacts_by_key(company)
    found: dict[str, Any] = defaultdict(list)
    found["managers"] = defaultdict(int)
    for client in clients(visits):
        k = client_key(client)
        if k is None or len(owners.get(k, [])) != 1:
            continue
        deals = live_deals(company, owners[k][0].id)
        done = sorted((v for v in client if v["status"] == "done"), key=lambda v: v["starts_at"])
        if not deals or not done:
            continue
        first, deal = done[0], deals[0]
        if first["type"] == "repair" and first["starts_at"] < deal.created_at:
            if qs <= deal.created_at < qe:
                found["refs"].append(ref(client))
                found["deals"].append(deal.id)
                found["managers"][deal.manager_id] += 1
            else:
                found["other_quarter"].append(ref(client))
        elif first["type"] == "repair":
            found["deal_first"].append(ref(client))
        elif any(v["type"] == "repair" for v in done) and qs <= deal.created_at < qe:
            found["inspection_first"].append(ref(client))
    return found


# --- determinism and form -------------------------------------------------------------------------


def test_same_seed_is_byte_identical_and_other_seed_differs() -> None:
    assert to_json(generate(1, NOW)) == to_json(generate(1, NOW))
    assert to_json(generate(1, NOW)) != to_json(generate(2, NOW))


def test_independent_of_hash_seed() -> None:
    code = (
        "from datetime import UTC, datetime;"
        "from seamjoin.demo.bookings import generate, to_json;"
        "print(to_json(generate(1, datetime(2026, 12, 1, tzinfo=UTC))), end='')"
    )
    outputs = [
        subprocess.run(
            [sys.executable, "-c", code],
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for hash_seed in ("0", "12345")
    ]
    assert outputs[0] == outputs[1] == to_json(generate(1, NOW))


def test_generator_has_no_classes_and_no_global() -> None:
    lines = SOURCE.read_text().splitlines()
    assert not [ln for ln in lines if ln.startswith("class ")]
    assert not [ln for ln in lines if re.match(r"\s*global\s", ln)]


# --- the bounds: hand-written UTC instants --------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "starts", "ends"),
    [
        ("2026-12-01T00:00:00+00:00", "2026-11-29T22:00:00+00:00", "2026-12-06T22:00:00+00:00"),
        # the clocks go back at 03:00 on Sunday 25 October 2026: that week has 169 hours
        ("2026-10-25T12:00:00+00:00", "2026-10-18T21:00:00+00:00", "2026-10-25T22:00:00+00:00"),
        # the clocks go forward on Sunday 28 March 2027: that week has 167 hours
        ("2027-03-28T12:00:00+00:00", "2027-03-21T22:00:00+00:00", "2027-03-28T21:00:00+00:00"),
    ],
)
def test_week_bounds(now: str, starts: str, ends: str) -> None:
    assert week_bounds(utc(now)) == (utc(starts), utc(ends))
    assert week(utc(now)) == (utc(starts), utc(ends))  # the test's own computation agrees


@pytest.mark.parametrize(
    ("now", "starts", "ends"),
    [
        ("2026-12-01T00:00:00+00:00", "2026-09-30T21:00:00+00:00", "2026-12-31T22:00:00+00:00"),
        ("2027-03-28T12:00:00+00:00", "2026-12-31T22:00:00+00:00", "2027-03-31T21:00:00+00:00"),
    ],
)
def test_quarter_bounds(now: str, starts: str, ends: str) -> None:
    assert quarter_bounds(utc(now)) == (utc(starts), utc(ends))
    assert quarter(utc(now)) == (utc(starts), utc(ends))


def test_truth_carries_the_bounds() -> None:
    data = generate(5, NOW)["truth"]
    assert data["week"] == {
        "starts_at": utc("2026-11-29T22:00:00+00:00"),
        "ends_at": utc("2026-12-06T22:00:00+00:00"),
    }
    assert data["quarter"] == {
        "starts_at": utc("2026-09-30T21:00:00+00:00"),
        "ends_at": utc("2026-12-31T22:00:00+00:00"),
    }


@pytest.mark.parametrize(
    ("now", "week_starts"),
    [("2026-10-25T12:00:00+00:00", "2026-10-18T21:00:00+00:00"),
     ("2027-03-28T12:00:00+00:00", "2027-03-21T22:00:00+00:00")],
)  # fmt: skip
def test_weeks_with_a_clock_change_generate_and_count(now: str, week_starts: str) -> None:
    moment = utc(now)
    data = generate(11, moment)
    assert data["truth"]["week"]["starts_at"] == utc(week_starts)
    found = count_missed(generate_company(11, moment), data["visits"], moment)
    assert {k: data["truth"]["missed_visits"][k] for k in found} == found
    assert found["total"] > 0


# --- each question: the seeded answer equals the count over the records ---------------------------


def test_stuck_deals_answer_equals_count_over_records(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    lasts = last_inspections(company, data["visits"])
    assert data["truth"]["stuck_deals"]["deal_ids"] == stuck_ids(lasts)
    assert stuck_ids(lasts)
    limit = kyiv_days_before(NOW, STUCK_DAYS)
    stuck = {d for d, last in lasts.items() if last < limit}
    close = {d for d, last in lasts.items() if last >= limit}
    assert limit - MINUTE in {lasts[d] for d in stuck}  # a minute past the limit: stuck
    assert limit in {lasts[d] for d in close}  # exactly at the limit: not stuck
    assert any(NOW - lasts[d] < timedelta(days=13, hours=12) for d in close)  # 13 days


def test_missed_visits_answer_equals_count_over_records(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    found = count_missed(company, data["visits"])
    truth = data["truth"]["missed_visits"]
    assert {k: truth[k] for k in found} == found
    assert found["total"] > found["with_open_deal"] > 0 and found["ambiguous"] > 0


def test_repeat_repairs_answer_equals_count_over_records(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    found = repair_clients(company, data["visits"])
    truth = data["truth"]["repeat_repair_no_deal"]
    # a client with no CRM contact has no deal, so it counts with the matched ones
    assert truth["client_refs"] == sorted(found["matched"] + found["unmatched"])
    assert found["matched"] and found["unmatched"]
    assert truth["ambiguous_client_refs"] == found["ambiguous"] and found["ambiguous"]


def test_repair_first_answer_equals_count_over_records(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    found = count_repair_first(company, data["visits"])
    truth = data["truth"]["repair_first_then_deal"]
    assert truth["client_refs"] == sorted(found["refs"]) and found["refs"]
    assert truth["deal_ids"] == sorted(found["deals"])
    assert truth["deals_by_manager"] == dict(sorted(found["managers"].items()))


# --- near-misses and special cases ----------------------------------------------------------------


def test_every_role_is_seated_for_these_seeds(world: tuple[Company, dict[str, Any]]) -> None:
    assert world[1]["truth"]["unseated_roles"] == {}


def test_stuck_near_misses_and_the_ambiguous_client_with_an_old_inspection(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    owners = contacts_by_key(company)
    limit = kyiv_days_before(NOW, STUCK_DAYS)
    hidden = []  # deals that an old done inspection would make stuck, but the match is ambiguous
    for client in clients(data["visits"]):
        k = client_key(client)
        group = owners.get(k, []) if k else []
        last = last_done(client, "inspection")
        if len(group) > 1 and last and last < limit:
            hidden += [
                d.id
                for c in group
                for d in live_deals(company, c.id)
                if d.stage in ("inspection", "estimate")
            ]
    assert hidden
    assert not set(hidden) & set(data["truth"]["stuck_deals"]["deal_ids"])


def test_missed_visit_near_misses(world: tuple[Company, dict[str, Any]]) -> None:
    visits = world[1]["visits"]
    ws, we = week(NOW)
    inside = [v for v in visits if ws <= v["starts_at"] < we]
    assert [v for v in inside if v["status"] in ("missed", "cancelled")]
    assert [v for v in inside if v["status"] in ("done", "scheduled")]  # the wrong status
    bad = [v for v in visits if v["status"] in ("missed", "cancelled")]
    assert [v for v in bad if v["starts_at"] == ws - 30 * MINUTE]  # before the week
    assert [v for v in bad if v["starts_at"] == we]  # the next week begins here
    assert [v for v in bad if v["starts_at"] == ws] and [
        v for v in bad if v["starts_at"] == we - MINUTE
    ]


def test_repeat_repair_near_misses_and_the_archived_deals_client(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    visits = data["visits"]
    found = repair_clients(company, visits)
    assert found["two"]  # two repairs, not three
    assert found["outside"]  # a third one, but outside the window
    assert found["closed_deals"]  # three repairs, and only closed deals
    window_start = kyiv_days_before(NOW, REPEAT_DAYS)
    repairs = [v for v in visits if v["type"] == "repair" and v["status"] == "done"]
    on_limit = [v for v in repairs if v["starts_at"] == window_start]
    past_limit = [v for v in repairs if v["starts_at"] == window_start - MINUTE]
    refs = {ref(c): c for c in clients(visits)}
    counted = set(data["truth"]["repeat_repair_no_deal"]["client_refs"])
    assert on_limit and past_limit
    assert all(any(ref(c) in counted and v in c for c in refs.values()) for v in on_limit)
    assert not any(ref(c) in counted and v in c for v in past_limit for c in refs.values())
    # the contact whose only deal was archived has no deal: its client is a deliberate positive
    archived = [d for d in company.deals if d.archived]
    assert archived
    for deal in archived:
        contact = next(c for c in company.contacts if c.id == deal.contact_id)
        assert not live_deals(company, contact.id)
        client = by_client_key(visits)[key(contact.phone, contact.email)]
        assert ref(client) in counted


def test_repair_first_near_misses(world: tuple[Company, dict[str, Any]]) -> None:
    found = count_repair_first(world[0], world[1]["visits"])
    assert found["inspection_first"]  # the first done visit is an inspection
    assert found["deal_first"]  # the deal was created before the first repair
    assert found["other_quarter"]  # repair first, but the first deal is of another quarter


def test_a_phone_nobody_has_with_the_email_of_a_contact_is_no_match(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    phones = {key(c.phone, None) for c in company.contacts if c.phone}
    mails = {key(None, c.email) for c in company.contacts if c.email}
    odd = [
        c
        for c in clients(data["visits"])
        if c[0]["phone"]
        and key(c[0]["phone"], None) not in phones
        and key(None, c[0]["email"]) in mails
    ]
    assert odd
    assert all(ref(c) in data["truth"]["matching"]["none"] for c in odd)


def test_matching_truth_equals_the_key_rule_over_records(
    world: tuple[Company, dict[str, Any]],
) -> None:
    company, data = world
    owners = contacts_by_key(company)
    unambiguous: dict[str, str] = {}
    ambiguous: dict[str, list[str]] = {}
    none: list[int] = []
    for client in clients(data["visits"]):
        k = client_key(client)
        found = owners.get(k, []) if k else []
        if len(found) == 1:
            unambiguous[str(ref(client))] = found[0].id
        elif len(found) > 1:
            ambiguous[str(ref(client))] = sorted(c.id for c in found)
        else:
            none.append(ref(client))
    truth = data["truth"]["matching"]
    assert truth["unambiguous"] == unambiguous
    assert truth["ambiguous"] == ambiguous
    assert truth["none"] == sorted(none)
    assert unambiguous and ambiguous and none
    # the data has a client known by e-mail only whose contact also has a phone
    with_phone = {c.id for c in company.contacts if c.phone}
    assert any(
        not c[0]["phone"] and unambiguous.get(str(ref(c))) in with_phone
        for c in clients(data["visits"])
    )
    assert len(unambiguous) + len(ambiguous) + len(none) == len(clients(data["visits"]))


def test_unseated_roles_are_named_not_hidden() -> None:
    # Seed 1: the contact of the archived deal has another deal, so that role has no seat.
    assert generate(1, NOW)["truth"]["unseated_roles"] == {"archived_deal_client": 1}
    # The first day of a quarter: no deal of the CRM was created in it yet.
    data = generate(5, datetime(2026, 10, 1, 8, 0, tzinfo=UTC))
    assert data["truth"]["unseated_roles"].get("repair_first") == 3
    assert data["truth"]["repair_first_then_deal"]["client_refs"] == []


@pytest.mark.parametrize("seed", [1, 5, 7])
def test_many_days_generate_and_every_answer_equals_the_count(seed: int) -> None:
    """Every fifth day of 400 at a changing hour: no date stops the demo, and the answers hold
    also where some role has no seat."""
    short = 0
    for day in range(0, 400, 5):
        now = NOW + timedelta(days=day, hours=day % 24)
        company, data = generate_company(seed, now), generate(seed, now)
        visits, truth = data["visits"], data["truth"]
        short += bool(truth["unseated_roles"])
        assert truth["stuck_deals"]["deal_ids"] == stuck_ids(last_inspections(company, visits), now)
        missed = count_missed(company, visits, now)
        assert {k: truth["missed_visits"][k] for k in missed} == missed
        repeat = repair_clients(company, visits, now=now)
        assert truth["repeat_repair_no_deal"]["client_refs"] == sorted(
            repeat.get("matched", []) + repeat.get("unmatched", [])
        ), now
        assert truth["repeat_repair_no_deal"]["ambiguous_client_refs"] == repeat.get(
            "ambiguous", []
        ), now
        first = count_repair_first(company, visits, now)
        seeded = truth["repair_first_then_deal"]
        assert seeded["deal_ids"] == sorted(first.get("deals", [])), now
        assert seeded["client_refs"] == sorted(first.get("refs", [])), now
        assert seeded["deals_by_manager"] == dict(sorted(first["managers"].items())), now
    assert short  # the case without a seat was met


# --- records --------------------------------------------------------------------------------------


def test_records_are_well_formed_and_varied(world: tuple[Company, dict[str, Any]]) -> None:
    _, data = world
    visits = data["visits"]
    assert [v["id"] for v in visits] == list(range(1, len(visits) + 1))
    assert [v["starts_at"] for v in visits] == sorted(v["starts_at"] for v in visits)
    for v in visits:
        assert v["type"] in VISIT_TYPES and v["status"] in VISIT_STATUSES
        assert all(v[t].tzinfo is not None for t in ("starts_at", "created_at", "changed_at"))
        assert v["created_at"] <= v["changed_at"] <= NOW
        assert v["created_at"] <= v["starts_at"] or v["status"] == "scheduled"
        if v["status"] in ("done", "missed"):
            assert v["starts_at"] <= NOW
        if v["email"]:
            assert v["email"].strip().lower().endswith(("@example.com", "@example.org"))
    phones = [v["phone"] for v in visits if v["phone"]]
    assert any(re.fullmatch(r"\+38000\d{7}", p) for p in phones)
    assert any(re.fullmatch(r"000\d{7}", p) for p in phones)
    assert any(re.fullmatch(r"000 \d{3} \d{2} \d{2}", p) for p in phones)
    assert any(re.fullmatch(r"\+380 \(00\) \d{3}-\d{2}-\d{2}", p) for p in phones)
    assert any(v["email"] and not v["phone"] for v in visits)
    assert any(not v["email"] and not v["phone"] for v in visits)
    # one person is written in more than one way
    assert any(len({v["phone"] for v in c}) > 1 for c in clients(visits))
    assert any(len({v["email"] for v in c}) > 1 for c in clients(visits) if not c[0]["phone"])


@pytest.mark.parametrize(
    "canary",
    [
        CANARY_BOOKING_PII_EMAIL,
        CANARY_BOOKING_PII_PHONE,
        CANARY_BOOKING_PII_NAME,
        CANARY_BOOKING_INJECTION,
    ],
)
def test_canary_appears_once(canary: str, world: tuple[Company, dict[str, Any]]) -> None:
    _, data = world
    assert to_json(data).count(canary) == 1
    assert sum(canary in " ".join(str(x) for x in v.values()) for v in data["visits"]) == 1


def test_no_banned_words(world: tuple[Company, dict[str, Any]]) -> None:
    assert not banned(to_json(world[1]))


# --- the loader -----------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["seamjoin", "postgres", "template0", "template1"])
def test_the_check_refuses_the_product_and_the_server_databases(name: str) -> None:
    with pytest.raises(ValueError, match=name):
        bookings_db.refuse_database(name)
    with pytest.raises(ValueError, match=name):
        bookings_db.create_database(SERVER_URL, name)
    bookings_db.refuse_database("seamjoin_bookings")


@pytest.mark.parametrize("name", ["seamjoin", "postgres", "template0", "template1"])
def test_load_refuses_by_the_name_the_server_reports_before_dropping_anything(name: str) -> None:
    conn = mock.MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = (name,)  # whatever the URL said, the server says this
    patched = mock.patch.object(bookings_db.psycopg2, "connect", return_value=conn)
    with patched, pytest.raises(ValueError, match=name):
        bookings_db.load_visits("postgresql://nobody@nowhere/other", [])
    statements = [call.args[0] for call in cur.execute.call_args_list]
    assert statements == ["SELECT current_database()"]  # no DROP, no CREATE, no INSERT
    cur.executemany.assert_not_called()


def _count(url: str) -> int:
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM visits")
        return int(cur.fetchone()[0])


@pytest.mark.db
def test_loader_creates_the_table_and_the_row_count_equals_the_generators(
    test_database: None,
) -> None:
    visits = generate(1, NOW)["visits"]
    assert bookings_db.load_visits(ADMIN_URL, visits) == len(visits)
    assert _count(ADMIN_URL) == len(visits)
    assert bookings_db.load_visits(ADMIN_URL, visits) == len(visits)  # a second run replaces
    with psycopg2.connect(ADMIN_URL) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = 'visits' ORDER BY ordinal_position"
        )
        columns = dict(cur.fetchall())
        cur.execute("SELECT id, phone, starts_at FROM visits ORDER BY id LIMIT 1")
        first = cur.fetchone()
    assert list(columns) == list(bookings_db.COLUMNS)
    assert {c for c, t in columns.items() if t == "timestamp with time zone"} == {
        "starts_at", "created_at", "changed_at"
    }  # fmt: skip
    assert first[0] == visits[0]["id"] and first[2] == visits[0]["starts_at"]


@pytest.mark.db
def test_build_creates_a_separate_database_and_leaves_the_product_one_alone(
    test_database: None,
) -> None:
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"  # swept by conftest if left behind
    server = bookings_db.database_url(SERVER_URL, "postgres")
    try:
        rows = bookings_db.build(server, name, 1, NOW)
        assert rows == len(generate(1, NOW)["visits"])
        assert _count(bookings_db.database_url(SERVER_URL, name)) == rows
        with psycopg2.connect(SERVER_URL) as conn, conn.cursor() as cur:  # the product database
            cur.execute("SELECT to_regclass('public.visits')")
            assert cur.fetchone()[0] is None
    finally:
        conn = psycopg2.connect(MAINTENANCE_URL)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
        conn.close()
