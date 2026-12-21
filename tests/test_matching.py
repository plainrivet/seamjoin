"""Matching people between HubSpot contacts and bookings visits (`core.person_links`, match.sql).

Three kinds of check, none of which asks the SQL for its own answer:
  * hand-written cases: texts and the keys or links they must give, written here;
  * the generator's seeded truth (`truth["matching"]`), compared with the links for several seeds
    and dates (the truth comes from the generator's own Python key, over the four clean phone
    formats it writes: dirty texts are proved only by the hand-written cases); the accuracy is printed (`pytest -s`) and asserted;
  * the real demo folder with both sources, synced into a database of its own: the views over
    `raw` (a deleted row changes the links at once), the rebuild when match.sql changes, and the
    MCP role's refusal.
The pair and volume tests put the two sides into stand-in tables `core.people` and `core.visits`
with the columns the views give (the end-to-end test checks the real views have them).
Needs Postgres from `docker compose up -d`, like test_layers.
"""

import os
import secrets
import shutil
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO
from psycopg2 import errors, sql
from test_layers import MCP_URL, SYNC_URL, TOKEN, rows, setup_roles
from testdb import ADMIN_URL, MAINTENANCE_URL, MCP, SYNC

from seamjoin import layers, sync
from seamjoin.config import ConfigError, Phones, phones, read_settings
from seamjoin.config import load as load_config
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import generate
from seamjoin.demo.company import generate as generate_company
from seamjoin.demo.hubspot import HubSpotState, serve

pytestmark = pytest.mark.db

NOW = datetime(2026, 12, 1, tzinfo=UTC)
SYNC_AT = datetime(2026, 12, 2, tzinfo=UTC)  # after the visits' changes (the source's bound)
MATCH_SQL = layers.match_sql(Phones("380", "0", (9,)))  # the demo's setting
VISITS_SQL = (DEMO / "translate" / "visits.sql").read_text()

Person = tuple[str, str | None, str | None]  # contact id, phone, email
Visit = tuple[int, str | None, str | None]  # visit id, phone, email
Link = tuple[int, int, str | None, str]  # visit id, client id, contact id, state


@pytest.fixture
def scratch(test_database: None) -> Iterator[Any]:
    """`core` with stand-in tables and match.sql built over them (and raw.postgres_visits, the
    table dlt makes, for the demo's translation of visits)."""
    conn = psycopg2.connect(ADMIN_URL, connect_timeout=3)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS core CASCADE; DROP SCHEMA IF EXISTS raw CASCADE")
        cur.execute("CREATE SCHEMA core; CREATE SCHEMA raw")
        cur.execute("CREATE TABLE core.people (person_id text, phone text, email text)")
        cur.execute("CREATE TABLE core.visits (visit_id bigint, phone text, email text)")
        cur.execute(MATCH_SQL)
    yield conn
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA core CASCADE; DROP SCHEMA raw CASCADE")
    conn.close()


def load(conn: Any, people: list[Person], visits: list[Visit]) -> None:
    with conn.cursor() as cur:
        cur.execute("TRUNCATE core.people, core.visits")
        cur.executemany("INSERT INTO core.people VALUES (%s, %s, %s)", people)
        cur.executemany("INSERT INTO core.visits VALUES (%s, %s, %s)", visits)


def links(conn: Any, people: list[Person], visits: list[Visit]) -> list[Link]:
    load(conn, people, visits)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT visit_id::bigint, client_id::bigint, person_id, state FROM core.person_links"
            " ORDER BY 1, 3"
        )
        return list(cur.fetchall())


# --- the key of a text --------------------------------------------------------------------------

KEYS = [
    # the forms to accept, each one number
    ("+380501234567", "phone:+380501234567"),
    ("0501234567", "phone:+380501234567"),
    ("00380501234567", "phone:+380501234567"),
    ("380501234567", "phone:+380501234567"),
    ("+380 (50) 123-45-67", "phone:+380501234567"),
    ("050 123 45 67", "phone:+380501234567"),
    ("(050) 123.45.67", "phone:+380501234567"),
    ("0 5 0 1 2 3 4 5 6 7", "phone:+380501234567"),
    ("  +380501234567 \n", "phone:+380501234567"),
    ("+38 050 123 45 67", "phone:+380501234567"),
    ("+380 00 0000001", "phone:+380000000001"),  # the demo's invented range
    # what a copied number carries unseen
    ("+380\u00a050\u202f123\u200745\u201367", "phone:+380501234567"),
    ("\u202a+380501234567\u202c", "phone:+380501234567"),
    ("\ufeff050\u200b1234567", "phone:+380501234567"),
    ("000 123 45 67", "phone:+380001234567"),
    ("0 0 0 1 2 3 4 5 6 7", "phone:+380001234567"),
    # numbers of other countries keep their own digits
    ("+49 30 1234567", "phone:+49301234567"),
    ("0049 30 1234567", "phone:+49301234567"),
    ("+1 (202) 555-0100", "phone:+12025550100"),
    ("+44 20 7946 0958", "phone:+442079460958"),
    # a slash between digits, the country's code in brackets, the trunk 0 of another country
    ("050/1234567", "phone:+380501234567"),
    ("(050) / 123-45-67", "phone:+380501234567"),
    ("+380/50/1234567", "phone:+380501234567"),
    ("(+380) 50 1234567", "phone:+380501234567"),
    ("( +380) 50 1234567", None),
    ("+44 (0)20 7946 0958", "phone:+442079460958"),
    ("0044 (0) 20 7946 0958", "phone:+442079460958"),
    ("(+44) (0)20 7946 0958", "phone:+442079460958"),
    ("+353 (0)1 234 5678", "phone:+35312345678"),
    ("+36 (0)30 123 4567", "phone:+36301234567"),
    ("+39 (0)6 1234 5678", "phone:+390612345678"),  # Italy's own 0
    ("+44 020 7946 0958", "phone:+4402079460958"),  # nothing shows the 0 is a trunk prefix
    ("0(0)44 20 7946 0958", "phone:+442079460958"),
    # digits in brackets at the end: a part of the number only when it is too short without them
    ("050 123 45 (67)", "phone:+380501234567"),
    ("(050 1234567)", "phone:+380501234567"),
    ("050 (1234567)", "phone:+380501234567"),
    ("+44 (20 7946 0958)", "phone:+442079460958"),
    ("050 123 45 67 (12)", None),
    ("+44 20 7946 0958 (12)", None),
    ("+44 20 7946 0958 (12).", None),
    ("+44 (0)20 7946 0958 (12", None),
    # not a phone: no key from it
    ("050 123456/7", None),  # two numbers in one
    ("01/02/2026", None),
    ("/0501234567", None),
    ("050//1234567", None),
    ("0501234567/", None),
    ("+/380501234567", None),
    ("(0+380) 50 1234567", None),
    ("050123456", None),  # nine digits, no prefix
    ("05012345678", None),  # eleven digits with a single 0
    ("+38050123456", None),  # 380 and eight digits
    ("+3805012345678", None),  # 380 and ten digits
    ("00380501234", None),
    ("003805012345678", None),
    ("050 123 45 67 ext 12", None),
    ("0501234567x12", None),
    ("tel 0501234567", None),  # the digits alone would be a phone
    ("38050123456", None),  # 380 and eight digits, no +
    ("00012345678", None),  # 00 and a country code that starts with 0
    # one digit repeated: typed for "no phone"
    ("0000000000", None),
    ("+380 00 000 00 00", None),
    ("0999999999", None),
    ("+11111111", None),
    ("0501234567#12", None),
    ("0501234567, 12", None),
    ("050 123 45 67 / 050 765 43 21", None),
    ("call me", None),
    ("N/A", None),
    ("abc", None),
    ("++380501234567", None),
    ("+380501234567+", None),
    ("380+501234567", None),
    ("+0501234567", None),
    ("+", None),
    ("+1234567", None),  # too short
    ("+1234567890123456", None),  # sixteen digits
    ("1234567890", None),  # ten digits, no 0, no +
    ("[050] 123 45 67", None),  # square brackets are not accepted
    ("", None),
    ("   ", None),
    ("---", None),
    ("()", None),
    ("٠٥٠١٢٣٤٥٦٧", None),  # digits of another script
]


def test_the_key_of_a_phone_text(scratch: Any) -> None:
    visits = [(n, text, None) for n, (text, _) in enumerate(KEYS, 1)]
    load(scratch, [], visits)
    with scratch.cursor() as cur:
        cur.execute(
            "SELECT visit_id::int, coalesce(phone_key, email_key) FROM core.match_keys WHERE visit_id IS NOT NULL"
        )
        got = dict(cur.fetchall())
    assert got == {n: key for n, (_, key) in enumerate(KEYS, 1)}


EMAIL_KEYS = [
    ("anna@example.org", "email:anna@example.org"),
    ("  Anna@Example.ORG ", "email:anna@example.org"),
    ("\tANNA@EXAMPLE.ORG\n", "email:anna@example.org"),
    ("anna+work@example.org", "email:anna+work@example.org"),
    ("\u00a0anna@example.org\u200b", "email:anna@example.org"),
    ("Anna <anna@example.org>", None),
    ("none", None),
    ("n/a", None),
    ("anna@", None),
    ("@example.org", None),
    ("anna@@example.org", None),
    ("anna @example.org", None),
    ("anna@example.org, bob@example.org", None),
    ("", None),
    ("   ", None),
]


def test_the_key_of_an_email_text(scratch: Any) -> None:
    load(scratch, [], [(n, None, text) for n, (text, _) in enumerate(EMAIL_KEYS, 1)])
    with scratch.cursor() as cur:
        cur.execute(
            "SELECT visit_id::int, coalesce(phone_key, email_key) FROM core.match_keys WHERE visit_id IS NOT NULL"
        )
        got = dict(cur.fetchall())
    assert got == {n: key for n, (_, key) in enumerate(EMAIL_KEYS, 1)}


def test_a_phone_that_gives_a_key_wins_over_the_email(scratch: Any) -> None:
    # a text that is not a phone gives way to the email; a phone does not, whatever the email
    load(scratch, [], [(1, "050 123 45 67", "a@x.org"), (2, "ext 12", "a@x.org"), (3, None, None)])
    with scratch.cursor() as cur:
        cur.execute(
            "SELECT visit_id::int, coalesce(phone_key, email_key) FROM core.match_keys WHERE visit_id IS NOT NULL"
        )
        assert dict(cur.fetchall()) == {1: "phone:+380501234567", 2: "email:a@x.org", 3: None}


# --- other countries --------------------------------------------------------------------------

COUNTRIES = {
    "Ukraine": Phones("380", "0", (9,)),
    "Poland": Phones("48", "", (9,)),
    "United States": Phones("1", "", (10,)),
    "United Kingdom": Phones("44", "0", (9, 10)),
    "Germany": Phones("49", "0", (7, 8, 9, 10, 11)),
    "Italy": Phones("39", "", (6, 7, 8, 9, 10, 11)),
    "Russia": Phones("7", "8", (10,)),
    "Hungary": Phones("36", "06", (8, 9)),
}
# One number: the ways to write it, and texts that are near it and are not it.
SAME: list[tuple[str, str, list[str], list[str]]] = [
    ("Ukraine", "+380501234567",
     ["0501234567", "380501234567", "00380501234567", "+380 (0)50 123 45 67"],
     ["501234567", "05012345678", "+48501234567", "0501234568"]),
    ("Poland", "+48601000002",
     ["601 000 002", "48 601 000 002", "0048 601 000 002", "(601) 000-002"],
     ["60100000", "6010000020", "0601000002", "+49601000002", "601 000 003", "+380601000002"]),
    ("Poland", "+48480100200", ["480 100 200", "48 480 100 200"], ["480 100 20", "48 010 020"]),
    ("United States", "+12025550100",
     ["(202) 555-0100", "202.555.0100", "1 (202) 555-0100", "1-202-555-0100", "001 202 555 0100"],
     ["555-0100", "202 555 010", "12 202 555 0100", "0202 555 0100", "202 555 0101",
      "+44 2025550100"]),
    ("United Kingdom", "+442079460958",
     ["020 7946 0958", "44 20 7946 0958", "0044 20 7946 0958", "+44 (0)20 7946 0958"],
     ["20 7946 0958", "020 7946 095", "020 7946 09581", "+49 20 7946 0958"]),
    ("United Kingdom", "+44120412345",  # nine digits after the code
     ["01204 12345", "+44 (0)1204 12345", "0044 (0)1204 12345", "44 1204 12345"],
     ["1204 12345", "01204 1234", "01204 123456"]),
    ("Germany", "+49301234567",
     ["030 1234567", "0049 30 1234567", "49 30 1234567", "+49 (0)30 1234567", "030 123-4567"],
     ["30 1234567", "030 12345678", "030 123456", "+43 30 1234567"]),
    ("Germany", "+4930123456",  # 0049... is as long as 0 and eleven digits
     ["030 123456", "0049 30 123456", "+49 (0) 30 123456"], ["030 1234567", "0043 30 123456"]),
    ("Germany", "+4915123456789", ["01512 3456789", "0049 1512 3456789"], ["01512 34567890"]),
    ("Germany", "+4311234567", ["0043 1 1234567"], ["01 1234567", "0431 1234567"]),
    ("Italy", "+390612345678",
     ["06 12345678", "0039 06 12345678", "39 06 12345678"], ["6 12345678", "+39 6 12345678"]),
    ("Italy", "+393912345678",  # a national length wins over 39 and eight digits
     ["391 234 5678", "+39 391 234 5678"], ["12345678", "+39 12345678"]),
    ("Russia", "+78121234567",  # its own 8 is not the trunk prefix
     ["8 812 123-45-67", "7 812 123 45 67", "+7 (812) 123-45-67"], ["812 1234567", "8 121234567"]),
    ("Hungary", "+3612345678", ["06 1 234 5678", "0036 1 234 5678"], ["01 234 5678", "6 12345678"]),
]  # fmt: skip


@pytest.mark.parametrize(("country", "number", "written", "near"), SAME)
def test_a_number_of_each_country_meets_its_other_forms_and_no_near_one(
    scratch: Any, country: str, number: str, written: list[str], near: list[str]
) -> None:
    with scratch.cursor() as cur:
        cur.execute("DROP VIEW core.phone_rules CASCADE")
        cur.execute(layers.match_sql(COUNTRIES[country]))
    forms = [number, *written]
    for contact in forms:  # each form on the HubSpot side, all on the other
        visits: list[Visit] = [(n, text, None) for n, text in enumerate([*forms, *near], 1)]
        got = links(scratch, [("ann", contact, None)], visits)
        found = {visits[v - 1][1] for v, _, person, _ in got if person == "ann"}
        assert found == set(forms), contact


@pytest.mark.parametrize("country", COUNTRIES)
def test_a_number_of_another_country_and_a_repeated_digit_are_the_same_everywhere(
    scratch: Any, country: str
) -> None:
    with scratch.cursor() as cur:
        cur.execute("DROP VIEW core.phone_rules CASCADE")
        cur.execute(layers.match_sql(COUNTRIES[country]))
    code = COUNTRIES[country].country_code
    texts = {
        "+351 21 123 4567": "phone:+351211234567",
        "00351 21 123 4567": "phone:+351211234567",
        "+351 1234": None,
        "0000000000": None,
        f"+{code} 000 000 000": None,
        f"+{code} 1234": None,  # too short for the country
        f"+{code} 123456789012345": None,
    }
    load(scratch, [], [(n, text, None) for n, text in enumerate(texts, 1)])
    with scratch.cursor() as cur:
        cur.execute(
            "SELECT phone_key FROM core.match_keys ORDER BY visit_id::int",
        )
        assert [key for (key,) in cur.fetchall()] == list(texts.values())


@pytest.mark.parametrize(
    ("country", "text", "key"),
    [
        ("Germany", "030/1234567", "+49301234567"),
        ("Germany", "+49 (0)30 / 1234567", "+49301234567"),
        ("Germany", "(+49) 30 1234567", "+49301234567"),
        ("Germany", "030 1234567/8", None),
        ("Germany", "030 1234567 (12)", None),
        ("Germany", "+49 (0)30 1234567 (12)", None),
        ("Germany", "030 1234567 12", "+4930123456712"),  # the limit the header names
        ("United Kingdom", "01204 12345 (6)", None),
        ("United Kingdom", "01204 (123456)", "+441204123456"),
        ("United Kingdom", "+353 (0)1 234 5678", "+35312345678"),
        ("Italy", "+39 (0)6 1234 5678", "+390612345678"),
        ("Italy", "+49 (0)30 1234567", "+49301234567"),
        ("Poland", "+49 (0)30 1234567", "+49301234567"),
        ("Russia", "+7 (812) 123-45-(67)", "+78121234567"),
        ("Hungary", "+36 (06) 30 123 4567", "+36301234567"),
        ("Hungary", "+36 (0)30 123 4567", None),  # its trunk prefix is 06
        ("United States", "47 22 12 34 56", "+14722123456"),  # the limit the header names
        ("Russia", "84 912 345 678", "+74912345678"),
    ],
)
def test_brackets_slashes_and_the_limits_the_header_names(
    scratch: Any, country: str, text: str, key: str | None
) -> None:
    with scratch.cursor() as cur:
        cur.execute("DROP VIEW core.phone_rules CASCADE")
        cur.execute(layers.match_sql(COUNTRIES[country]))
        load(scratch, [], [(1, text, None)])
        cur.execute("SELECT phone_key FROM core.match_keys")
        assert cur.fetchall() == [(key and f"phone:{key}",)]


PHONES = '[phones]\ncountry_code = "380"\ntrunk_prefix = "0"\nnational_digits = [9]\n'
BOTH = 'timezone = "UTC"\n[hubspot]\n[postgres]\n'


def settings_of(tmp_path: Path, text: str) -> dict[str, Any]:
    (tmp_path / "seamjoin.toml").write_text(text)
    return read_settings(tmp_path)


def test_the_country_is_read_and_required_only_with_both_sources(tmp_path: Path) -> None:
    assert phones(read_settings(DEMO)) == Phones("380", "0", (9,))
    varied = (
        BOTH + '[phones]\ncountry_code = "44"\ntrunk_prefix = ""\nnational_digits = [10, 9, 9]\n'
    )
    assert phones(settings_of(tmp_path, varied)) == Phones("44", "", (9, 10))
    assert phones(settings_of(tmp_path, 'timezone = "UTC"\n[hubspot]\n')) is None


@pytest.mark.parametrize(
    ("old", "new", "says"),
    [
        (PHONES, "", "needs a section"),
        ("[phones]", "[phone]", "needs a section"),
        ('trunk_prefix = "0"\n', "", "needs a section"),
        ("trunk_prefix", "trunk", "needs a section"),
        ("[9]\n", "[9]\nmore = 1\n", "needs a section"),
        *(('"380"', v, "country_code") for v in (
            "380", '""', '"+380"', '"0380"', '"3801"', '"38a"', '"3\\n"', "\"1';\"", '"٣٨"')),
        *(('"0"', v, "trunk_prefix") for v in ("0", '"0\'"', '"0|"', '"0000"', '"0\\n"', '"380"')),
        *(("[9]", v, "national_digits") for v in (
            "9", "[]", '["9"]', "[9.0]", "[true]", "[4]", "[13]", "[9, -1]")),
    ],
)  # fmt: skip
def test_a_missing_or_wrong_country_stops_the_sync_with_one_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    old: str, new: str, says: str,
) -> None:  # fmt: skip
    from seamjoin import cli

    text = PHONES.replace(old, new, 1)
    assert text != PHONES
    (tmp_path / "seamjoin.toml").write_text(BOTH + text)
    monkeypatch.setenv("SEAMJOIN_DB_URL", "postgresql://nobody@127.0.0.1:1/x")
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(tmp_path))
    assert cli.main(["sync"]) == 2
    err = capsys.readouterr().err
    assert err.startswith("seamjoin: seamjoin.toml: ") and says in err and err.count("\n") == 1
    if says == "needs a section":  # it says all that is to be written
        assert all(line in err for line in PHONES.splitlines())


# --- pairs, both directions ---------------------------------------------------------------------

CANONICAL = "+380501234567"
WRITTEN = [
    "0501234567",
    "00380501234567",
    "380501234567",
    "050 123 45 67",
    "+380 (50) 123-45-67",
    "(050)123-45-67",
    "+38 050 123.45.67",
]


@pytest.mark.parametrize("written", WRITTEN)
def test_one_number_written_two_ways_is_one_client(scratch: Any, written: str) -> None:
    contact = [("ann", CANONICAL, None)]
    assert links(scratch, contact, [(5, written, None)]) == [(5, 5, "ann", "unambiguous")]
    contact = [("ann", written, None)]  # the other direction
    assert links(scratch, contact, [(5, CANONICAL, None)]) == [(5, 5, "ann", "unambiguous")]


@pytest.mark.parametrize("written", WRITTEN)
def test_one_number_written_two_ways_in_two_visits_is_one_client(
    scratch: Any, written: str
) -> None:
    got = links(scratch, [("ann", None, "x@x.org")], [(7, written, None), (3, CANONICAL, None)])
    assert got == [(3, 3, None, "none"), (7, 3, None, "none")]  # no contact has the phone


def test_one_contact_and_many_visits_is_unambiguous_for_each(scratch: Any) -> None:
    got = links(
        scratch,
        [("ann", "0501234567", None), ("bob", "0507654321", None)],
        [(9, "+380501234567", None), (4, "050 123 45 67", None), (6, "0507654321", None)],
    )
    assert got == [
        (4, 4, "ann", "unambiguous"),
        (6, 6, "bob", "unambiguous"),
        (9, 4, "ann", "unambiguous"),
    ]


def test_two_different_numbers_are_two_clients(scratch: Any) -> None:
    got = links(scratch, [], [(1, "0501234567", None), (2, "0501234568", None)])
    assert got == [(1, 1, None, "none"), (2, 2, None, "none")]


def test_a_foreign_number_is_not_a_ukrainian_one(scratch: Any) -> None:
    people: list[Person] = [("ann", "+49 30 1234567", None), ("bob", "+380301234567", None)]
    got = links(scratch, people, [(1, "0049 30 1234567", None), (2, "0301234567", None)])
    assert got == [(1, 1, "ann", "unambiguous"), (2, 2, "bob", "unambiguous")]


def test_email_with_other_case_and_spaces_is_one_client(scratch: Any) -> None:
    got = links(
        scratch,
        [("ann", None, "anna@example.org")],
        [(1, None, "  Anna@Example.ORG "), (2, None, "ANNA@example.org\t")],
    )
    assert got == [(1, 1, "ann", "unambiguous"), (2, 1, "ann", "unambiguous")]
    got = links(scratch, [("ann", None, " Anna@Example.org ")], [(1, None, "anna@example.org")])
    assert got == [(1, 1, "ann", "unambiguous")]


def test_a_visit_with_a_phone_does_not_meet_a_contact_with_only_the_email(scratch: Any) -> None:
    # the phone is the key, also when nothing matches it: the email is not tried next
    got = links(scratch, [("ann", None, "a@x.org")], [(1, "0501234567", "a@x.org")])
    assert got == [(1, 1, None, "none")]


def test_a_visit_without_a_phone_finds_a_contact_with_both_by_the_email(scratch: Any) -> None:
    ann: Person = ("ann", "0501234567", "a@x.org")
    assert links(scratch, [ann], [(1, None, "a@x.org")]) == [(1, 1, "ann", "unambiguous")]
    # her visits by phone and by email are one client; the phone is not hers in the last one
    visits: list[Visit] = [
        (4, None, "A@x.org"),
        (2, "+380501234567", None),
        (3, "ext 12", "a@x.org"),
        (9, "0507654321", "a@x.org"),
    ]
    assert links(scratch, [ann], visits) == [
        (2, 2, "ann", "unambiguous"),
        (3, 2, "ann", "unambiguous"),
        (4, 2, "ann", "unambiguous"),
        (9, 9, None, "none"),
    ]
    # without the contact nothing says they are one person
    assert links(scratch, [], visits[:2]) == [(2, 2, None, "none"), (4, 4, None, "none")]


def test_an_email_two_contacts_share_is_ambiguous_also_when_they_have_phones(scratch: Any) -> None:
    people: list[Person] = [("ann", "0501234567", "a@x.org"), ("bob", None, "a@x.org")]
    got = links(scratch, people, [(1, None, "a@x.org"), (2, "0501234567", None)])
    assert got == [
        (1, 1, "ann", "ambiguous"),
        (1, 1, "bob", "ambiguous"),
        (2, 2, "ann", "unambiguous"),  # by the phone she is the only one
    ]


def test_the_phone_decides_when_both_sides_have_both(scratch: Any) -> None:
    people: list[Person] = [("ann", "0501234567", "a@x.org"), ("bob", "0507654321", "a@x.org")]
    got = links(scratch, people, [(1, "050 123 45 67", "other@x.org")])
    assert got == [(1, 1, "ann", "unambiguous")]  # bob shares the email, not the key


def test_two_contacts_with_one_key_are_ambiguous_with_both_listed(scratch: Any) -> None:
    people: list[Person] = [
        ("ann", "0501234567", None),
        ("bob", "+380 50 123 45 67", "z@x.org"),
        ("cat", "0507654321", None),
    ]
    got = links(scratch, people, [(2, "+380501234567", None), (8, "050 123 45 67", None)])
    assert got == [
        (2, 2, "ann", "ambiguous"),
        (2, 2, "bob", "ambiguous"),
        (8, 2, "ann", "ambiguous"),
        (8, 2, "bob", "ambiguous"),
    ]
    people = [("ann", None, "a@x.org"), ("bob", None, " A@X.ORG")]
    assert links(scratch, people, [(1, None, "a@x.org")]) == [
        (1, 1, "ann", "ambiguous"),
        (1, 1, "bob", "ambiguous"),
    ]


def test_empty_texts_are_no_key_and_never_meet(scratch: Any) -> None:
    people: list[Person] = [("ann", "", ""), ("bob", "  ", None), ("cat", None, "")]
    got = links(scratch, people, [(1, "", ""), (2, "  ", None), (3, None, ""), (4, None, "  ")])
    assert got == [(n, n, None, "none") for n in (1, 2, 3, 4)]


def test_texts_that_are_not_phones_do_not_merge_clients(scratch: Any) -> None:
    visits: list[Visit] = [
        (1, "call me", None),
        (2, "call me", None),
        (3, "050 123 45 67 ext 12", None),  # not read as 050 123 45 67
        (4, "N/A", "none"),
    ]
    got = links(scratch, [("ann", "0501234567", None)], visits)
    assert got == [(n, n, None, "none") for n in (1, 2, 3, 4)]


def test_a_text_that_is_not_a_phone_leaves_the_email_to_decide(scratch: Any) -> None:
    got = links(scratch, [("ann", None, "a@x.org")], [(1, "050 123 45 67 ext 12", "A@x.org")])
    assert got == [(1, 1, "ann", "unambiguous")]


def test_visits_with_neither_phone_nor_email_are_clients_nobody_can_identify(
    scratch: Any,
) -> None:
    got = links(scratch, [("ann", None, None)], [(5, None, None), (2, None, None), (9, "", None)])
    assert got == [(2, 2, None, "none"), (5, 5, None, "none"), (9, 9, None, "none")]


def test_visits_of_one_key_without_a_contact_are_one_client(scratch: Any) -> None:
    got = links(
        scratch, [], [(8, "0501234567", None), (3, "+380501234567", None), (5, None, "a@x.org")]
    )
    assert got == [(3, 3, None, "none"), (5, 5, None, "none"), (8, 3, None, "none")]


def test_a_client_is_named_by_its_lowest_visit_id_not_by_the_order_of_rows(scratch: Any) -> None:
    visits = [(30, "0501234567", None), (10, "0501234567", None), (20, "0501234567", None)]
    got = links(scratch, [("ann", "0501234567", None)], visits)
    assert {client for _, client, _, _ in got} == {10}


def test_visit_ids_of_any_type_are_text_in_the_links(scratch: Any) -> None:
    with scratch.cursor() as cur:
        cur.execute("DROP SCHEMA core CASCADE; CREATE SCHEMA core")
        cur.execute("CREATE TABLE core.people (person_id text, phone text, email text)")
        cur.execute("CREATE TABLE core.visits (visit_id uuid, phone text, email text)")
        cur.execute(MATCH_SQL)
        first, second = (
            "0" * 8 + "-0000-0000-0000-" + "0" * 12,
            "f" * 8 + "-0000-0000-0000-" + "0" * 12,
        )
        cur.execute(
            "INSERT INTO core.visits VALUES (%s, '0501234567', NULL), (%s, '+380501234567', NULL)",
            (second, first),
        )
        cur.execute("SELECT visit_id, client_id FROM core.person_links ORDER BY 1")
        assert cur.fetchall() == [(first, first), (second, first)]


def test_people_who_share_a_phone_are_one_client(scratch: Any) -> None:
    # the stated limit: names are not compared
    got = links(
        scratch,
        [("boss", "0441234567", None)],
        [(1, "0441234567", "a@x.org"), (2, "0441234567", "b@x.org")],
    )
    assert got == [(1, 1, "boss", "unambiguous"), (2, 1, "boss", "unambiguous")]


def test_a_contact_without_visits_makes_no_row(scratch: Any) -> None:
    assert links(scratch, [("ann", "0501234567", None)], []) == []


# --- the generator's truth ----------------------------------------------------------------------

CASES = [
    (5, datetime(2026, 12, 1, tzinfo=UTC)),
    (11, datetime(2026, 12, 10, 12, 0, tzinfo=UTC)),
    (14, datetime(2027, 2, 17, 9, 30, tzinfo=UTC)),
    (1, datetime(2026, 9, 30, 23, 59, tzinfo=UTC)),
    (19, datetime(2026, 12, 1, tzinfo=UTC)),
]


def test_each_visit_is_one_row_with_its_contact_or_its_candidates(scratch: Any) -> None:
    people = [
        ("1", "0500000001", "a@example.org"),
        ("2", "0500000002", None),
        ("3", "0500000002", None),
    ]
    visits: list[Visit] = [
        (1, "050 000-00-01", None), (2, None, "a@example.org"),  # one contact, by either key
        (3, "0500000002", None), (4, "0500000002", None),  # two contacts with this phone
        (5, "0500000005", None), (6, "ext 1987", None),  # nobody in the CRM; not a phone
    ]  # fmt: skip
    load(scratch, people, visits)
    with scratch.cursor() as cur:
        cur.execute(
            "SELECT visit_id, client_id, state, contacts, phone_last_four"
            " FROM core.visit_clients ORDER BY 1"
        )
        assert cur.fetchall() == [
            ("1", "1", "unambiguous", ["1"], "0001"), ("2", "1", "unambiguous", ["1"], None),
            ("3", "3", "ambiguous", ["2", "3"], "0002"), ("4", "3", "ambiguous", ["2", "3"], "0002"),
            ("5", "5", "none", [], "0005"), ("6", "6", "none", [], None),
        ]  # fmt: skip


def accuracy(got: list[Link], matching: dict[str, Any]) -> dict[str, int]:
    """The links against the truth: how many clients of each kind, how many right, how many
    links name a contact the truth does not give that client, how many clients the links merged
    (a client the truth has that no link names) or split (a client the truth lacks)."""
    by_client: dict[int, list[Link]] = {}
    for link in got:
        by_client.setdefault(link[1], []).append(link)
    refs = {int(r) for r in (*matching["unambiguous"], *matching["ambiguous"], *matching["none"])}
    result = dict.fromkeys(
        ("unambiguous", "unambiguous_right", "ambiguous", "ambiguous_right", "none", "none_right"),
        0,
    )
    wrong_contacts = 0
    for ref, contact in matching["unambiguous"].items():
        result["unambiguous"] += 1
        mine = by_client.get(int(ref), [])
        result["unambiguous_right"] += bool(mine) and all(
            (state, person) == ("unambiguous", contact) for _, _, person, state in mine
        )
        wrong_contacts += sum(1 for _, _, person, _ in mine if person not in (contact, None))
    for ref, candidates in matching["ambiguous"].items():
        result["ambiguous"] += 1
        mine = by_client.get(int(ref), [])
        visit_ids = {v for v, *_ in mine}
        result["ambiguous_right"] += bool(mine) and all(
            sorted(p for v2, _, p, _ in mine if v2 == v) == sorted(candidates)
            and all(s == "ambiguous" for v2, _, _, s in mine if v2 == v)
            for v in visit_ids
        )
        wrong_contacts += sum(1 for _, _, person, _ in mine if person not in candidates)
    for ref in matching["none"]:
        result["none"] += 1
        mine = by_client.get(int(ref), [])
        result["none_right"] += bool(mine) and all(
            (state, person) == ("none", None) for _, _, person, state in mine
        )
    result["wrong_contacts"] = wrong_contacts
    result["merged_clients"] = len(refs - set(by_client))
    result["split_clients"] = len(set(by_client) - refs)
    return result


def load_world(conn: Any, seed: int, now: datetime) -> dict[str, Any]:
    """Both sides of the generated company in `scratch`: contacts as stand-ins, visits as the
    table dlt makes (raw.postgres_visits) translated by the demo's own visits.sql."""
    data = generate(seed, now)
    company = generate_company(seed, now)
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA core CASCADE; DROP SCHEMA raw CASCADE")
        cur.execute("CREATE SCHEMA core; CREATE SCHEMA raw")
        cur.execute("CREATE TABLE core.people (person_id text, phone text, email text)")
        cur.execute(
            "CREATE TABLE raw.postgres_visits (id bigint, client_name text, phone text, email text,"
            " starts_at timestamptz, type text, status text, changed_at timestamptz)"
        )
        cur.execute(VISITS_SQL)
        cur.execute(MATCH_SQL)
        cur.executemany(
            "INSERT INTO core.people VALUES (%s, %s, %s)",
            [(c.id, c.phone, c.email) for c in company.contacts],
        )
        cur.executemany(
            "INSERT INTO raw.postgres_visits VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            [
                tuple(v[c] for c in ("id", "client_name", "phone", "email", "starts_at", "type"))
                + (v["status"], v["changed_at"])
                for v in data["visits"]
            ],
        )
    return data


LINKS = "SELECT visit_id::bigint, client_id::bigint, person_id, state FROM core.person_links"


def core_visits(conn: Any) -> list[tuple[Any, ...]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT visit_id::bigint, client_name, phone, email, starts_at, type, status,"
            " last_changed_at FROM core.visits ORDER BY 1"
        )
        return list(cur.fetchall())


def generated(data: dict[str, Any]) -> list[tuple[Any, ...]]:
    keys = ("id", "client_name", "phone", "email", "starts_at", "type", "status", "changed_at")
    return [tuple(v[k] for k in keys) for v in sorted(data["visits"], key=lambda v: v["id"])]


@pytest.mark.parametrize(("seed", "now"), CASES, ids=[f"seed{s}" for s, _ in CASES])
def test_the_links_equal_the_generators_truth(scratch: Any, seed: int, now: datetime) -> None:
    data = load_world(scratch, seed, now)
    assert core_visits(scratch) == generated(data)  # the visits arrive as generated
    with scratch.cursor() as cur:
        cur.execute(LINKS)
        got = list(cur.fetchall())
    assert len(got) >= len(data["visits"]) and {v for v, *_ in got} == {
        v["id"] for v in data["visits"]
    }
    result = accuracy(got, data["truth"]["matching"])
    print(f"seed {seed} {now:%Y-%m-%d}: {result}")
    # the data has every kind, so that 100% is not of nothing
    assert result["unambiguous"] >= 8 and result["ambiguous"] >= 1 and result["none"] >= 3
    assert result["unambiguous_right"] == result["unambiguous"]  # 100% of the unambiguous
    assert result["ambiguous_right"] == result["ambiguous"]
    assert result["none_right"] == result["none"]
    assert result["wrong_contacts"] == result["merged_clients"] == result["split_clients"] == 0
    with scratch.cursor() as cur:  # every visit once, with the contacts of its links
        cur.execute(
            "SELECT visit_id::bigint, client_id::bigint, state, contacts FROM core.visit_clients"
        )
        one = {v: (c, s, people) for v, c, s, people in cur.fetchall()}
        assert cur.rowcount == len(one) == len(data["visits"])
    assert one == {v: (c, s, sorted(p for w, _, p, _ in got if w == v and p)) for v, c, _, s in got}


def test_the_accuracy_check_itself_sees_a_false_merge_and_a_missed_match() -> None:
    truth = {"unambiguous": {"1": "ann", "2": "bob"}, "ambiguous": {}, "none": [3]}
    right: list[Link] = [
        (1, 1, "ann", "unambiguous"),
        (2, 2, "bob", "unambiguous"),
        (3, 3, None, "none"),
    ]
    assert accuracy(right, truth)["unambiguous_right"] == 2
    merged: list[Link] = [
        (1, 1, "ann", "unambiguous"),
        (2, 1, "ann", "unambiguous"),
        (3, 3, None, "none"),
    ]
    assert accuracy(merged, truth)["merged_clients"] == 1
    assert accuracy(merged, truth)["wrong_contacts"] == 0
    missed: list[Link] = [(1, 1, None, "none"), (2, 2, "bob", "unambiguous"), (3, 3, None, "none")]
    assert accuracy(missed, truth)["unambiguous_right"] == 1
    swapped: list[Link] = [
        (1, 1, "bob", "unambiguous"),
        (2, 2, "bob", "unambiguous"),
        (3, 3, None, "none"),
    ]
    assert accuracy(swapped, truth)["wrong_contacts"] == 1


# --- volume -------------------------------------------------------------------------------------


def timed(conn: Any, query: str) -> tuple[float, Any]:
    best, answer = float("inf"), None
    for _ in range(3):
        started = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute(query)
            answer = cur.fetchall()
        best = min(best, time.perf_counter() - started)
    return best * 1000, answer


def test_the_links_of_a_large_company_come_in_seconds(scratch: Any) -> None:
    """20,000 contacts and 100,000 visits made by generate_series. A contact has a phone (two in
    three; every fifty-third shares the number of the one before) and an email (two in three). A
    visit has the national form of a phone (six in ten), else an upper-case email (two in ten),
    else nothing; the numbers run past the contacts', so some visits match nobody."""
    contacts, visits = 20_000, 100_000
    with scratch.cursor() as cur:
        cur.execute("SET statement_timeout = '20s'")  # a quadratic join ends red, not in minutes
        cur.execute("TRUNCATE core.people, core.visits")
        cur.execute(
            "INSERT INTO core.people SELECT i::text,"
            " CASE WHEN i %% 3 <> 0 THEN '+3800' || lpad(((i - (i %% 53 = 0)::int) * 7)::text, 8, '0') END,"
            " CASE WHEN i %% 3 <> 1 THEN 'p' || i || '@example.org' END"
            " FROM generate_series(1, %s) i",
            (contacts,),
        )
        cur.execute(
            "INSERT INTO core.visits SELECT v,"
            " CASE WHEN v %% 10 < 6 THEN '00' || lpad((((v %% 24000) + 1) * 7)::text, 8, '0') || ' ' END,"
            " CASE WHEN v %% 10 IN (6, 7) THEN upper('p' || ((v %% 24000) + 1) || '@example.org') END"
            " FROM generate_series(1, %s) v",
            (visits,),
        )
        cur.execute("ANALYZE core.people; ANALYZE core.visits")
    ms, answer = timed(
        scratch,
        "SELECT state, count(*), count(DISTINCT visit_id) FROM core.person_links GROUP BY 1",
    )
    print(
        f"person_links over {contacts} contacts and {visits} visits: {ms:.0f} ms, {sorted(answer)}"
    )
    states = {state: (n, visit_count) for state, n, visit_count in answer}
    assert set(states) == {"unambiguous", "ambiguous", "none"}  # every kind is in the data
    assert states["unambiguous"][0] > 10_000
    with scratch.cursor() as cur:
        cur.execute("SELECT count(DISTINCT visit_id) FROM core.person_links")
        assert cur.fetchone() == (visits,)
    assert ms < 10_000  # a quadratic join over these sizes takes minutes


def test_the_links_over_the_demos_size(scratch: Any) -> None:
    data = load_world(scratch, 1, NOW)
    ms, answer = timed(scratch, "SELECT count(*) FROM core.person_links")
    print(f"person_links over the demo ({len(data['visits'])} visits): {ms:.1f} ms")
    assert answer[0][0] >= len(data["visits"]) and ms < 1_000


# --- the real demo folder, both sources ---------------------------------------------------------

SOURCE_DB = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"  # the bookings database


@pytest.fixture
def bookings_url(test_database: None) -> Iterator[str]:
    """The bookings demo database of seed 1, in a database of this session's own."""
    server = MAINTENANCE_URL
    bookings_db.create_database(server, SOURCE_DB)
    url = bookings_db.database_url(server, SOURCE_DB)
    bookings_db.load_visits(url, generate(1, NOW)["visits"])
    yield url
    admin = psycopg2.connect(server)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(SOURCE_DB))
        )
    admin.close()


def demo_env(base: str, tmp_path: Path, **more: str) -> dict[str, str]:
    return {
        "SEAMJOIN_DEPLOYMENT": str(DEMO),
        "SEAMJOIN_DB_URL": SYNC_URL,
        "SEAMJOIN_HUBSPOT_TOKEN": TOKEN,
        "SEAMJOIN_HUBSPOT_BASE_URL": base,
        "SEAMJOIN_PIPELINES_DIR": str(tmp_path / "dlt"),
        **more,
    }


def sync_demo(env: dict[str, str], at: datetime = SYNC_AT) -> None:
    config = load_config(env)
    hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01)
    runs = sync.run(config, now_ms=int(at.timestamp() * 1000), hub=hub)
    assert all(r.ok for r in runs)


@pytest.fixture
def admin(test_database: None) -> Iterator[Any]:
    """The test database emptied and the roles made again, as test_layers does."""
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
    yield conn
    conn.close()


def test_the_demo_folder_with_both_sources_links_people(
    admin: Any, bookings_url: str, tmp_path: Path
) -> None:
    data = generate(1, NOW)
    state = HubSpotState.from_company(generate_company(1, NOW), NOW)
    with serve(state, TOKEN) as base:
        env = demo_env(base, tmp_path, SEAMJOIN_BOOKINGS_URL=bookings_url)
        sync_demo(env)
        # the core visits are the generated ones, as the sync wrote them
        assert core_visits(admin) == generated(data)
        admin.commit()  # its read must not hold the views while they are rebuilt
        got = rows(SYNC_URL, LINKS)
        result = accuracy(got, data["truth"]["matching"])
        print(f"demo folder, seed 1: {result}")
        assert result["unambiguous"] > 0 and result["ambiguous"] > 0 and result["none"] > 0
        assert result["unambiguous_right"] == result["unambiguous"]
        assert result["ambiguous_right"] == result["ambiguous"]
        assert result["none_right"] == result["none"]
        assert result["wrong_contacts"] == result["merged_clients"] == result["split_clients"] == 0
        # only the columns the questions and the matching need are read: not the address
        read = rows(
            SYNC_URL,
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw'"
            " AND table_name = 'postgres_visits' AND column_name NOT LIKE '\\_dlt\\_%%'",
        )
        assert sorted(c for (c,) in read) == sorted(
            ["id", "changed_at", "client_name", "phone", "email", "starts_at", "type", "status"]
        )
        # the build order: translation of the sources, the visits, the matching, the questions' views
        names = list(layers.sql_texts(load_config(env)))
        assert names == [
            "hubspot", "postgres", "translate/visits.sql", "match", "hubspot/business", "business",
            "questions/missed_visits.sql", "questions/repair_then_deal.sql",
            "questions/repeat_repairs.sql", "questions/stuck_deals.sql",
        ]  # fmt: skip
        # the MCP role reads neither the links nor their keys
        for relation in ("core.person_links", "core.match_keys", "core.visits", "core.people"):
            with pytest.raises(errors.InsufficientPrivilege):
                rows(MCP_URL, f"SELECT 1 FROM {relation}")

        # rows deleted from raw change the links at once: they are views
        before = {(v, p) for v, _, p, s in got if s == "unambiguous"}
        victim_ref, victim_contact = next(iter(data["truth"]["matching"]["unambiguous"].items()))
        with admin.cursor() as cur:
            cur.execute("DELETE FROM raw.hubspot_contacts WHERE id = %s", (victim_contact,))
        admin.commit()
        after = rows(SYNC_URL, "SELECT visit_id::bigint, person_id, state FROM core.person_links")
        gone = {(v, p) for v, p, s in after if s == "unambiguous"}
        assert before - gone and all(p != victim_contact for _, p, _ in after)
        assert {s for v, p, s in after if v == int(victim_ref)} == {"none"}
        with admin.cursor() as cur:
            cur.execute("DELETE FROM raw.postgres_visits WHERE id = %s", (int(victim_ref),))
        admin.commit()
        assert not rows(SYNC_URL, "SELECT 1 FROM core.person_links WHERE visit_id = %s", victim_ref)
        assert not rows(SYNC_URL, "SELECT 1 FROM core.visits WHERE visit_id = %s", victim_ref)


def test_the_layers_are_rebuilt_when_match_sql_changes(
    admin: Any, bookings_url: str, tmp_path: Path
) -> None:
    state = HubSpotState.from_company(generate_company(1, NOW), NOW)
    with serve(state, TOKEN) as base:
        env = demo_env(base, tmp_path, SEAMJOIN_BOOKINGS_URL=bookings_url)
        sync_demo(env)
        texts = layers.sql_texts(load_config(env))
        conn = psycopg2.connect(SYNC_URL)
        try:
            assert layers.build(conn, texts) is False
            # another country in the folder's setting is another SQL, applied at the next sync
            folder = tmp_path / "deployment"
            shutil.copytree(DEMO, folder)
            toml = folder / "seamjoin.toml"
            toml.write_text(toml.read_text().replace('country_code = "380"', 'country_code = "48"'))
            env["SEAMJOIN_DEPLOYMENT"] = str(folder)
            sync_demo(env)
            assert layers.build(conn, layers.sql_texts(load_config(env))) is False
            keys = rows(
                SYNC_URL, "SELECT phone_key FROM core.match_keys WHERE visit_id IS NOT NULL"
            )
            assert any(k and k.startswith("phone:+48") for (k,) in keys)
            assert layers.build(conn, {**texts, "match": texts["match"] + "\n-- changed\n"}) is True
        finally:
            conn.close()


def test_a_missing_bookings_url_stops_the_sync_naming_the_variable(
    admin: Any, tmp_path: Path
) -> None:
    state = HubSpotState.from_company(generate_company(1, NOW), NOW)
    with (
        serve(state, TOKEN) as base,
        pytest.raises(ConfigError, match="missing setting: SEAMJOIN_BOOKINGS_URL"),
    ):
        sync_demo(demo_env(base, tmp_path))
    assert rows(ADMIN_URL, "SELECT to_regclass('raw.hubspot_contacts')") == [
        (None,)
    ]  # nothing loaded


def test_a_deployment_with_one_source_builds_no_matching() -> None:
    from deployment import hubspot_only

    names = list(
        layers.sql_texts(
            load_config({"SEAMJOIN_DEPLOYMENT": str(hubspot_only()), "SEAMJOIN_DB_URL": SYNC_URL})
        )
    )
    assert names == ["hubspot", "hubspot/business", "business"]


@pytest.mark.parametrize(
    ("visits_sql", "says"),
    [
        (None, 'relation "core.visits" does not exist'),
        (VISITS_SQL.replace(" phone,", " phone AS phone_number,"), 'column "phone" does not exist'),
    ],
    ids=["no view", "another column name"],
)
def test_two_sources_without_the_visits_view_say_what_is_needed(
    admin: Any, bookings_url: str, tmp_path: Path, visits_sql: str | None, says: str
) -> None:
    folder = tmp_path / "deployment"
    (folder / "translate").mkdir(parents=True)
    (folder / "seamjoin.toml").write_text((DEMO / "seamjoin.toml").read_text())
    if visits_sql is not None:
        (folder / "translate" / "visits.sql").write_text(visits_sql)
    state = HubSpotState.from_company(generate_company(1, NOW), NOW)
    with (
        serve(state, TOKEN) as base,
        pytest.raises(ConfigError, match=r"needs a view core\.visits .*" + says),
    ):
        sync_demo(
            demo_env(
                base,
                tmp_path,
                SEAMJOIN_BOOKINGS_URL=bookings_url,
                SEAMJOIN_DEPLOYMENT=str(folder),
            )
        )
