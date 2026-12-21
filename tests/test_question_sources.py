"""A question over two sources: freshness and warnings come from each source on its own.

The question is made of two files in a temporary copy of the demo folder (HubSpot deals and the
bookings database's visits); it exists for this test only. The state of each source is set in
`meta.sync_runs`, which is where the sync writes it.
"""

import asyncio
import json
import logging
import shutil
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO, POSTGRES_SECTION
from mcp import Client
from test_layers import MCP_URL, NOW, TOKEN, rows
from test_matching import (  # noqa: F401 - fixtures
    SYNC_AT,
    admin,
    bookings_url,
    demo_env,
    sync_demo,
)

from seamjoin import sync
from seamjoin.config import load as load_config
from seamjoin.demo.bookings import generate
from seamjoin.demo.company import generate as generate_company
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.mcp.server import build_server

pytestmark = pytest.mark.db

SQL = """\
CREATE VIEW business.visit_totals AS SELECT count(*) AS visits FROM core.visits;
-- answer
SELECT d.deals, v.visits
FROM (SELECT count(*) AS deals FROM business.open_deals) d
CROSS JOIN business.visit_totals v
"""
TOML = """\
description = "Open deals and visits, from two sources."

[[sources]]
source = "hubspot"
object = "deals"
name = "HubSpot"
noun = "deal"

[[sources]]
source = "postgres"
object = "visits"
name = "Bookings"
noun = "visit"

[output]
rows = "totals"
item = "Totals"

[[output.fields]]
name = "deals"
type = "integer"

[[output.fields]]
name = "visits"
type = "integer"
"""
PROBLEMS = {  # the row the sync would write for that outcome
    "failed": "ok = false, error = 'RuntimeError'",
    "lost": "ok = false, lost = 2",
    "empty": "ok = false, refused_empty_source = true",
}
OBJECT = {"hubspot": "deals", "postgres": "visits"}
CALLED = {"hubspot": "HubSpot deals", "postgres": "Bookings visits"}


@pytest.fixture
def two_sources(admin: Any, bookings_url: str, tmp_path: Path) -> Iterator[tuple[Any, Any]]:
    """Both sources synced once; yields (call, set_state)."""
    folder = tmp_path / "deployment"
    shutil.copytree(DEMO, folder)
    (folder / "questions" / "deals_and_visits.sql").write_text(SQL)
    (folder / "questions" / "deals_and_visits.toml").write_text(TOML)
    state = HubSpotState.from_company(generate_company(1, NOW), NOW)
    with serve(state, TOKEN) as base:
        sync_demo(
            demo_env(
                base, tmp_path, SEAMJOIN_BOOKINGS_URL=bookings_url, SEAMJOIN_DEPLOYMENT=str(folder)
            )
        )
    admin.commit()
    server = build_server(folder)

    def call(name: str = "deals_and_visits") -> Any:
        async def go() -> Any:
            async with Client(server) as c:
                return await c.call_tool(name, {})

        return asyncio.run(go())

    def set_state(source: str, assignment: str) -> int:
        """A sync after the first one, with this outcome: a new row, as the sync writes it; its id."""
        with admin.cursor() as cur:
            cur.execute(
                "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count,"
                " deleted, lost, lost_ids, refused_empty_source, ok, error)"
                " SELECT source, object, as_of, source_count, raw_count, deleted, lost, lost_ids,"
                " refused_empty_source, ok, error FROM meta.sync_runs WHERE source = %s"
                " AND object = %s ORDER BY id DESC LIMIT 1",
                (source, OBJECT[source]),
            )
            cur.execute(
                f"UPDATE meta.sync_runs SET {assignment} WHERE id = (SELECT max(id)"
                " FROM meta.sync_runs WHERE source = %s AND object = %s)",
                (source, OBJECT[source]),
            )
            cur.execute("SELECT max(id) FROM meta.sync_runs")
            row = cur.fetchone()[0]
        admin.commit()
        return int(row)

    yield call, set_state


@pytest.fixture(autouse=True)
def mcp_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)


def as_of(source: str) -> datetime:
    got = rows(
        MCP_URL,
        "SELECT as_of FROM business.freshness WHERE source = %s AND object = %s",
        source,
        OBJECT[source],
    )
    return got[0][0]  # type: ignore[no-any-return]


def test_a_view_of_the_question_joins_both_sources(two_sources: tuple[Any, Any]) -> None:
    call, _ = two_sources
    a = call().structured_content
    assert a["warning"] is None
    assert a["totals"] == [
        {
            "deals": rows(MCP_URL, "SELECT count(*) FROM business.open_deals")[0][0],
            "visits": len(generate(1, NOW)["visits"]),
        }
    ]


@pytest.mark.parametrize("earlier", ["hubspot", "postgres"])
def test_data_as_of_is_the_earliest_of_the_sources(
    two_sources: tuple[Any, Any], admin: Any, earlier: str
) -> None:
    call, _ = two_sources
    other = "postgres" if earlier == "hubspot" else "hubspot"

    def shift(source: str, days: int) -> None:
        with admin.cursor() as cur:  # every row: freshness takes the latest finished check
            cur.execute(
                "UPDATE meta.sync_runs SET as_of = as_of - make_interval(days => %s)"
                " WHERE source = %s AND object = %s",
                (days, source, OBJECT[source]),
            )
        admin.commit()

    assert as_of("hubspot") == as_of("postgres")
    shift(earlier, 2)
    a = call().structured_content
    assert datetime.fromisoformat(a["data_as_of"]) == as_of(earlier) < as_of(other)
    shift(other, 5)
    assert datetime.fromisoformat(call().structured_content["data_as_of"]) == as_of(other)


def test_a_problem_of_one_source_is_a_warning_naming_that_source_only(
    two_sources: tuple[Any, Any], admin: Any
) -> None:
    call, set_state = two_sources  # one sync, then each case on top of it, and taken away
    for source, obj in OBJECT.items():
        other = "postgres" if source == "hubspot" else "hubspot"
        name = "HubSpot" if source == "hubspot" else "Bookings"
        noun = "deal" if source == "hubspot" else "visit"
        for problem, assignment in PROBLEMS.items():
            row = set_state(source, assignment)
            warning = call().structured_content["warning"]
            case = f"{source} {problem}: {warning}"
            assert warning.startswith(f"{CALLED[source]}: "), case
            assert CALLED[other] not in warning and warning.count(": ") == 1, case
            if problem == "failed":
                assert "failed (RuntimeError)" in warning, case
            elif problem == "lost":
                assert f"found 2 {name} {noun}(s) missing" in warning, case
            else:
                assert f"{name} listed no {obj} at all" in warning, case
            with admin.cursor() as cur:
                cur.execute("DELETE FROM meta.sync_runs WHERE id = %s", (row,))
            admin.commit()
            assert call().structured_content["warning"] is None, case


def test_a_problem_in_both_sources_gives_both_warnings_in_the_order_of_the_file(
    two_sources: tuple[Any, Any],
) -> None:
    call, set_state = two_sources
    set_state("postgres", PROBLEMS["lost"])
    set_state("hubspot", PROBLEMS["failed"])
    warning = call().structured_content["warning"]
    assert warning.index("HubSpot deals: ") < warning.index("Bookings visits: ")


@pytest.mark.parametrize("source", ["hubspot", "postgres"])
def test_a_source_that_never_finished_a_sync_is_refused_naming_it(
    two_sources: tuple[Any, Any], admin: Any, source: str, caplog: pytest.LogCaptureFixture
) -> None:
    call, _ = two_sources
    with admin.cursor() as cur:
        cur.execute(
            "DELETE FROM meta.sync_runs WHERE source = %s AND object = %s", (source, OBJECT[source])
        )
    admin.commit()
    with caplog.at_level(logging.INFO, logger="seamjoin.audit"):
        out = call()
    assert out.is_error
    assert (
        f"No sync has finished yet for {CALLED[source]}, so there is no data."
        in out.content[0].text
    )
    other = "postgres" if source == "hubspot" else "hubspot"
    assert CALLED[other] not in out.content[0].text
    assert json.loads(caplog.records[-1].getMessage())["outcome"] == "refused"


@pytest.mark.parametrize("source", ["hubspot", "postgres"])
def test_a_source_with_only_failed_syncs_is_refused_too(
    two_sources: tuple[Any, Any], admin: Any, source: str
) -> None:
    call, _ = two_sources
    with admin.cursor() as cur:
        cur.execute(
            "UPDATE meta.sync_runs SET error = 'RuntimeError', ok = false WHERE source = %s AND object = %s",
            (source, OBJECT[source]),
        )
    admin.commit()
    out = call()
    assert out.is_error and f"for {CALLED[source]}," in out.content[0].text


def test_a_question_over_one_of_the_sources_ignores_the_other(
    two_sources: tuple[Any, Any], admin: Any
) -> None:
    call, _ = two_sources
    with admin.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs WHERE source = 'postgres'")
    admin.commit()
    assert call("deals_and_visits").is_error
    out = call("stale_deals")
    assert not out.is_error and out.structured_content["warning"] is None


def test_a_deployment_with_only_postgres_answers_its_question(
    admin: Any, bookings_url: str, tmp_path: Path
) -> None:
    text = (DEMO / "seamjoin.toml").read_text()
    section = POSTGRES_SECTION + text.split(POSTGRES_SECTION)[1].split("\n[phones]")[0]
    folder = tmp_path / "deployment"
    (folder / "translate").mkdir(parents=True)
    (folder / "questions").mkdir()
    (folder / "seamjoin.toml").write_text(
        'timezone = "Europe/Kyiv"\n' + section.replace("[postgres.visits]", "[postgres.visits2]")
    )
    source = psycopg2.connect(bookings_url)
    with source, source.cursor() as cur:  # a digit in the table's name, as clients have them
        cur.execute("ALTER TABLE visits RENAME TO visits2")
    source.close()
    visits = (DEMO / "translate" / "visits.sql").read_text()
    (folder / "translate" / "visits.sql").write_text(visits.replace("_visits;", "_visits2;"))
    head, tail = TOML.split("[[sources]]", 1)[0], TOML.split("[[sources]]", 2)[2]
    toml = f"{head}[[sources]]{tail}".replace('object = "visits"', 'object = "visits2"')
    toml = toml.replace('\n[[output.fields]]\nname = "deals"\ntype = "integer"\n', "")
    (folder / "questions" / "visits.toml").write_text(toml)
    (folder / "questions" / "visits.sql").write_text(
        SQL.split("-- answer")[0] + "-- answer\nSELECT visits FROM business.visit_totals\n"
    )
    env = demo_env("", tmp_path, SEAMJOIN_BOOKINGS_URL=bookings_url)
    at = int(SYNC_AT.timestamp() * 1000)
    runs = sync.run(load_config({**env, "SEAMJOIN_DEPLOYMENT": str(folder)}), now_ms=at)
    assert [(r.source, r.object, r.ok) for r in runs] == [("postgres", "visits2", True)]

    async def go() -> Any:
        async with Client(build_server(folder)) as c:
            return (await c.call_tool("visits", {})).structured_content

    a = asyncio.run(go())
    assert a["warning"] is None and a["totals"] == [{"visits": len(generate(1, NOW)["visits"])}]
    views = "SELECT viewname FROM pg_views WHERE schemaname = 'business' ORDER BY 1"
    assert rows(MCP_URL, views) == [("freshness",), ("visit_totals",)]
