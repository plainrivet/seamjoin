"""The tool `describe`: the questions of the folder and how fresh each source is.

Sources are set in `meta.sync_runs`, where the sync writes them: hubspot by a real sync of the
HubSpot-only demo folder, postgres by a row written here (no bookings database is needed: the
tool reads no data). A second question, over both sources, is added to a copy of the demo folder.
"""

import asyncio
import json
import logging
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from deployment import DEMO, hubspot_only, server
from mcp import Client
from test_layers import (
    COMPANY,
    MCP_URL,
    NOW,
    SYNC_AT,
    admin,
    blind,
    config,
    run,
    state,
)

from seamjoin import questions
from seamjoin.config import Config, ConfigError, read_settings
from seamjoin.mcp import server as srv
from seamjoin.mcp.server import build_server

pytestmark = pytest.mark.db
FIXTURES = (admin, config, state)  # used below by name only: pytest finds them here

SQL = "-- answer\nSELECT %(limit)s AS n\n"
TOML = """\
description = '''
Deals and visits, together, e.g. for one client. Nothing else.

Another paragraph.'''

[parameters.limit]
type = "integer"
default = 5
min = 1
max = 50
description = "How many."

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
name = "n"
type = "integer"
"""
HUBSPOT_ONLY = TOML.replace(
    '[[sources]]\nsource = "postgres"\nobject = "visits"\nname = "Bookings"\nnoun = "visit"\n\n', ""
)
assert "postgres" not in HUBSPOT_ONLY
PROBLEMS = {
    "failed": "ok = false, error = 'RuntimeError'",
    "lost": "ok = false, lost = 2",
    "empty": "ok = false, refused_empty_source = true",
}
OBJECT = {"hubspot": "deals", "postgres": "visits"}


@pytest.fixture(autouse=True)
def mcp_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)


def folder_with(tmp_path: Path, base: Path, **questions: tuple[str, str]) -> Path:
    folder = tmp_path / "deployment"
    shutil.copytree(base, folder, ignore=shutil.ignore_patterns(".env"))
    for name, (sql, toml) in questions.items():
        (folder / "questions" / f"{name}.sql").write_text(sql)
        (folder / "questions" / f"{name}.toml").write_text(toml)
    return folder


SOURCE = {"HubSpot deals": "hubspot", "Bookings visits": "postgres"}


def both(tmp_path: Path) -> Any:
    """The demo's two sources, with stale_deals and one question over both."""
    folder = folder_with(tmp_path, DEMO, deals_and_visits=(SQL, TOML))
    for path in (folder / "questions").iterdir():
        if path.stem not in ("stale_deals", "deals_and_visits"):
            path.unlink()
    synced = questions.fingerprint(hubspot_only(), read_settings(hubspot_only()))
    with patch.object(srv, "fingerprint", lambda *_: synced):  # as if this folder had been synced
        return build_server(folder)


def describe(target: Any, **args: Any) -> Any:
    async def go() -> Any:
        async with Client(target) as c:
            return await c.call_tool("describe", args)

    return asyncio.run(go())


def sources(target: Any) -> dict[str, dict[str, Any]]:
    out = describe(target)
    assert not out.is_error
    return {SOURCE[s["source"]]: s for s in out.structured_content["sources"]}


def add_postgres(admin: Any, assignment: str = "ok = true") -> None:
    with admin.cursor() as cur:
        cur.execute(
            "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count, deleted,"
            " lost, lost_ids, refused_empty_source, ok) VALUES ('postgres', 'visits', %s, 0, 0, 0,"
            " 0, '{}', false, true)",
            (NOW,),
        )
        cur.execute(
            f"UPDATE meta.sync_runs SET {assignment} WHERE id = (SELECT max(id) FROM"
            " meta.sync_runs WHERE source = 'postgres')"
        )
    admin.commit()


def forget(admin: Any, source: str) -> None:
    with admin.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs WHERE source = %s", (source,))
    admin.commit()


def test_the_list_is_the_files_of_the_folder(config: Config, tmp_path: Path) -> None:
    run(config)
    out = describe(server()).structured_content
    assert [q["name"] for q in out["questions"]] == ["stale_deals"]
    (stale,) = out["questions"]
    assert stale["parameters"] == {"days": {"default": 30, "min": 1, "max": 3650}}
    assert stale["about"].startswith("Open HubSpot deals with no change for more than `days`")
    assert stale["about"].endswith("such a count is not in the output.")  # the whole paragraph
    assert stale["sources"] == ["HubSpot deals"]
    grown = folder_with(tmp_path, hubspot_only(), deals_and_visits=(SQL, HUBSPOT_ONLY))
    got = describe(build_server(grown)).structured_content["questions"]
    assert [q["name"] for q in got] == ["deals_and_visits", "stale_deals"]
    assert got[0]["about"] == "Deals and visits, together, e.g. for one client. Nothing else."
    assert got[0]["sources"] == ["HubSpot deals"]
    assert got[0]["parameters"] == {"limit": {"default": 5, "min": 1, "max": 50}}
    (grown / "questions" / "stale_deals.sql").unlink()
    (grown / "questions" / "stale_deals.toml").unlink()
    got = describe(build_server(grown)).structured_content["questions"]
    assert [q["name"] for q in got] == ["deals_and_visits"]


def test_each_source_has_its_data_time(config: Config, tmp_path: Path, admin: Any) -> None:
    run(config)
    add_postgres(admin)
    got = sources(both(tmp_path))
    assert set(got) == {"hubspot", "postgres"}
    for s in got.values():
        assert datetime.fromisoformat(s["data_as_of"]) == NOW and s["warning"] is None
        assert s["data_as_of"].endswith("Z")  # UTC


@pytest.mark.parametrize("source", ["hubspot", "postgres"])
@pytest.mark.parametrize("problem", PROBLEMS)
def test_each_problem_of_each_source_is_its_warning(
    config: Config, tmp_path: Path, admin: Any, source: str, problem: str
) -> None:
    run(config)
    add_postgres(admin)
    other = "postgres" if source == "hubspot" else "hubspot"
    with admin.cursor() as cur:
        cur.execute(
            "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count, deleted,"
            " lost, lost_ids, refused_empty_source, ok, error) SELECT source, object, as_of,"
            " source_count, raw_count, deleted, lost, lost_ids, refused_empty_source, ok, error"
            " FROM meta.sync_runs WHERE source = %s ORDER BY id DESC LIMIT 1",
            (source,),
        )
        cur.execute(
            f"UPDATE meta.sync_runs SET {PROBLEMS[problem]} WHERE id = (SELECT max(id)"
            " FROM meta.sync_runs WHERE source = %s)",
            (source,),
        )
    admin.commit()
    got = sources(both(tmp_path))
    name, noun = ("HubSpot", "deal") if source == "hubspot" else ("Bookings", "visit")
    text = got[source]["warning"]
    expected = {
        "failed": "The last sync failed (RuntimeError). Changes after the data time",
        "lost": f"found 2 {name} {noun}(s) missing from or outdated",
        "empty": f"{name} listed no {OBJECT[source]} at all",
    }[problem]
    assert expected in text and not text.startswith(name)  # no prefix: it is the source's own
    assert got[source]["warning"] == srv._warning(
        srv.Source(source=source, object=OBJECT[source], name=name, noun=noun),
        2 if problem == "lost" else 0,
        problem == "empty",
        "RuntimeError" if problem == "failed" else None,
    )
    assert got[other]["warning"] is None and got[source]["data_as_of"] is not None


def test_a_hubspot_warning_is_the_text_of_the_question(
    config: Config, admin: Any, tmp_path: Path
) -> None:
    from seamjoin import sync
    from seamjoin.connectors.hubspot import HubSpot

    run(config)
    deal = min(d.id for d in COMPANY.deals if not d.archived)
    with admin.cursor() as cur:
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (deal,))
    admin.commit()
    hub = blind(HubSpot(config, search_interval_s=0, backoff_factor=0.01), deal)
    sync.run(config, now_ms=int(SYNC_AT.timestamp() * 1000), hub=hub)

    async def go() -> Any:
        async with Client(server()) as c:
            return (await c.call_tool("stale_deals", {})).structured_content["warning"]

    asked = asyncio.run(go())
    assert asked and "missing" in asked
    assert sources(server())["hubspot"]["warning"] == asked


@pytest.mark.parametrize("never", ["hubspot", "postgres"])
def test_a_source_that_never_synced_is_shown_so(
    config: Config, tmp_path: Path, admin: Any, never: str
) -> None:
    run(config)
    add_postgres(admin)
    forget(admin, never)
    got = sources(both(tmp_path))
    other = "postgres" if never == "hubspot" else "hubspot"
    assert got[never]["data_as_of"] is None and got[never]["warning"] == srv.NO_SYNC
    assert got[other]["data_as_of"] is not None and got[other]["warning"] is None


def test_a_source_with_only_failed_syncs_is_never_synced(
    config: Config, tmp_path: Path, admin: Any
) -> None:
    run(config)
    add_postgres(admin, "ok = false, error = 'RuntimeError'")
    with admin.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs WHERE source = 'postgres' AND error IS NULL")
    admin.commit()
    got = sources(both(tmp_path))["postgres"]
    assert got["data_as_of"] is None and got["warning"] == srv.NO_SYNC


def test_before_the_first_sync_it_still_answers(admin: Any, tmp_path: Path) -> None:
    out = describe(both(tmp_path))  # no views exist: business.freshness is not there
    assert not out.is_error
    got = out.structured_content
    assert [q["name"] for q in got["questions"]] == ["deals_and_visits", "stale_deals"]
    assert {s["source"]: (s["data_as_of"], s["warning"]) for s in got["sources"]} == dict.fromkeys(
        SOURCE, (None, srv.NO_SYNC)
    )


def test_the_database_down_is_a_plain_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="seamjoin.audit")
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", "postgresql://seamjoin_mcp:pw-secret@127.0.0.1:1/x")
    out = describe(server())
    text = out.content[0].text
    assert out.is_error and "database did not answer (OperationalError)" in text
    assert "pw-secret" not in text and "127.0.0.1" not in text
    assert audit(caplog)[-1]["outcome"] == "database:OperationalError"


def test_an_error_carries_no_exception_text(
    config: Config, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)

    def broken(*_: Any) -> None:
        raise RuntimeError("secret deal name")

    monkeypatch.setattr(srv, "_fresh", broken)
    caplog.set_level(logging.INFO, logger="seamjoin.audit")
    out = describe(server())
    assert out.is_error and "RuntimeError" in out.content[0].text
    assert "secret deal name" not in out.content[0].text + caplog.text
    assert audit(caplog)[-1]["outcome"] == "error:RuntimeError"


def audit(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [json.loads(r.getMessage()) for r in caplog.records if r.name == "seamjoin.audit"]


def test_it_writes_the_same_audit_line(config: Config, caplog: pytest.LogCaptureFixture) -> None:
    run(config)
    with caplog.at_level(logging.INFO, logger="seamjoin.audit"):
        describe(server())
    (line,) = audit(caplog)
    assert (line["tool"], line["args"], line["rows"], line["outcome"]) == ("describe", {}, 1, "ok")
    assert set(line) == {"tool", "args", "rows", "ms", "outcome"}


def test_an_unknown_argument_is_refused(config: Config, caplog: pytest.LogCaptureFixture) -> None:
    run(config)
    out = describe(server(), days=1)
    assert out.is_error and "not an argument of it: days" in out.content[0].text


def test_the_tool_is_read_only_and_listed() -> None:
    async def go() -> Any:
        async with Client(server()) as c:
            return {t.name: t for t in (await c.list_tools()).tools}

    tools = asyncio.run(go())
    assert set(tools) == {"describe", "stale_deals"}
    assert tools["describe"].input_schema["properties"] == {}
    assert tools["describe"].annotations.read_only_hint is True


def test_a_question_file_named_describe_is_refused(tmp_path: Path) -> None:
    folder = folder_with(tmp_path, hubspot_only(), describe=(SQL, TOML))
    with pytest.raises(ConfigError, match=r"questions/describe\.toml: the name describe"):
        build_server(folder)


def test_the_instructions_name_the_sources_of_the_folder(tmp_path: Path) -> None:
    text = both(tmp_path).instructions
    assert text.count("HubSpot") == 1 and text.count("Bookings") == 1
    assert "HubSpot and Bookings data" in text
    one = server().instructions
    assert "HubSpot data" in one and "Bookings" not in one
    for kept in ("knows only what its tools describe", "say seamjoin does not know it"):
        assert kept in text and kept in one
    assert "name the nearest question" in text and "name the nearest question" in one
    assert "{" not in text and "deals" not in one.split("HubSpot")[0]


@pytest.mark.parametrize(
    ("old", "new", "said"),
    [
        ('name = "HubSpot"', 'name = "Hubspot"', "calls hubspot 'HubSpot', another"),
        ('noun = "deal"', 'noun = "offer"', "calls hubspot.deals 'deal', another"),
    ],
)
def test_two_questions_call_one_source_the_same(
    tmp_path: Path, old: str, new: str, said: str
) -> None:
    assert old in HUBSPOT_ONLY
    folder = folder_with(tmp_path, hubspot_only(), other=(SQL, HUBSPOT_ONLY.replace(old, new)))
    with pytest.raises(ConfigError, match=rf"questions/stale_deals\.toml: {said}"):
        build_server(folder)
