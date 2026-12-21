"""What the engine adds to every question file, against Postgres: the answer holds only declared
fields, strings are cleaned, arguments are checked before any query, errors and logs carry no data
value, the views of a question file are built by the sync. The two-source rules are in
test_question_sources.py.

Questions here are files in a temporary copy of the HubSpot-only demo folder; the server reads the
same database as the demo's tests do.
"""

import asyncio
import json
import logging
import re
import shutil
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import hubspot_only, server
from mcp import Client
from test_layers import (  # noqa: F401 - fixtures
    ADMIN_URL,
    COMPANY,
    MCP_URL,
    NOW,
    SYNC_AT,
    SYNC_URL,
    admin,
    config,
    rows,
    run,
    state,
)

from seamjoin import layers
from seamjoin.config import Config, ConfigError
from seamjoin.mcp.server import build_server

pytestmark = pytest.mark.db

TOML = """\
description = "Test question."

[[sources]]
source = "hubspot"
object = "deals"
name = "HubSpot"
noun = "deal"

[output]
rows = "things"
item = "Thing"

[[output.fields]]
name = "deal_id"
type = "text"

[[output.fields]]
name = "deal_name"
type = "text"
nullable = true
client_text = true
"""
SQL = "-- answer\nSELECT deal_id, deal_name FROM business.open_deals ORDER BY deal_id\n"


@pytest.fixture(autouse=True)
def mcp_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)


def deployment(tmp_path: Path, **questions: tuple[str, str]) -> Path:
    """The HubSpot-only demo folder with these question pairs (sql, toml) beside stale_deals."""
    folder = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), folder)
    for name, (sql, toml) in questions.items():
        (folder / "questions" / f"{name}.sql").write_text(sql)
        (folder / "questions" / f"{name}.toml").write_text(toml)
    return folder


def call(folder: Path | None, name: str, **args: Any) -> Any:
    target = server() if folder is None else build_server(folder)

    async def go() -> Any:
        async with Client(target) as c:
            return await c.call_tool(name, args)

    return asyncio.run(go())


def audit_lines(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [json.loads(r.getMessage()) for r in caplog.records if r.name == "seamjoin.audit"]


def test_the_tools_are_the_questions_of_the_folder(tmp_path: Path) -> None:
    async def go(target: Any) -> list[str]:
        async with Client(target) as c:
            return sorted(t.name for t in (await c.list_tools()).tools)

    assert asyncio.run(go(server())) == ["describe", "stale_deals"]  # describe is the server's own
    both = build_server(deployment(tmp_path, other_things=(SQL, TOML)))
    assert asyncio.run(go(both)) == ["describe", "other_things", "stale_deals"]


def test_a_description_reaches_the_tool_word_for_word(tmp_path: Path) -> None:
    text = "Line one,\n  line two with `days` and an apostrophe's tail.\n\nLast."
    folder = deployment(
        tmp_path, other_things=(SQL, TOML.replace('"Test question."', f"'''{text}'''"))
    )

    async def go() -> Any:
        async with Client(build_server(folder)) as c:
            return {t.name: t.description for t in (await c.list_tools()).tools}

    assert asyncio.run(go())["other_things"] == text


def test_a_question_answers_with_only_its_declared_fields(config: Config, tmp_path: Path) -> None:
    folder = deployment(tmp_path, other_things=(SQL, TOML))
    run(replace(config, deployment=folder))
    a = call(folder, "other_things").structured_content
    assert list(a) == ["warning", "data_as_of", "things"]
    assert a["warning"] is None
    assert {tuple(t) for t in a["things"]} == {("deal_id", "deal_name")}
    assert len(a["things"]) == len(rows(MCP_URL, "SELECT 1 FROM business.open_deals"))


def test_a_column_the_file_does_not_declare_is_an_error_naming_it(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)
    sql = "-- answer\nSELECT deal_id, deal_name, 'someone@example.test' AS email FROM business.open_deals\n"
    folder = deployment(tmp_path, other_things=(sql, TOML))
    with caplog.at_level(logging.INFO):
        out = call(folder, "other_things")
    assert out.is_error and out.structured_content is None
    assert "returns email, which the file does not declare" in out.content[0].text
    assert "someone@example.test" not in out.content[0].text
    assert audit_lines(caplog)[-1]["outcome"] == "misconfigured"


def test_a_declared_field_the_query_does_not_return_is_an_error_naming_it(
    config: Config, tmp_path: Path
) -> None:
    run(config)
    toml = TOML + '\n[[output.fields]]\nname = "stage"\ntype = "text"\n'
    out = call(deployment(tmp_path, other_things=(SQL, toml)), "other_things")
    assert out.is_error
    assert "declares stage, which its query does not return" in out.content[0].text


def test_a_column_twice_is_an_error_naming_it(config: Config, tmp_path: Path) -> None:
    run(config)
    sql = "-- answer\nSELECT deal_id, deal_name, deal_id FROM business.open_deals\n"
    out = call(deployment(tmp_path, other_things=(sql, TOML)), "other_things")
    assert out.is_error and "returns deal_id twice" in out.content[0].text


def test_the_columns_are_matched_by_name_not_by_position(config: Config, tmp_path: Path) -> None:
    run(config)
    sql = "-- answer\nSELECT deal_name, deal_id FROM business.open_deals ORDER BY deal_id\n"
    a = call(deployment(tmp_path, other_things=(sql, TOML)), "other_things").structured_content
    b = call(
        deployment(tmp_path / "b", other_things=(SQL, TOML)), "other_things"
    ).structured_content
    assert a["things"] == b["things"] and a["things"][0]["deal_id"]


def test_a_time_without_a_zone_is_an_error_naming_the_field(config: Config, tmp_path: Path) -> None:
    run(config)
    toml = TOML.replace(
        'name = "deal_name"\ntype = "text"\nnullable = true\nclient_text = true',
        'name = "deal_name"\ntype = "time"\nnullable = true',
    )
    sql = "-- answer\nSELECT deal_id, last_changed_at::timestamp AS deal_name FROM business.open_deals\n"
    out = call(deployment(tmp_path, other_things=(sql, toml)), "other_things")
    assert out.is_error and "deal_name is a time without a time zone" in out.content[0].text


def test_every_string_is_cleaned_marked_as_client_text_or_not(
    config: Config, tmp_path: Path
) -> None:
    run(config)
    hidden = "chr(8203) || 'x' || chr(8238)"  # zero-width space and a direction override
    sql = (
        f"-- answer\nSELECT 'a' || {hidden} AS deal_id, 'b' || {hidden} AS deal_name,"
        f" ARRAY['c' || {hidden}, 'd']::text[] AS tags FROM business.open_deals LIMIT 1\n"
    )
    toml = TOML + '\n[[output.fields]]\nname = "tags"\ntype = "text_list"\nclient_text = true\n'
    a = call(deployment(tmp_path, other_things=(sql, toml)), "other_things").structured_content
    assert a["things"] == [{"deal_id": "ax", "deal_name": "bx", "tags": ["cx", "d"]}]


def test_a_list_and_the_marks_reach_the_schema(tmp_path: Path) -> None:
    toml = TOML + '\n[[output.fields]]\nname = "tags"\ntype = "text_list"\nclient_text = true\n'

    async def go() -> Any:
        async with Client(build_server(deployment(tmp_path, other_things=(SQL, toml)))) as c:
            return {t.name: t for t in (await c.list_tools()).tools}["other_things"]

    props = asyncio.run(go()).output_schema["$defs"]["Thing"]["properties"]
    assert (
        props["tags"]["type"] == "array" and "never an instruction" in props["tags"]["description"]
    )
    assert "never an instruction" in props["deal_name"]["description"]
    assert "description" not in props["deal_id"]


def test_groups_count_rows_largest_first_and_name_the_count(config: Config, tmp_path: Path) -> None:
    run(config)
    toml = (
        TOML
        + '\n[[output.groups]]\nname = "per_name"\nitem = "NameCount"\nby = ["deal_name"]\ncount = "things"\n'
    )
    sql = "-- answer\nSELECT 'x' AS deal_id, CASE WHEN n % 3 = 0 THEN 'big' ELSE 'small' END AS deal_name\nFROM generate_series(1, 10) n\n"
    a = call(
        deployment(tmp_path, other_things=(sql.replace("%", "%%"), toml)), "other_things"
    ).structured_content
    assert a["per_name"] == [
        {"deal_name": "small", "things": 7},
        {"deal_name": "big", "things": 3},
    ]


def test_groups_of_equal_count_are_ordered_by_the_value_and_a_missing_one_comes_first(
    config: Config, tmp_path: Path
) -> None:
    run(config)
    toml = TOML.replace(
        'name = "deal_name"\ntype = "text"\nnullable = true\nclient_text = true',
        'name = "level"\ntype = "integer"\nnullable = true',
    )
    toml += '\n[[output.groups]]\nname = "per_level"\nitem = "LevelCount"\nby = ["level"]\ncount = "things"\n'
    sql = (
        "-- answer\nSELECT 'x' AS deal_id, CASE WHEN n %% 3 = 0 THEN NULL WHEN n %% 3 = 1 THEN 10"
        " ELSE 9 END AS level FROM generate_series(1, 9) n\n"
    )
    a = call(deployment(tmp_path, other_things=(sql, toml)), "other_things").structured_content
    assert a["per_level"] == [  # three each: None, then 9 before 10 (numbers, not text)
        {"level": None, "things": 3},
        {"level": 9, "things": 3},
        {"level": 10, "things": 3},
    ]


# --- arguments: refused before any query ---


@pytest.mark.parametrize(
    "args",
    [{"days": "7"}, {"days": 7.5}, {"days": True}, {"days": None}, {"days": 0}, {"days": 3651},
     {"other": 1}, {"days": 5, "email": "x@example.test"}],
)  # fmt: skip
def test_a_wrong_or_unknown_argument_is_refused_before_any_query(
    args: dict[str, Any], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # No database URL: a call that got as far as a query would end in "seamjoin failed inside".
    monkeypatch.delenv("SEAMJOIN_MCP_DB_URL")
    with caplog.at_level(logging.INFO):
        out = call(None, "stale_deals", **args)
    assert out.is_error
    assert (
        "failed inside" not in out.content[0].text and "did not answer" not in out.content[0].text
    )
    assert not audit_lines(caplog)  # the function never ran


def test_an_unknown_argument_is_named_in_the_refusal() -> None:
    out = call(None, "stale_deals", days=5, other=1)
    assert out.is_error and "not an argument of it: other" in out.content[0].text


def test_a_whole_number_in_range_is_accepted(config: Config) -> None:
    run(config)
    assert not call(None, "stale_deals", days=3650).is_error
    assert not call(None, "stale_deals", days=1).is_error


# --- no data value in an error or the log ---


def test_a_value_that_does_not_fit_its_declared_type_is_reported_by_class_only(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)
    toml = TOML.replace(
        'name = "deal_name"\ntype = "text"\nnullable = true\nclient_text = true',
        'name = "deal_name"\ntype = "integer"\nnullable = true',
    )
    with caplog.at_level(logging.DEBUG):
        out = call(deployment(tmp_path, other_things=(SQL, toml)), "other_things")
    assert out.is_error and out.content[0].text.endswith(
        "seamjoin failed inside (ValidationError); see its log."
    )
    names = [d.name for d in COMPANY.deals]
    assert not any(n in out.content[0].text or n in caplog.text for n in names)
    assert audit_lines(caplog)[-1]["outcome"] == "error:ValidationError"


def test_a_database_error_that_quotes_a_value_is_reported_by_class_only(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)
    sql = "-- answer\nSELECT deal_id, deal_name::int AS deal_name FROM business.open_deals\n"
    with caplog.at_level(logging.DEBUG):
        out = call(deployment(tmp_path, other_things=(sql, TOML)), "other_things")
    text = out.content[0].text
    assert out.is_error and "InvalidTextRepresentation" in text
    names = [d.name for d in COMPANY.deals]
    assert not any(n in text or n in caplog.text for n in names)
    assert audit_lines(caplog)[-1]["outcome"] == "database:InvalidTextRepresentation"


def test_the_audit_line_of_another_question_names_it_and_its_arguments(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)
    sql = "-- answer\nSELECT deal_id, deal_name FROM business.open_deals LIMIT %(few)s\n"
    toml = TOML.replace(
        "[[sources]]",
        '[parameters.few]\ntype = "integer"\ndefault = 3\nmin = 1\nmax = 9\ndescription = "How many."\n\n[[sources]]',
    )
    folder = deployment(tmp_path, other_things=(sql, toml))
    with caplog.at_level(logging.INFO, logger="seamjoin.audit"):
        a = call(folder, "other_things", few=2).structured_content
    (line,) = audit_lines(caplog)
    assert (line["tool"], line["args"], line["rows"], line["outcome"]) == (
        "other_things",
        {"few": 2},
        2,
        "ok",
    )
    assert a["few"] == 2 and len(a["things"]) == 2
    assert not any(d.name in caplog.text for d in COMPANY.deals)


# --- a parameter is a value, never a name ---


def test_a_bound_integer_is_never_read_as_a_table_or_column_name(config: Config) -> None:
    # What the loader's refusal of a parameter in a name position protects against, shown on the
    # database: the integer becomes a literal, so a table name cannot be had from it.
    run(config)
    c = psycopg2.connect(MCP_URL)
    try:
        with c.cursor() as cur, pytest.raises(psycopg2.errors.SyntaxError):
            cur.execute("SELECT deal_id FROM %(d)s", {"d": 5})
        c.rollback()
        with c.cursor() as cur, pytest.raises(psycopg2.errors.SyntaxError):
            cur.execute("SELECT deal_id FROM business.%(d)s", {"d": 5})
        c.rollback()
        # ORDER BY takes a bound integer as a column position: a limit, stated in seamjoin.questions
        with c.cursor() as cur:
            cur.execute(
                "SELECT deal_id, deal_name FROM business.open_deals ORDER BY %(d)s", {"d": 2}
            )
            by_name = [r[1] for r in cur.fetchall()]
        with c.cursor() as cur:
            cur.execute("SELECT deal_id, deal_name FROM business.open_deals ORDER BY deal_name")
            assert by_name == [r[1] for r in cur.fetchall()]
    finally:
        c.close()


# --- the views of a question file ---

VIEW_SQL = (
    "CREATE VIEW business.deal_names AS SELECT deal_id, deal_name FROM business.open_deals;\n"
    "-- answer\nSELECT deal_id, deal_name FROM business.deal_names ORDER BY deal_id\n"
)


def test_the_sync_builds_a_question_views_and_the_mcp_role_reads_them(
    config: Config, tmp_path: Path
) -> None:
    folder = deployment(tmp_path, other_things=(VIEW_SQL, TOML))
    run(replace(config, deployment=folder))
    assert rows(MCP_URL, "SELECT count(*) FROM business.deal_names")[0][0] > 0
    a = call(folder, "other_things").structured_content
    assert {t["deal_id"] for t in a["things"]} == {
        r[0] for r in rows(MCP_URL, "SELECT deal_id FROM business.open_deals")
    }


def test_a_changed_question_folder_rebuilds_the_views_at_the_next_sync(
    config: Config, tmp_path: Path
) -> None:
    folder = deployment(tmp_path, other_things=(VIEW_SQL, TOML))
    mine = replace(config, deployment=folder)
    run(mine)

    def rebuilt() -> bool:
        c = psycopg2.connect(SYNC_URL)
        try:
            built = layers.build(c, layers.sql_texts(mine))
            c.commit()
            return built
        finally:
            c.close()

    assert rebuilt() is False  # nothing changed: nothing rebuilt
    path = folder / "questions" / "other_things.sql"
    path.write_text(
        VIEW_SQL.replace(
            "deal_name FROM business.open_deals;",
            "deal_name, stage_label FROM business.open_deals;",
        )
    )
    assert rebuilt() is True
    assert rows(MCP_URL, "SELECT stage_label FROM business.deal_names LIMIT 1")
    assert rebuilt() is False
    (folder / "questions" / "more_names.sql").write_text(
        VIEW_SQL.replace("deal_names", "more_names")
    )
    (folder / "questions" / "more_names.toml").write_text(TOML)
    assert rebuilt() is True
    assert rows(MCP_URL, "SELECT count(*) FROM business.more_names")[0][0] > 0
    (folder / "questions" / "more_names.sql").unlink()
    (folder / "questions" / "more_names.toml").unlink()
    assert rebuilt() is True  # a removed question's view goes
    with pytest.raises(psycopg2.errors.UndefinedTable):
        rows(MCP_URL, "SELECT 1 FROM business.more_names")


def test_a_wrong_question_file_stops_the_sync_naming_it(config: Config, tmp_path: Path) -> None:
    run(config)
    folder = deployment(tmp_path, other_things=(SQL, TOML.replace("rows =", "colour = 1\nrows =")))
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(
            ConfigError,
            match=r"^questions/other_things\.toml: output.colour: Extra inputs are not permitted$",
        ):
            layers.build(c, layers.sql_texts(replace(config, deployment=folder)))
    finally:
        c.close()


def test_a_view_that_fails_in_postgres_is_named(config: Config, tmp_path: Path) -> None:
    run(config)
    sql = "CREATE VIEW business.open_deals AS SELECT 1 AS x;\n-- answer\nSELECT deal_id, deal_name FROM business.open_deals\n"
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(
            ConfigError,
            match=r"^questions/other_things\.sql: relation \"open_deals\" already exists",
        ):
            layers.build(
                c,
                layers.sql_texts(
                    replace(config, deployment=deployment(tmp_path, other_things=(sql, TOML)))
                ),
            )
    finally:
        c.close()


LOADED = "the data was loaded, but the views or questions need a fix: "


def test_a_view_part_that_fails_with_a_data_error_is_named_too(
    config: Config, tmp_path: Path
) -> None:
    run(config)
    sql = f"SELECT 1 / 0;\n{SQL}"
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(
            ConfigError, match=r"^questions/other_things\.sql: DivisionByZero, code 22012$"
        ):
            layers.build(
                c,
                layers.sql_texts(
                    replace(config, deployment=deployment(tmp_path, other_things=(sql, TOML)))
                ),
            )
    finally:
        c.close()


FEW_TOML = TOML.replace(
    "[[sources]]",
    '[parameters.few]\ntype = "integer"\ndefault = 3\nmin = 1\nmax = 9\ndescription = "How many."\n\n[[sources]]',
)
OPEN = "FROM business.open_deals WHERE %(few)s > 0"


@pytest.mark.parametrize(
    ("select", "match"),
    [
        ("SELECT deal_id, deal_name FROM %(few)s", r"\.sql: syntax error"),  # a name position
        (f"SELECT deal_id, deal_name {OPEN}; SELECT 2", r"\.sql: syntax error"),
        (
            f"SELECT deal_id, deal_name, 'a@example.test' AS email {OPEN}",
            r"\.sql: returns email, which questions/other_things\.toml does not declare",
        ),
        (f"SELECT deal_id {OPEN}", r"\.toml: declares deal_name, which its SELECT does not return"),
        (f"SELECT deal_id, deal_id, deal_name {OPEN}", r"\.sql: returns deal_id twice"),
        (
            "SELECT deal_id, deal_name FROM business.no_such WHERE %(few)s > 0",
            r'\.sql: relation "business.no_such" does not exist',
        ),
        (
            f"SELECT deal_id, (SELECT max(name) FROM core.deals) AS deal_name {OPEN}",
            r"\.sql: its SELECT reads core\.deals; a question may read only business",
        ),
        (
            f"SELECT deal_id, (SELECT id FROM raw.hubspot_deals, meta.sync_lock) deal_name {OPEN}",
            r"\.sql: its SELECT reads meta\.sync_lock, raw\.hubspot_deals; a question",
        ),
        (
            f"WITH gone AS (DELETE FROM raw.hubspot_deals RETURNING 1) SELECT deal_id, deal_name {OPEN}",
            r"\.sql: WITH clause containing a data-modifying statement must be at the top level",
        ),
    ],
    ids=[
        "a name position",
        "two statements",
        "extra column",
        "missing column",
        "repeated column",
        "unknown relation",
        "another layer",
        "two of them",
        "a write in a CTE",
    ],
)
def test_the_sync_runs_every_select_and_refuses_a_wrong_one_naming_the_file(
    config: Config, tmp_path: Path, select: str, match: str
) -> None:
    run(config)
    folder = deployment(tmp_path, other_things=(f"-- answer\n{select}\n", FEW_TOML))
    with pytest.raises(ConfigError, match=rf"^{LOADED}questions/other_things{match}") as e:
        run(replace(config, deployment=folder), SYNC_AT + timedelta(hours=1))
    assert "\n" not in str(e.value)
    assert e.value.__suppress_context__  # a traceback does not print Postgres's own text
    assert rows(ADMIN_URL, "SELECT count(*) FROM raw.hubspot_deals")[0][0] > 0  # the data is in


def test_the_sync_checks_a_select_edited_alone_on_the_next_run(
    config: Config, tmp_path: Path
) -> None:
    good = f"-- answer\nSELECT deal_id, deal_name {OPEN}\n"
    folder = deployment(tmp_path, other_things=(good, FEW_TOML))
    mine = replace(config, deployment=folder)
    run(mine)  # the views did not change at the next run: only the SELECT did
    (folder / "questions" / "other_things.sql").write_text(
        good.replace("deal_name ", "deal_name, 1 AS more ")
    )
    with pytest.raises(ConfigError, match=r"returns more, which"):
        run(mine, SYNC_AT + timedelta(hours=1))


def test_a_wrong_file_after_the_load_says_the_data_was_loaded_and_the_exit_stays_2(
    config: Config, tmp_path: Path
) -> None:
    run(config)
    folder = deployment(tmp_path, other_things=(SQL, TOML.replace("rows =", "colour = 1\nrows =")))
    with pytest.raises(ConfigError) as e:
        run(replace(config, deployment=folder), SYNC_AT + timedelta(hours=1))
    assert str(e.value) == (
        f"{LOADED}questions/other_things.toml: output.colour: Extra inputs are not permitted"
    )
    assert rows(ADMIN_URL, "SELECT count(*) FROM raw.hubspot_deals")[0][0] > 0


@pytest.mark.parametrize("fails", [False, True])
def test_the_question_check_undoes_its_own_work_and_only_that(
    config: Config, tmp_path: Path, fails: bool
) -> None:
    # A failure included; what the transaction did before the check (the rebuild) is still there.
    run(config)
    sql = f"-- answer\nSELECT deal_id, deal_name{', 1 AS more' if fails else ''} FROM business.open_deals\n"
    mine = replace(config, deployment=deployment(tmp_path, other_things=(sql, TOML)))
    c = psycopg2.connect(SYNC_URL)
    try:
        with c.cursor() as cur:
            cur.execute("CREATE VIEW core.before AS SELECT 1 AS one")
        if fails:
            with pytest.raises(ConfigError):
                layers.check_questions(c, mine)
        else:
            layers.check_questions(c, mine)
        with c.cursor() as cur:
            cur.execute("SELECT to_regclass('core.before'), to_regclass(%s)", (layers.PROBE,))
            assert cur.fetchone() == ("core.before", None)
    finally:
        c.close()


def test_a_question_file_cannot_replace_or_drop_a_view_built_before_it(config: Config) -> None:
    run(config)
    base = layers.sql_texts(config)
    first = "CREATE VIEW business.shared AS SELECT 1 AS one;"
    freshness = rows(ADMIN_URL, "SELECT pg_get_viewdef('business.freshness'::regclass)")[0][0]
    cases = {
        "another question's view": (
            {"questions/a.sql": first, "questions/b.sql": first.replace("CREATE", "CREATE OR REPLACE").replace("1", "2")},
            "questions/b.sql changed or dropped ['business.shared']",
        ),
        "a product view": (
            {"questions/a.sql": f"CREATE OR REPLACE VIEW business.freshness AS SELECT * FROM ({freshness.rstrip(';')}) f;"},
            "questions/a.sql changed or dropped ['business.freshness']",
        ),
        "a drop": (
            {"questions/a.sql": first, "questions/b.sql": "DROP VIEW business.shared;"},
            "questions/b.sql changed or dropped ['business.shared']",
        ),
        "a product view dropped": (
            {"questions/a.sql": "DROP VIEW business.freshness;"},
            "questions/a.sql changed or dropped ['business.freshness']",
        ),
    }  # fmt: skip
    for extra, message in cases.values():
        c = psycopg2.connect(SYNC_URL)
        try:
            with pytest.raises(ConfigError, match=re.escape(message)):
                layers.build(c, {**base, **extra})
        finally:
            c.close()


def test_the_select_meets_a_missing_view_or_column_at_the_call_and_says_to_run_the_sync(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)
    for select in (
        "SELECT deal_id, deal_name FROM business.no_such_view",
        "SELECT deal_id, no_such_column AS deal_name FROM business.open_deals",
    ):
        with caplog.at_level(logging.DEBUG):
            out = call(
                deployment(tmp_path, other_things=(f"-- answer\n{select}\n", TOML)), "other_things"
            )
        text = out.content[0].text
        assert out.is_error and "not built or are out of date" in text and "Run the sync" in text
        assert "Postgres" not in text and "no_such" not in text
        shutil.rmtree(tmp_path / "deployment")


def test_the_session_reads_one_snapshot_so_a_sync_between_the_queries_adds_nothing(
    config: Config,
) -> None:
    from seamjoin.mcp.server import connect

    run(config)
    c = connect()
    try:
        with c.cursor() as cur:
            cur.execute("SHOW default_transaction_isolation")
            assert cur.fetchone() == ("repeatable read",)
            cur.execute("SELECT as_of FROM business.freshness WHERE object = 'deals'")
            first = cur.fetchall()
            later = psycopg2.connect(SYNC_URL)  # a sync finishes between the two queries
            with later, later.cursor() as other:
                other.execute(
                    "INSERT INTO meta.sync_runs (source, object, as_of, source_count, raw_count,"
                    " deleted, lost, lost_ids, refused_empty_source, ok, error)"
                    " SELECT source, object, as_of + interval '1 hour', source_count, raw_count,"
                    " deleted, lost, lost_ids, refused_empty_source, ok, error FROM meta.sync_runs"
                    " WHERE object = 'deals' ORDER BY id DESC LIMIT 1"
                )
            later.close()
            cur.execute("SELECT as_of FROM business.freshness WHERE object = 'deals'")
            assert cur.fetchall() == first
    finally:
        c.close()
    assert rows(MCP_URL, "SELECT as_of FROM business.freshness WHERE object = 'deals'") != first


def test_a_parameter_in_a_column_position_is_a_constant_that_nothing_detects(
    config: Config, tmp_path: Path
) -> None:
    # The limit stated in seamjoin.questions: ORDER BY 2 is a column position, a bound integer is
    # a number. The file loads, the sync accepts it, the answer is ordered by the second column.
    select = "SELECT deal_id, deal_name FROM business.open_deals WHERE %(few)s > 0 ORDER BY %(few)s"
    folder = deployment(
        tmp_path,
        other_things=(f"-- answer\n{select}\n", FEW_TOML.replace("default = 3", "default = 2")),
    )
    run(replace(config, deployment=folder))
    got = [t["deal_name"] for t in call(folder, "other_things", few=2).structured_content["things"]]
    assert got == sorted(got, key=lambda n: (n is None, n))


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("CREATE VIEW core.mine AS SELECT 1 AS one;", "core.mine"),
        ("CREATE TABLE business.mine (one int);", "business.mine"),
        ("CREATE VIEW raw.mine AS SELECT 1 AS one;", "raw.mine"),
        # it would let the MCP role read raw with the sync role's rights
        (
            "CREATE FUNCTION business.mine() RETURNS int SECURITY DEFINER LANGUAGE sql AS 'SELECT 1';",
            r"business.mine\(\)",
        ),
    ],
)
def test_question_sql_may_create_views_in_business_only(
    config: Config, sql: str, named: str
) -> None:
    # The loader does not read the SQL: this is the check after it ran, as for translate files.
    run(config)
    before = rows(
        SYNC_URL,
        "SELECT schemaname, viewname FROM pg_views WHERE schemaname IN ('core', 'business')",
    )
    c = psycopg2.connect(SYNC_URL)
    try:
        with pytest.raises(
            ConfigError,
            match=rf"questions/mine\.sql may create views in business only; it created \['{named}'\]",
        ):
            layers.build(c, {**layers.sql_texts(config), "questions/mine.sql": sql})
    finally:
        c.close()
    assert (
        rows(
            SYNC_URL,
            "SELECT schemaname, viewname FROM pg_views WHERE schemaname IN ('core', 'business')",
        )
        == before
    )


# --- the server does not start on a wrong file ---


def test_the_server_does_not_start_on_a_wrong_file_and_names_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from seamjoin.mcp import server as srv

    folder = deployment(tmp_path, other_things=(SQL, TOML.replace("rows =", "colour = 1\nrows =")))
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(folder))
    with pytest.raises(SystemExit) as stop:
        srv.main()
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert (
        err
        == "seamjoin: questions/other_things.toml: output.colour: Extra inputs are not permitted\n"
    )


def test_the_server_does_not_start_without_a_question(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from seamjoin.mcp import server as srv

    folder = deployment(tmp_path)
    shutil.rmtree(folder / "questions")
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(folder))
    with pytest.raises(SystemExit) as stop:
        srv.main()
    assert stop.value.code == 2 and "no question" in capsys.readouterr().err


def test_a_select_the_role_may_not_run_says_so_and_not_that_postgres_is_down(
    config: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    run(config)  # the file comes after the sync, which would have refused it
    sql = "-- answer\nSELECT deal_id, name AS deal_name FROM core.deals\n"
    with caplog.at_level(logging.INFO):
        out = call(deployment(tmp_path, other_things=(sql, TOML)), "other_things")
    assert out.is_error and out.content[0].text.endswith(
        "Question other_things is misconfigured: its query reads something the read-only role "
        "may not (InsufficientPrivilege). A question may read only `business`."
    )
    assert audit_lines(caplog)[-1]["outcome"] == "misconfigured"


@pytest.mark.parametrize("value", [None, " "])
def test_the_server_does_not_start_without_its_database_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], value: str | None
) -> None:
    from seamjoin.mcp import server as srv

    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(hubspot_only()))
    monkeypatch.delenv("SEAMJOIN_MCP_DB_URL")
    if value is not None:
        monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", value)
    monkeypatch.setattr(srv.QuestionServer, "run", lambda *_: pytest.fail("the server started"))
    with pytest.raises(SystemExit) as stop:
        srv.main()
    assert stop.value.code == 2
    assert capsys.readouterr().err == "seamjoin: missing setting: SEAMJOIN_MCP_DB_URL\n"
