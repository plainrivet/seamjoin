"""The question files `questions/<name>.sql` and `.toml`, read without a database: one case per
rule. Each bad file is refused with one line that starts with its file. What Postgres must read
(the SELECT itself, its columns) is tested in test_question_engine.py, at the sync.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from deployment import DEMO, hubspot_only

import seamjoin
from seamjoin import questions
from seamjoin.config import ConfigError, read_settings

SETTINGS = {
    "hubspot": {"deals": {}, "contacts": {}, "stage_groups": {}},
    "postgres": {"url_env": "X", "visits": {}, "visits2": {}},
}

SQL = """\
-- A comment before the marker.
CREATE VIEW business.old_deals AS SELECT deal_id, deal_name FROM business.open_deals;
-- answer
SELECT deal_id, deal_name FROM business.old_deals
WHERE last_changed_at < %(as_of)s - make_interval(days => %(days)s);
"""
TOML = """\
description = "Deals nobody touched."

[parameters.days]
type = "integer"
default = 30
min = 1
max = 3650
description = "Days without a change."

[[sources]]
source = "hubspot"
object = "deals"
name = "HubSpot"
noun = "deal"

[output]
rows = "deals"
item = "StaleDeal"

[[output.fields]]
name = "deal_id"
type = "text"

[[output.fields]]
name = "deal_name"
type = "text"
nullable = true
client_text = true

[[output.groups]]
name = "per_name"
item = "NameCount"
by = ["deal_name"]
count = "deals_with_name"
"""


def folder(tmp_path: Path, sql: str = SQL, toml: str = TOML, name: str = "old_deals") -> Path:
    (tmp_path / "questions").mkdir(exist_ok=True)
    (tmp_path / "questions" / f"{name}.sql").write_text(sql)
    (tmp_path / "questions" / f"{name}.toml").write_text(toml)
    return tmp_path


def refused(tmp_path: Path, start: str) -> None:
    with pytest.raises(ConfigError) as caught:
        questions.load(tmp_path, SETTINGS)
    text = str(caught.value)
    assert text.startswith(start) and "\n" not in text, text


def test_a_good_pair_loads(tmp_path: Path) -> None:
    (q,) = questions.load(folder(tmp_path), SETTINGS)
    assert q.name == "old_deals" and q.spec.description == "Deals nobody touched."
    assert q.spec.parameters["days"].default == 30
    assert [(f.name, f.nullable, f.client_text) for f in q.spec.output.fields] == [
        ("deal_id", False, False),
        ("deal_name", True, True),
    ]
    assert "CREATE VIEW business.old_deals" in q.views
    assert q.select.startswith("SELECT deal_id") and not q.select.endswith(";")


def test_a_table_with_a_digit_in_its_name_is_a_source(tmp_path: Path) -> None:
    toml = swap('source = "hubspot"\nobject = "deals"', 'source = "postgres"\nobject = "visits2"')
    (q,) = questions.load(folder(tmp_path, toml=toml), SETTINGS)
    assert q.spec.sources[0].object == "visits2"


def test_the_demo_questions_load_and_no_folder_is_no_question(tmp_path: Path) -> None:
    assert [q.name for q in questions.load(DEMO, read_settings(DEMO))] == [
        "missed_visits", "repair_then_deal", "repeat_repairs", "stale_deals", "stuck_deals",
    ]  # fmt: skip
    assert questions.load(tmp_path, SETTINGS) == []


def test_a_question_without_views_has_none_and_as_of_may_stay_unused(tmp_path: Path) -> None:
    sql = "-- only a comment\n-- answer\nSELECT deal_id, deal_name FROM x WHERE %(days)s > 0\n"
    (q,) = questions.load(folder(tmp_path, sql=sql), SETTINGS)
    assert q.views == ""


def swap(old: str, new: str) -> str:
    assert TOML.count(old) == 1, old
    return TOML.replace(old, new)


BAD_TOML = {
    "unknown key": (TOML + 'colour = "red"\n', "colour: Extra inputs are not permitted"),
    "missing key": (TOML.replace('description = "Deals nobody touched."\n', ""), "description: Field required"),
    "default outside bounds": (swap("default = 30", "default = 0"), "parameters.days: default must lie"),
    "a text where a number goes": (swap("default = 30", 'default = "30"'), "parameters.days.default: Input should be a valid integer"),
    "a boolean as a number": (swap("max = 3650", "max = true"), "parameters.days.max: Input should be a valid integer"),
    "a parameter that is not words": (swap("[parameters.days]", "[parameters.Days]"), "String should match"),
    "an answer name taken": (swap("[parameters.days]", "[parameters.warning]"), "two answer names share a name"),
    "a source seamjoin.toml lacks": (
        swap('object = "deals"', 'object = "notes"'),
        "seamjoin.toml configures no object hubspot.notes",
    ),
    "a section that is no object": (
        swap('object = "deals"', 'object = "stage_groups"'),
        "configures no object hubspot.stage_groups",
    ),
    "a setting that is no object": (
        swap('source = "hubspot"\nobject = "deals"', 'source = "postgres"\nobject = "url_env"'),
        "configures no object postgres.url_env",
    ),
    "a source that is not configured": (
        swap('source = "hubspot"', 'source = "other"'),
        "configures no object other.deals",
    ),
    "an unknown field type": (swap('name = "deal_id"\ntype = "text"', 'name = "deal_id"\ntype = "date"'), "type: Input should be"),
    "client text on a number": (swap('name = "deal_id"\ntype = "text"', 'name = "deal_id"\ntype = "integer"\nclient_text = true'), "client_text is for text"),
    "a field twice": (TOML.replace("[[output.groups]]", '[[output.fields]]\nname = "deal_id"\ntype = "text"\n\n[[output.groups]]'), "two fields share a name"),
    "a model name in lower case": (swap('item = "StaleDeal"', 'item = "stale_deal"'), "output.item"),
    "two lists with one name": (swap('name = "per_name"', 'name = "deals"'), "two lists share a name"),
    "a group by an undeclared field": (swap('by = ["deal_name"]', 'by = ["email"]'), "not a declared field to group by"),
    "a count that is also a key": (swap('count = "deals_with_name"', 'count = "deal_name"'), "is also in by"),
    "a group by a list": (
        TOML.replace("[[output.groups]]", '[[output.fields]]\nname = "tags"\ntype = "text_list"\n\n[[output.groups]]').replace('by = ["deal_name"]', 'by = ["tags"]'),
        "not a declared field to group by",
    ),
    "a keyword as a parameter": (swap("[parameters.days]", "[parameters.from]"), "parameter 'from' is a Python keyword"),
    "another keyword": (swap("[parameters.days]", "[parameters.class]"), "parameter 'class' is a Python keyword"),
    "not a toml": ("description = ", "old_deals.toml: "),
}  # fmt: skip


@pytest.mark.parametrize("why", BAD_TOML)
def test_a_bad_toml_is_refused_and_named(tmp_path: Path, why: str) -> None:
    toml, message = BAD_TOML[why]
    folder(tmp_path, toml=toml)
    with pytest.raises(ConfigError, match=message) as caught:
        questions.load(tmp_path, SETTINGS)
    assert str(caught.value).startswith("questions/old_deals.toml: ")
    assert "\n" not in str(caught.value)


@pytest.mark.parametrize(
    ("why", "sql", "start"),
    [
        ("no marker", "SELECT 1", "questions/old_deals.sql: needs exactly one line '-- answer' (found 0)"),
        ("two markers", SQL + "-- answer\nSELECT 1", "questions/old_deals.sql: needs exactly one line '-- answer' (found 2)"),
        ("an undeclared parameter", SQL.replace("%(days)s", "%(weeks)s"), "questions/old_deals.sql: uses parameter 'weeks', not declared"),
        ("an unused parameter", SQL.replace("make_interval(days => %(days)s)", "interval '1 day'"), "questions/old_deals.toml: declares parameter 'days', unused"),
    ],
)  # fmt: skip
def test_a_bad_sql_file_is_refused_and_named(
    tmp_path: Path, why: str, sql: str, start: str
) -> None:
    folder(tmp_path, sql=sql)
    refused(tmp_path, start)


def test_a_missing_half_of_a_pair_is_named(tmp_path: Path) -> None:
    folder(tmp_path)
    (tmp_path / "questions" / "old_deals.toml").unlink()
    refused(tmp_path, "questions/old_deals.sql: no old_deals.toml beside it")
    folder(tmp_path)
    (tmp_path / "questions" / "old_deals.sql").unlink()
    refused(tmp_path, "questions/old_deals.toml: no old_deals.sql beside it")


@pytest.mark.parametrize("name", ["Old_deals", "old-deals", "deals2", "old__deals"])
def test_a_name_that_is_not_words_is_refused(tmp_path: Path, name: str) -> None:
    folder(tmp_path, name=name)
    refused(tmp_path, f"questions/{name}.toml: the name must be words")


def test_the_server_process_stops_on_a_wrong_file_with_one_line(tmp_path: Path) -> None:
    # As Claude Desktop starts it: a subprocess. No database is needed to refuse.
    deployment = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), deployment)
    toml = deployment / "questions" / "stale_deals.toml"
    toml.write_text(toml.read_text().replace("[output]", "[output]\ncolour = 1"))
    env = {
        "SEAMJOIN_DEPLOYMENT": str(deployment),
        "PYTHONPATH": str(Path(seamjoin.__file__).parents[1]),
        "PATH": os.environ.get("PATH", ""),
    }
    done = subprocess.run(
        [sys.executable, "-m", "seamjoin.mcp.server"],
        env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, check=False,
    )  # fmt: skip
    assert done.returncode == 2 and done.stdout == ""
    err = "seamjoin: questions/stale_deals.toml: output.colour: Extra inputs are not permitted\n"
    assert done.stderr == err
