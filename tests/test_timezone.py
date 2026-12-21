"""The business time zone: seamjoin.toml `timezone` is checked at load, the server's session uses
it, and a day in stale_deals is a day of that zone's clock, on both daylight-saving weeks.

Kyiv in 2026: clocks go forward on 29 March (UTC+2 to +3) and back on 25 October (+3 to +2).
Covered: those two changes and the seed-1 data's winter dates. Not covered: a zone that Postgres and this
machine's database both know but with different rules (their tz data versions differ).
"""

import asyncio
import shutil
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from deployment import hubspot_only, server
from mcp import Client
from test_layers import (  # noqa: F401 - fixtures
    ADMIN_URL,
    MCP_URL,
    admin,
    config,
    rows,
    run,
    state,
)

from seamjoin import config as cfg
from seamjoin.config import Config, ConfigError, read_settings
from seamjoin.mcp.server import build_server


def folder_with(tmp_path: Path, header: str) -> Path:
    """The HubSpot-only demo folder whose seamjoin.toml has this line before its tables."""
    folder = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), folder)
    path = folder / "seamjoin.toml"
    text = path.read_text()
    assert 'timezone = "Europe/Kyiv"\n' in text
    path.write_text(text.replace('timezone = "Europe/Kyiv"\n', header))
    return folder


@pytest.mark.parametrize(
    "name", ["Europe/Kyiv", "UTC", "America/Argentina/Buenos_Aires", "Etc/GMT+3"]
)
def test_a_zone_name_loads(tmp_path: Path, name: str) -> None:
    folder = folder_with(tmp_path, f'timezone = "{name}"\n')
    assert cfg.timezone(read_settings(folder)) == name


@pytest.mark.parametrize("where", ["missing", "after a table header"])
def test_a_missing_top_level_zone_is_refused_and_says_where_it_goes(
    tmp_path: Path, where: str
) -> None:
    # A key written after a [table] header belongs to that table: it must not pass for the zone.
    folder = folder_with(tmp_path, "")
    if where != "missing":
        path = folder / "seamjoin.toml"
        path.write_text(path.read_text() + 'timezone = "Europe/Kyiv"\n')
    with pytest.raises(
        ConfigError, match=r"^seamjoin\.toml: timezone is missing: .*before the first"
    ) as e:
        read_settings(folder)
    assert "\n" not in str(e.value)
    with pytest.raises(ConfigError, match=r"timezone is missing"):  # the server does not start
        build_server(folder)


@pytest.mark.parametrize(
    "line",
    [
        'timezone = "Mars/Base"',
        'timezone = ""',
        'timezone = "Europe/Kyiv; DROP"',
        'timezone = "Europe/Kyiv -c statement_timeout=0"',  # an option for the connection
        'timezone = "Europe"',  # a directory of zones
        'timezone = "/etc/localtime"',
        'timezone = "../etc/passwd"',
        "timezone = 2",
    ],
)
def test_a_wrong_zone_stops_loading_naming_the_file(tmp_path: Path, line: str) -> None:
    folder = folder_with(tmp_path, line + "\n")
    with pytest.raises(ConfigError, match=r"seamjoin\.toml: timezone ") as e:
        read_settings(folder)
    assert "\n" not in str(e.value)
    with pytest.raises(ConfigError, match=r"timezone "):  # the server does not start either
        build_server(folder)


def test_the_demo_names_its_zone() -> None:
    from deployment import DEMO

    assert read_settings(DEMO)["timezone"] == "Europe/Kyiv"


def zone_of_session(folder: Path | None) -> str:
    target = server() if folder is None else build_server(folder)

    async def go() -> Any:
        async with Client(target) as c:
            return (await c.call_tool("zone_now", {})).structured_content

    return asyncio.run(go())["zone"][0]["zone"]  # type: ignore[no-any-return]


ZONE_SQL = "-- answer\nSELECT current_setting('TimeZone') AS zone\n"
ZONE_TOML = """\
description = "The session's time zone."

[[sources]]
source = "hubspot"
object = "deals"
name = "HubSpot"
noun = "deal"

[output]
rows = "zone"
item = "ZoneNow"

[[output.fields]]
name = "zone"
type = "text"
"""


@pytest.mark.db
@pytest.mark.parametrize(
    ("header", "expected"),
    [('timezone = "Europe/Kyiv"\n', "Europe/Kyiv"), ('timezone = "UTC"\n', "UTC")],
)
def test_the_session_uses_the_deployments_zone(
    config: Config, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, header: str, expected: str
) -> None:
    run(config)
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    folder = folder_with(tmp_path, header)
    (folder / "questions" / "zone_now.sql").write_text(ZONE_SQL)
    (folder / "questions" / "zone_now.toml").write_text(ZONE_TOML)
    assert zone_of_session(folder) == expected


@pytest.mark.db
def test_connect_sets_the_zone_it_is_given(admin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from seamjoin.mcp import server as srv

    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    conn = srv.connect("Europe/Kyiv")
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW timezone")
            assert cur.fetchone() == ("Europe/Kyiv",)
    finally:
        conn.close()


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def shifted(admin: Any, as_of: str, changed: dict[str, str]) -> None:
    """The data time and the change times of some deals, set where the sync keeps them."""
    with admin.cursor() as cur:
        cur.execute(
            "UPDATE meta.sync_runs SET as_of = %s WHERE source = 'hubspot' AND object = 'deals'",
            (utc(as_of),),
        )
        for deal, at in changed.items():
            cur.execute(
                "UPDATE raw.hubspot_deals SET hs_lastmodifieddate = %s WHERE id = %s",
                (utc(at), deal),
            )
    admin.commit()


def listed(days: int) -> dict[str, int]:
    async def go() -> Any:
        async with Client(server()) as c:
            return (await c.call_tool("stale_deals", {"days": days})).structured_content

    return {d["deal_id"]: d["days_without_change"] for d in asyncio.run(go())["deals"]}


# The threshold is as_of minus `days` days on the zone's clock. Each case: the data time, the
# change times around the threshold (to the second), and what Kyiv's clock says.
CASES = {
    # 2 April 10:00 local (+3); seven days back is 26 March 10:00 local (+2) = 08:00 UTC, not
    # the 07:00 UTC that 168 hours give
    "after the spring change": (
        "2026-04-02T07:00:00",
        {"before": "2026-03-26T07:59:59", "at": "2026-03-26T08:00:00", "after": "2026-03-26T08:00:01",
         "day_older": "2026-03-25T07:59:59"},
    ),
    # 30 October 10:00 local (+2); seven days back is 23 October 10:00 local (+3) = 07:00 UTC,
    # not the 08:00 UTC that 168 hours give
    "after the autumn change": (
        "2026-10-30T08:00:00",
        {"before": "2026-10-23T06:59:59", "at": "2026-10-23T07:00:00", "after": "2026-10-23T07:00:01",
         "day_older": "2026-10-22T06:59:59"},
    ),
}  # fmt: skip


@pytest.mark.db
@pytest.mark.parametrize("case", CASES)
def test_the_threshold_is_exact_to_the_second_on_the_zones_clock(
    config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    run(config)
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    as_of, changes = CASES[case]
    deals = [
        r[0]
        for r in rows(MCP_URL, "SELECT deal_id FROM business.open_deals ORDER BY deal_id LIMIT 4")
    ]
    ids = dict(zip(changes, deals, strict=True))
    shifted(admin, as_of, {ids[k]: v for k, v in changes.items()})
    got = {k: v for k, v in listed(7).items() if k in deals}
    # exactly 7 days before the data time is not "more than 7 days": it stays out
    assert got == {ids["before"]: 7, ids["day_older"]: 8}


@pytest.mark.db
def test_days_are_wall_days_across_the_spring_change(
    config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 23 March 12:00 local (+2) to 30 March 12:00 local (+3): seven days on the clock, 167 hours
    # elapsed; 24-hour arithmetic would say six.
    run(config)
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    deals = [
        r[0]
        for r in rows(MCP_URL, "SELECT deal_id FROM business.open_deals ORDER BY deal_id LIMIT 2")
    ]
    shifted(
        admin,
        "2026-03-30T09:00:00",
        {deals[0]: "2026-03-23T10:00:00", deals[1]: "2026-03-23T10:00:01"},
    )
    got = {k: v for k, v in listed(6).items() if k in deals}
    assert got == {
        deals[0]: 7,
        deals[1]: 6,
    }  # a second short of seven days on the clock: six


@pytest.mark.db
def test_times_in_the_answer_are_utc_whatever_the_session_zone(
    config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    run(config)
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)

    async def go() -> Any:
        async with Client(server()) as c:
            return (await c.call_tool("stale_deals", {})).structured_content

    a = asyncio.run(go())
    stamps = [a["data_as_of"], *(d["last_changed_at"] for d in a["deals"] if d["last_changed_at"])]
    assert len(stamps) > 5 and all(s.endswith(("Z", "+00:00")) for s in stamps)


@pytest.mark.db
def test_a_zone_python_knows_and_postgres_does_not_is_named_by_the_sync(
    config: Config, tmp_path: Path
) -> None:
    # Europe/Kiev is the old spelling: this machine's zone database has it, Postgres here does not.
    folder = folder_with(tmp_path, 'timezone = "Europe/Kiev"\n')
    settings = read_settings(folder)  # loads: zoneinfo knows it
    assert cfg.timezone(settings) == "Europe/Kiev"
    mine = replace(config, deployment=folder, settings=settings)
    with pytest.raises(ConfigError) as e:
        run(mine)
    assert str(e.value) == (
        "the data was loaded, but the views or questions need a fix: "
        "seamjoin.toml: timezone 'Europe/Kiev' is not a zone name Postgres knows"
    )
    assert rows(ADMIN_URL, "SELECT count(*) FROM raw.hubspot_deals")[0][0] > 0


# The threshold and the count are one measure: wall-clock timestamps in the zone. Each case is a
# change of the clock; the deal changed 23h20m (spring) / 23h50m (autumn) before the data time by
# the wall clock is not older than one day, the deal a little over a day before is listed with 1.
CHANGES = {
    "spring": ("2026-03-30T00:30:00", "2026-03-29T01:10:00", "2026-03-29T00:00:00"),
    "autumn": ("2026-10-26T01:30:00", "2026-10-25T00:40:00", "2026-10-25T00:00:00"),
}


@pytest.mark.db
@pytest.mark.parametrize("case", CHANGES)
def test_no_listed_deal_counts_fewer_days_than_asked_across_a_clock_change(
    config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    run(config)
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    as_of, inside, outside = CHANGES[case]
    deals = [
        r[0]
        for r in rows(MCP_URL, "SELECT deal_id FROM business.open_deals ORDER BY deal_id LIMIT 2")
    ]
    shifted(admin, as_of, {deals[0]: inside, deals[1]: outside})
    got = listed(1)
    assert all(v is None or v >= 1 for v in got.values())  # the count never undercuts the days
    assert deals[0] not in got  # less than a day on the clock, though a day by the instant
    assert got[deals[1]] == 1
