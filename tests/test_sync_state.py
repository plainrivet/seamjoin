"""The state of the copy as an answer and `seamjoin status` tell it: a sync that is running, was
stopped at any step, or failed, against a real Postgres, the emulated HubSpot and the real tool.

Every sync here comes after a good one and after changes in HubSpot that change the answer, so an
answer without its warning would be a changed answer nobody is told about.
"""

import os
import signal
import subprocess
import sys
import threading
import time
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import hubspot_only
from test_layers import (
    COMPANY,
    MCP_URL,
    NOW,
    SYNC_AT,
    SYNC_URL,
    TOKEN,
    admin,
    blind,
    config,
    ms,
    rows,
    run,
    state,
)
from test_mcp_server import call
from test_question_engine import SQL, TOML, deployment
from test_question_engine import call as ask
from testdb import HELD

from seamjoin import cli, layers, sync
from seamjoin.config import Config, ConfigError
from seamjoin.connectors import hubspot
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.demo.company import OPEN_STAGES
from seamjoin.demo.hubspot import HubSpotState

pytestmark = pytest.mark.db
FIXTURES = (admin, config, state)  # used below by name only: pytest finds them here

HOUR = timedelta(hours=1)
UNFINISHED = (
    "A sync has started and not finished: it is still running or was stopped. Changes after the "
    "data time may be missing or only partly in the copy, and edits to the deployment's files may "
    "not be in effect."
)
FAILED = (
    "The last sync failed ({}). Changes after the data time may be missing or only partly in the "
    "copy."
)


class Stop(BaseException):
    """What nobody catches: Ctrl-C, or the process's end as far as the sync's own code sees it."""


@pytest.fixture(autouse=True)
def mcp_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)


def stale(as_of: datetime = NOW) -> set[str]:
    """The answer for a copy of the first state of HubSpot: 30 days before `as_of` or more."""
    return {
        d.id
        for d in COMPANY.deals
        if d.stage in OPEN_STAGES and not d.archived and d.updated_at < as_of - timedelta(days=30)
    }


def change(state: HubSpotState) -> tuple[str, str, str]:
    """After the first sync: one stale deal is touched and linked to another contact, one deleted,
    and a contact deleted. Returns the two deals and the contact now linked."""
    touched, deleted = sorted(stale())[:2]
    gone, linked = min(state.records["contacts"]), max(state.records["contacts"])
    state.set_now(NOW + timedelta(minutes=30))
    state.update("deals", touched, dealname="Touched")
    state.link(touched, linked)
    state.archive("deals", deleted)
    state.delete("contacts", gone)
    return touched, deleted, linked


def answer() -> tuple[str | None, datetime, set[str]]:
    a = call().structured_content
    ids = {d["deal_id"] for d in a["deals"]}
    return a["warning"], datetime.fromisoformat(a["data_as_of"]), ids


def assert_good(
    as_of: datetime, capsys: pytest.CaptureFixture[str], without: frozenset[str] = frozenset()
) -> None:
    assert answer() == (None, as_of, stale(as_of) - without)
    assert cli.status(SYNC_URL) == 0, capsys.readouterr().out


# After which call of what a sync is stopped; has raw changed by then; is the source's part over.
STEPS: dict[str, tuple[Any, str, int, bool, bool]] = {
    "the start is marked": (sync, "_mark", 1, False, False),
    "the changes are loaded": (sync, "_load", 1, True, False),
    "the copy is checked": (hubspot, "reconcile", 1, True, False),
    "the deals to link are listed": (hubspot, "deals_to_link", 1, True, False),
    "the links are loaded": (sync, "_load", 2, True, False),
    "the old links are dropped": (hubspot, "drop_orphan_links", 1, True, False),
    "the source's result is written": (sync, "record", 1, True, True),
    "the views are built": (layers, "build", 1, True, True),
    "the questions are checked": (layers, "check_questions", 1, True, True),
}


@pytest.mark.parametrize("step", STEPS)
def test_a_sync_stopped_after_any_step_never_changes_an_answer_without_a_warning(
    config: Config,
    state: HubSpotState,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    step: str,
) -> None:
    where, name, nth, loaded, source_done = STEPS[step]
    run(config)
    assert_good(NOW, capsys)
    touched, deleted, _ = change(state)
    calls = 0
    real = getattr(where, name)

    def stopping(*args: Any) -> Any:
        nonlocal calls
        result = real(*args)
        # the mark of the start writes through `record` too: that call is not counted
        if name != "record" or args[1][0].error is None:
            calls += 1
        if calls == nth:
            raise Stop
        return result

    with monkeypatch.context() as patched:
        patched.setattr(where, name, stopping)
        with pytest.raises(Stop):
            run(config, SYNC_AT + HOUR)
    warning, as_of, ids = answer()
    assert warning == UNFINISHED
    assert as_of == (NOW + HOUR if source_done else NOW)
    assert (ids != stale(as_of)) == loaded
    assert cli.status(SYNC_URL) == 1
    out = capsys.readouterr().out
    assert out.count("started, not finished (still running, or stopped)") == (
        1 if source_done else 3
    )
    run(config, SYNC_AT + 2 * HOUR)
    assert_good(NOW + 2 * HOUR, capsys, frozenset({touched, deleted}))


def test_a_first_sync_that_is_stopped_leaves_no_answer(
    config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(*_: Any) -> None:
        raise Stop

    monkeypatch.setattr(layers, "check_questions", stop)
    with pytest.raises(Stop):
        run(config)
    assert answer()[0] == UNFINISHED  # everything is read: only the last step is missing
    monkeypatch.setattr(hubspot, "reconcile", stop)
    with psycopg2.connect(SYNC_URL) as c, c.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs")
    c.close()
    with pytest.raises(Stop):
        run(config, SYNC_AT + HOUR)
    out = call()
    assert out.is_error and "No sync has finished yet" in out.content[0].text


def test_a_killed_sync_warns_until_the_next_good_one(
    config: Config, state: HubSpotState, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run(config)
    touched, deleted, _ = change(state)
    listing, release = threading.Event(), threading.Event()

    def hold() -> None:  # the id list of the check: the load is committed by then
        method, path = state.requests[-1]
        if method == "GET" and path.endswith("/contacts") and "/objects/" in path:
            listing.set()
            release.wait(60)

    state.on_request(hold)
    env = {k: v for k, v in os.environ.items() if not k.startswith("SEAMJOIN_")} | {
        "SEAMJOIN_DEPLOYMENT": str(hubspot_only()),
        "SEAMJOIN_DB_URL": SYNC_URL,
        "SEAMJOIN_HUBSPOT_TOKEN": TOKEN,
        "SEAMJOIN_HUBSPOT_BASE_URL": config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
        "SEAMJOIN_PIPELINES_DIR": str(config.pipelines_dir),
    }
    child = subprocess.Popen([sys.executable, "-m", "seamjoin.cli", "sync"], env=env)
    try:
        assert listing.wait(60)
        assert answer()[:2] == (UNFINISHED, NOW)  # still running
        child.send_signal(signal.SIGKILL)
        assert child.wait(30) == -signal.SIGKILL
    finally:
        child.kill()
        child.wait(30)
        release.set()
    warning, as_of, ids = answer()
    assert (warning, as_of) == (UNFINISHED, NOW)
    assert touched in stale() - ids  # its new version is in the copy
    assert cli.status(SYNC_URL) == 1
    for _ in range(100):  # Postgres frees the dead process's lock when it sees its socket closed
        if not rows(SYNC_URL, "SELECT 1 FROM pg_locks WHERE relation = %s::regclass", sync.LOCK):
            break
        time.sleep(0.05)
    run(config, SYNC_AT + 2 * HOUR)
    assert_good(NOW + 2 * HOUR, capsys, frozenset({touched, deleted}))


def test_a_tool_answers_in_time_at_every_wait_for_hubspot(
    config: Config, state: HubSpotState
) -> None:
    run(config)
    change(state)
    seen: list[tuple[str, Any]] = []
    asking = threading.Lock()

    def look() -> None:  # while the sync waits for this request
        with asking:
            path = state.requests[-1][1]
            held = rows(SYNC_URL, HELD)
            started = time.monotonic()
            out = call()
            ok = not out.is_error and out.structured_content["warning"] == UNFINISHED
            seen.append((path, (held, ok, time.monotonic() - started < 2)))

    state.on_request(look)
    run(config, SYNC_AT + HOUR)
    paths = [p for p, _ in seen]
    for part in ("/properties/", "/search", "/owners/", "/pipelines/", "/objects/2026-09/contacts",
                 "/objects/2026-09/deals", "/associations/"):  # fmt: skip
        assert any(part in p for p in paths), part
    assert {p: got for p, got in seen if got != ([], True, True)} == {}


def test_an_open_reader_does_not_hold_the_start_of_a_sync(config: Config) -> None:
    # An ALTER TABLE at the start would wait for it, and every tool would wait behind that.
    run(config)
    with closing(psycopg2.connect(MCP_URL)) as reader, reader.cursor() as cur:
        cur.execute("SELECT * FROM business.freshness")
        with closing(psycopg2.connect(SYNC_URL, options="-c lock_timeout=1s")) as c:
            sync.ensure_table(c.cursor())


def test_a_failure_while_reading_links_dates_the_answer_before_them(
    config: Config, state: HubSpotState, capsys: pytest.CaptureFixture[str]
) -> None:
    run(config)
    touched, _, linked = change(state)

    def broken(status: int, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 500, body

    links = "SELECT 1 FROM core.deal_contacts WHERE deal_id = %s AND person_id = %s"
    state.rewrite_associations = broken
    with pytest.raises(Exception, match="associations"):
        hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01, max_attempts=1)
        sync.run(config, now_ms=ms(SYNC_AT + HOUR), hub=hub)
    warning, as_of, ids = answer()
    # what is missing is a link made after the data time; the deal itself is already new
    assert (warning, as_of) == (FAILED.format("PipelineStepFailed"), NOW)
    assert touched not in ids and not rows(SYNC_URL, links, touched, linked)
    state.rewrite_associations = None
    run(config, SYNC_AT + 2 * HOUR)
    assert answer()[:2] == (None, NOW + 2 * HOUR)
    assert rows(SYNC_URL, links, touched, linked)
    assert cli.status(SYNC_URL) == 0


def test_what_the_last_check_found_is_still_told_after_a_later_failure(
    config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    run(config)
    deal = min(stale())
    with admin.cursor() as cur:
        cur.execute("DELETE FROM raw.hubspot_deals WHERE id = %s", (deal,))
    admin.commit()
    hub = blind(HubSpot(config, search_interval_s=0), deal)
    sync.run(config, now_ms=ms(SYNC_AT + HOUR), hub=hub)
    lost = (
        "The last finished check found 1 HubSpot deal(s) missing from or outdated in the copy. "
        "This answer may be incomplete."
    )
    assert answer() == (lost, NOW + HOUR, stale(NOW + HOUR) - {deal})

    def broken(*_: Any) -> None:
        raise RuntimeError("source unreachable")

    monkeypatch.setattr(hubspot, "resources", broken)
    with pytest.raises(RuntimeError):
        run(config, SYNC_AT + 2 * HOUR)
    # the lost deal changed before the data time: the failure alone would not say it is missing
    failed = FAILED.format("RuntimeError")
    assert answer() == (f"{failed} {lost}", NOW + HOUR, stale(NOW + HOUR) - {deal})


def test_views_that_could_not_be_built_or_checked_are_told_until_they_are(
    config: Config, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = "CREATE VIEW business.mine AS SELECT deal_id, deal_name FROM {};\n"
    select = "-- answer\nSELECT deal_id, deal_name{} FROM business.mine\n"
    folder = deployment(
        tmp_path, mine=(view.format("business.open_deals") + select.format(""), TOML)
    )
    mine = replace(config, deployment=folder)
    run(mine)
    for n, broken in enumerate((
        view.format("business.no_such") + select.format(""),  # the build fails: the old view stays
        view.format("business.open_deals") + select.format(", 1 AS more"),  # the check fails
    ), 1):  # fmt: skip
        (folder / "questions" / "mine.sql").write_text(broken)
        with pytest.raises(ConfigError, match="^the data was loaded, but"):
            run(mine, SYNC_AT + n * HOUR)
        warning, as_of, _ = answer()  # of another question of the folder: it follows no edit too
        assert warning == (
            "The last sync could not rebuild the views or check the questions (ConfigError). This "
            "answer may follow older definitions than its description."
        )
        assert as_of == NOW + n * HOUR  # the data itself is of this sync
        assert cli.status(SYNC_URL) == 1
        assert "views and questions: latest sync " in (out := capsys.readouterr().out)
        assert out.splitlines()[2].endswith(": failed (ConfigError)")
    (folder / "questions" / "mine.sql").write_text(
        view.format("business.open_deals") + select.format("")
    )
    run(mine, SYNC_AT + 3 * HOUR)
    assert_good(NOW + 3 * HOUR, capsys)


def test_views_follow_the_folder_although_a_source_failed(
    config: Config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run(config)

    def broken(*_: Any) -> None:
        raise RuntimeError("source unreachable")

    monkeypatch.setattr(hubspot, "resources", broken)
    folder = deployment(tmp_path, mine=(
        "CREATE VIEW business.mine AS SELECT * FROM business.open_deals;\n"
        + SQL.replace("business.open_deals", "business.mine"), TOML))  # fmt: skip
    with pytest.raises(RuntimeError, match="source unreachable"):
        run(replace(config, deployment=folder), SYNC_AT + HOUR)
    out = ask(folder, "mine")
    assert not out.is_error and out.structured_content["things"]
    assert out.structured_content["warning"] == FAILED.format("RuntimeError")


OLD_FRESHNESS = """
CREATE VIEW business.freshness AS
SELECT DISTINCT ON (r.source, r.object) r.source, r.object,
       (SELECT max(c.as_of) FROM meta.sync_runs c
        WHERE (c.source, c.object) = (r.source, r.object) AND c.error IS NULL) AS as_of,
       r.finished_at, r.ok, r.lost, r.refused_empty_source, r.error
FROM meta.sync_runs r
WHERE r.object <> 'sync'
ORDER BY r.source, r.object, r.id DESC;
"""


def test_an_older_database_answers_and_the_next_sync_brings_it_up_to_date(
    config: Config, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The version before: no state of the views, its own freshness view, the owners' e-mails."""
    real_columns, real_owners, real_texts = (
        hubspot.source.columns, HubSpot.owners, layers.sql_texts,
    )  # fmt: skip

    def old_texts(c: Config) -> dict[str, str]:
        texts = real_texts(c) | {"business": OLD_FRESHNESS}
        name = "first_name, last_name\nFROM raw.hubspot_owners"
        assert name in texts["hubspot"]
        texts["hubspot"] = texts["hubspot"].replace(name, name.replace("\n", ", email\n"))
        return texts

    with monkeypatch.context() as before:
        before.setattr(
            hubspot.source,
            "columns",
            lambda t: real_columns(t | ({"email": "text"} if "first_name" in t else {})),
        )
        before.setattr(
            HubSpot, "owners", lambda s: ({**o, "email": "o@example.org"} for o in real_owners(s))
        )
        before.setattr(layers, "sql_texts", old_texts)
        run(config)
    emails = "SELECT count(email) FROM raw.hubspot_owners"
    assert rows(SYNC_URL, emails)[0][0] > 0
    with psycopg2.connect(SYNC_URL) as c, c.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs WHERE source = 'seamjoin'")
    c.close()
    assert_good(NOW, capsys)
    run(config, SYNC_AT + HOUR)
    assert_good(NOW + HOUR, capsys)
    assert rows(SYNC_URL, emails) == [(0,)]
    assert rows(SYNC_URL, "SELECT count(*) FROM business.freshness") == [(3,)]
    # and one from before the table had its last column
    with psycopg2.connect(SYNC_URL) as c, c.cursor() as cur:
        cur.execute("ALTER TABLE meta.sync_runs DROP COLUMN error CASCADE; DELETE FROM meta.layers")
    c.close()
    run(config, SYNC_AT + 2 * HOUR)
    assert_good(NOW + 2 * HOUR, capsys)
