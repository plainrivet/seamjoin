"""The state of the copy as an answer and `seamjoin status` tell it: a sync that is running, was
stopped at any step, or failed, against a real Postgres, the emulated HubSpot and the real tool.

Every sync here comes after a good one and after changes in HubSpot that change the answer, so an
answer without its warning would be a changed answer nobody is told about.
"""

import asyncio
import os
import shutil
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
import requests
from deployment import DEMO, hubspot_only
from mcp import Client
from test_layers import (
    COMPANY,
    MCP_URL,
    NOW,
    SYNC_AT,
    SYNC_URL,
    TOKEN,
    VIEWDEFS,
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

from seamjoin import cli, layers, questions, sync
from seamjoin.config import Config, ConfigError, SyncError, read_settings
from seamjoin.connectors import hubspot
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.demo.company import OPEN_STAGES
from seamjoin.demo.hubspot import HubSpotState
from seamjoin.mcp.server import build_server
from seamjoin.mcp.server import connect as server_connection
from seamjoin.meta import LATEST, Run, record

pytestmark = pytest.mark.db
FIXTURES = (admin, config, state)  # used below by name only: pytest finds them here

HOUR = timedelta(hours=1)
UNFINISHED = (
    "A sync has started and not finished: it is still running or was stopped. Changes after the "
    "data time may be missing or only partly in the copy, and edits to the deployment's files may "
    "not be in effect."
)
STOPPED = (
    "The last sync did not finish ({}): its settings stopped it, or it could not rebuild the views "
    "or check the questions. The views are still those of an earlier sync, and changes after the "
    "data time may be missing."
)
DIFFERENT = (
    "This server started with other definitions than the views in the database were built from: the "
    "deployment's files or seamjoin changed and no good sync followed, or one did and the server "
    "was not restarted, or another folder was synced into this database. This answer may not fit "
    "its description. Run the sync, then restart the server."
)
OLD = (
    "The data is more than {} hours old, the limit set for this deployment: later changes may be "
    "missing. Check that the sync still runs."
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


def status(folder: Path | None = None) -> int:
    folder = folder or hubspot_only()
    return cli.status(Config(SYNC_URL, folder, read_settings(folder), {}))


def assert_good(
    as_of: datetime, capsys: pytest.CaptureFixture[str], without: frozenset[str] = frozenset()
) -> None:
    assert answer() == (None, as_of, stale(as_of) - without)
    assert status() == 0, capsys.readouterr().out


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
    assert status() == 1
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
    out = call()  # everything is read: only the last step, which makes the views, is missing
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
    assert status() == 1
    lock_freed()
    run(config, SYNC_AT + 2 * HOUR)
    assert_good(NOW + 2 * HOUR, capsys, frozenset({touched, deleted}))


def lock_freed() -> None:
    """Postgres frees a dead process's lock when it sees its socket closed."""
    for _ in range(100):
        if not rows(SYNC_URL, "SELECT 1 FROM pg_locks WHERE relation = %s::regclass", sync.LOCK):
            break
        time.sleep(0.05)


INTERRUPTED = """if True:
    import os, signal, sys
    signal.signal(signal.SIGINT, signal.default_int_handler)  # a background job may ignore it
    from dlt.common.storages import LoadStorage
    from dlt.common.storages.load_package import PackageStorage
    from seamjoin import cli, layers
    from seamjoin.connectors.hubspot import HubSpot
    where, name, sig, start = {
        "Ctrl-C while reading": (HubSpot, "changed", signal.SIGINT, ""),
        "Ctrl-C while loading": (PackageStorage, "start_job", signal.SIGINT, ""),
        "Ctrl-C at the end of a load": (LoadStorage, "complete_load_package", signal.SIGINT, ""),
        # its row is in Postgres; dlt has not noted that yet, and would insert it again
        "killed after an insert": (PackageStorage, "save_pending_transition", signal.SIGKILL,
                                   "_dlt_pipeline_state"),
    }[sys.argv[1]]
    real = getattr(where, name)
    def interrupted(self, *args, **more):
        global sig
        if sig and str([*args, ""][1]).startswith(start):
            sig, now = None, sig
            os.kill(os.getpid(), now)
        return real(self, *args, **more)
    setattr(where, name, interrupted)
    layers.build = lambda *_: print("went on")
    sys.exit(cli.main(["sync"]))
"""
SAID = "seamjoin: stopped; the next sync reads again what is missing\n"


@pytest.mark.parametrize(
    ("moment", "ended"),
    [
        ("Ctrl-C while reading", (130, "", SAID)),
        ("Ctrl-C while loading", (130, "", SAID)),
        ("Ctrl-C at the end of a load", (130, "", SAID)),
        ("killed after an insert", (-signal.SIGKILL, "", "")),
    ],
)
def test_an_interrupted_sync_stops_and_the_next_one_reads_what_is_missing(
    config: Config,
    state: HubSpotState,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    moment: str,
    ended: tuple[int, str, str],
) -> None:
    run(config)
    touched, deleted, _ = change(state)
    env = {k: v for k, v in os.environ.items() if not k.startswith("SEAMJOIN_")} | {
        "SEAMJOIN_DEPLOYMENT": str(hubspot_only()),
        "SEAMJOIN_DB_URL": SYNC_URL,
        "SEAMJOIN_HUBSPOT_TOKEN": TOKEN,
        "SEAMJOIN_HUBSPOT_BASE_URL": config.env["SEAMJOIN_HUBSPOT_BASE_URL"],
        "SEAMJOIN_PIPELINES_DIR": str(config.pipelines_dir),
    }
    done = subprocess.run(
        [sys.executable, "-c", INTERRUPTED, moment], env=env,
        check=False, capture_output=True, text=True, timeout=60,
    )  # fmt: skip
    assert (done.returncode, done.stdout, done.stderr) == ended
    lock_freed()
    assert answer()[0] == UNFINISHED

    def second_read(*_: Any) -> None:
        pytest.fail("the check had to find what the cursor had passed")

    monkeypatch.setattr(hubspot, "reread", second_read)
    run(config, SYNC_AT + 2 * HOUR)
    assert_good(NOW + 2 * HOUR, capsys, frozenset({touched, deleted}))


def test_a_rebuild_and_an_answer_do_not_wait_for_each_other(config: Config) -> None:
    run(config)
    question = "SELECT count(*) FROM business.open_deals"
    with closing(psycopg2.connect(MCP_URL)) as reader, reader.cursor() as cur:
        cur.execute("SELECT count(*) FROM business.freshness")  # an answer reads this first
        failed: list[BaseException] = []

        def rebuild() -> None:
            try:
                with closing(psycopg2.connect(SYNC_URL)) as conn:
                    layers.build(conn, layers.sql_texts(config) | {"one more": "SELECT 1"})
                    conn.rollback()
            except BaseException as e:  # noqa: BLE001 - told by the assertion
                failed.append(e)

        thread = threading.Thread(target=rebuild)
        thread.start()
        for _ in range(200):  # until the rebuild waits for the answer
            if rows(
                SYNC_URL,
                "SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database"
                " WHERE NOT l.granted AND d.datname = current_database()",
            ):
                break
            time.sleep(0.05)
        else:
            pytest.fail("the rebuild never waited")
        cur.execute(question)
        reader.rollback()
    thread.join(60)
    assert not thread.is_alive() and not failed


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
    assert status() == 0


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
    before, target = ask(folder, "mine").structured_content["things"], build_server(folder)
    assert before
    for n, broken in enumerate((
        view.format("business.no_such") + select.format(""),  # the build fails
        # the check fails, after a build that would have emptied the view
        view.format("business.open_deals WHERE false") + select.format(", 1 AS more"),
    ), 1):  # fmt: skip
        (folder / "questions" / "mine.sql").write_text(broken)
        with pytest.raises(ConfigError, match="^the data was loaded, but"):
            run(mine, SYNC_AT + n * HOUR)
        a = asked(target, "mine")  # the server started before the edit: it fits the old views
        assert (a["warning"], a["things"]) == (STOPPED.format("ConfigError"), before)
        # the data itself is of this sync
        assert datetime.fromisoformat(a["data_as_of"]) == NOW + n * HOUR
        assert status(folder) == 1
        assert "settings, views and questions: latest sync " in (out := capsys.readouterr().out)
        assert out.splitlines()[2].endswith(": failed (ConfigError)")
    (folder / "questions" / "mine.sql").write_text(
        view.format("business.open_deals") + select.format("")
    )
    run(mine, SYNC_AT + 3 * HOUR)
    assert asked(target, "mine")["warning"] is None
    assert status(folder) == 0


def test_data_older_than_the_folders_limit_is_told(
    config: Config, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run(config)
    age = (datetime.now(NOW.tzinfo) - NOW) // HOUR  # whole hours since the data time
    toml = (hubspot_only() / "seamjoin.toml").read_text()
    for limit, old in ((age, True), (age + 2, False), (None, False)):
        folder = tmp_path / str(limit)
        shutil.copytree(hubspot_only(), folder)
        line = f"stale_after_hours = {limit}\n" if limit else ""
        (folder / "seamjoin.toml").write_text(line + toml)
        run(replace(config, deployment=folder, settings=read_settings(folder)))
        server = build_server(folder)
        told = OLD.format(limit) if old else None
        assert asked(server, "stale_deals")["warning"] == told
        assert {s["warning"] for s in asked(server, "describe")["sources"]} == {told}
        capsys.readouterr()
        assert status(folder) == (1 if old else 0)
        assert capsys.readouterr().out.count("older than stale_after_hours") == (2 if old else 0)


def test_old_data_is_told_beside_a_failed_sync(
    config: Config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "folder"
    shutil.copytree(hubspot_only(), folder)
    toml = (folder / "seamjoin.toml").read_text()
    (folder / "seamjoin.toml").write_text("stale_after_hours = 1\n" + toml)
    mine = replace(config, deployment=folder, settings=read_settings(folder))
    run(mine)

    def broken(*_: Any) -> None:
        raise RuntimeError("source unreachable")

    monkeypatch.setattr(hubspot, "resources", broken)
    with pytest.raises(RuntimeError):
        run(mine, SYNC_AT + HOUR)
    told = asked(build_server(folder), "stale_deals")["warning"]
    assert told == f"{FAILED.format('RuntimeError')} {OLD.format(1)}"


def test_status_tells_what_the_folder_names_and_the_copy_lacks(
    config: Config, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run(config)
    assert status() == 0
    capsys.readouterr()
    both = tmp_path / "both"
    shutil.copytree(DEMO, both, ignore=shutil.ignore_patterns(".env"))
    assert status(both) == 1
    out = capsys.readouterr().out
    assert "postgres visits: never synced\n" in out
    assert "not those of the folder's files: run the sync" in out
    assert out.count("never synced") == 1
    edited = tmp_path / "edited"
    shutil.copytree(hubspot_only(), edited)
    assert status(edited) == 0
    question = edited / "questions" / "stale_deals.sql"
    question.write_text(question.read_text() + "\n-- a line")
    assert status(edited) == 1
    assert "not those of the folder's files" in capsys.readouterr().out
    question.write_bytes("-- звіт".encode("cp1251"))
    with pytest.raises(ConfigError, match="stale_deals.sql is not UTF-8"):
        status(edited)


def test_status_does_not_send_to_a_second_sync_while_one_runs(
    config: Config, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def stopping(*_: Any) -> None:
        raise Stop

    monkeypatch.setattr(hubspot, "resources", stopping)
    with pytest.raises(Stop):
        run(config)
    capsys.readouterr()
    assert status() == 1
    out = capsys.readouterr().out
    assert "started, not finished" in out and "run the sync" not in out


@pytest.mark.parametrize("wrong", ["the token", "a right", "a page", "no server", "HTTP 500"])
def test_a_source_that_refuses_is_one_line_without_the_token(
    config: Config,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    wrong: str,
) -> None:
    for name, value in config.env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("SEAMJOIN_DB_URL", config.db_url)
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(config.deployment))
    # one attempt: the waits between them are the client's own
    monkeypatch.setattr(HubSpot.__init__, "__kwdefaults__", HubSpot.__init__.__kwdefaults__ | {"max_attempts": 1})  # fmt: skip
    if wrong == "the token":
        monkeypatch.setenv("SEAMJOIN_HUBSPOT_TOKEN", "canary-token")
        told = (
            "HubSpot refused the token (HTTP 401): it is wrong, expired, or lacks the right to"
            " read /crm/properties/2026-09/contacts"
        )
    elif wrong == "no server":
        monkeypatch.setenv("SEAMJOIN_HUBSPOT_BASE_URL", "http://127.0.0.1:1")
        told = "HubSpot gave no answer to /crm/properties/2026-09/contacts (ConnectionError): sync again later"
    elif wrong in ("a right", "HTTP 500"):
        status = 403 if wrong == "a right" else 500
        send = requests.Session.send

        def answered(*args: Any, **kwargs: Any) -> Any:
            resp = send(*args, **kwargs)
            resp.status_code = status
            return resp

        monkeypatch.setattr(requests.Session, "send", answered)
        told = (
            "HubSpot refused the token (HTTP 403): it is wrong, expired, or lacks the right to read"
            " /crm/properties/2026-09/contacts"
            if status == 403
            else "HubSpot gave no answer to /crm/properties/2026-09/contacts (HTTP 500): sync again later"
        )
    else:  # raised while dlt reads the source, which wraps it

        def broken(*_: Any, **__: Any) -> Any:
            raise SyncError("HubSpot contacts: a strange page")

        monkeypatch.setattr(HubSpot, "_search", broken)
        told = "HubSpot contacts: a strange page"
    assert cli.main(["sync"]) == 1
    assert capsys.readouterr().err.splitlines()[-1] == f"seamjoin: the sync failed: {told}"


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


def asked(target: Any, name: str) -> dict[str, Any]:
    """The answer of a server that is already running."""

    async def go() -> Any:
        async with Client(target) as c:
            return (await c.call_tool(name, {})).structured_content

    return dict(asyncio.run(go()))


def test_a_server_and_views_of_different_files_warn_until_both_follow(
    config: Config, tmp_path: Path
) -> None:
    sql = "CREATE VIEW business.mine AS SELECT deal_id, deal_name FROM business.open_deals{};\n"
    select = "-- answer\nSELECT deal_id, deal_name FROM business.mine\n"
    folder = deployment(tmp_path, mine=(sql.format("") + select, TOML))
    mine = replace(config, deployment=folder)
    run(mine)
    old = build_server(folder)
    assert asked(old, "mine")["warning"] is None and asked(old, "mine")["things"]
    (folder / "questions" / "mine.sql").write_text(sql.format(" WHERE false") + select)
    # edited, the server restarted, not synced: the new files over the old views
    new = build_server(folder)
    assert asked(new, "mine")["warning"] == DIFFERENT and asked(new, "mine")["things"]
    assert asked(old, "mine")["warning"] is None
    run(mine, SYNC_AT + HOUR)
    # synced, the first server not restarted
    assert asked(old, "mine")["warning"] == DIFFERENT and not asked(old, "mine")["things"]
    assert {s["warning"] for s in asked(old, "describe")["sources"]} == {DIFFERENT}
    assert asked(new, "mine")["warning"] is None
    # another folder synced into the same database
    run(config, SYNC_AT + 2 * HOUR)
    assert asked(new, "stale_deals")["warning"] == DIFFERENT
    assert answer()[0] is None


def test_any_file_that_decides_an_answer_changes_the_fingerprint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def now(folder: Path) -> str:
        return questions.fingerprint(folder, read_settings(folder))

    folder, package = tmp_path / "folder", tmp_path / "package"
    shutil.copytree(DEMO, folder, ignore=shutil.ignore_patterns(".env"))
    first = now(DEMO)
    assert now(folder) == first  # where the folder is does not matter
    shutil.copytree(Path(questions.__file__).parent, package)
    monkeypatch.setattr(questions, "__file__", str(package / "questions.py"))
    assert now(folder) == first
    seen = {first}
    for path, old, new in (
        (folder / "seamjoin.toml", 'country_code = "380"', 'country_code = "48"'),
        (folder / "seamjoin.toml", '["inspection", "estimate"]', '["estimate"]'),
        (folder / "translate" / "visits.sql", "client_name", "NULL::text AS client_name"),
        (folder / "questions" / "missed_visits.sql", "-- answer", "-- one more line\n-- answer"),
        (folder / "questions" / "missed_visits.toml", "description", "# a line\ndescription"),
        (package / "layers" / "match.sql", "CREATE VIEW", "-- new\nCREATE VIEW"),
        (package / "connectors" / "hubspot" / "core.sql", "CREATE VIEW", "-- new\nCREATE VIEW"),
    ):
        text = path.read_text()
        assert old in text
        path.write_text(text.replace(old, new, 1))
        assert now(folder) not in seen, path
        seen.add(now(folder))
    # translate files are built by name: another name is another order
    (folder / "translate" / "visits.sql").rename(folder / "translate" / "a.sql")
    assert now(folder) not in seen


@pytest.mark.parametrize("wrong", ["a missing token", "seamjoin.toml", ".env"])
def test_a_sync_its_settings_refuse_is_told_until_a_good_one(
    config: Config,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    wrong: str,
) -> None:
    folder = tmp_path / "deployment"
    shutil.copytree(hubspot_only(), folder)
    mine = replace(config, deployment=folder)
    run(mine)
    for name, value in config.env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(folder))
    toml = (folder / "seamjoin.toml").read_text()
    if wrong == "a missing token":
        monkeypatch.setenv("SEAMJOIN_HUBSPOT_TOKEN", "")
    elif wrong == ".env":
        (folder / ".env").write_text("not a setting\n")
    else:
        (folder / "seamjoin.toml").write_text(toml.replace("timezone", "zone"))
    assert cli.main(["sync"]) == 2
    (folder / "seamjoin.toml").write_text(toml)
    (folder / ".env").unlink(missing_ok=True)
    assert answer() == (STOPPED.format("ConfigError"), NOW, stale())
    capsys.readouterr()
    assert status() == 1
    assert "settings, views and questions: latest sync " in (out := capsys.readouterr().out)
    assert out.count("failed (ConfigError)") == 1 and out.count(": ok") == 2
    run(mine, SYNC_AT + HOUR)
    assert_good(NOW + HOUR, capsys)


def test_a_refused_sync_without_a_database_address_writes_nowhere(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # an empty address would be read as the machine's default database
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(hubspot_only()))
    monkeypatch.setenv("SEAMJOIN_DB_URL", " ")
    marked: list[Any] = []
    monkeypatch.setattr(sync, "_mark", lambda *a: marked.append(a))
    assert cli.main(["sync"]) == 2 and not marked


@pytest.mark.parametrize("where", ["the copy is checked", "the questions are checked"])
def test_a_sync_that_lost_its_lock_never_says_ok(
    config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    run(config)
    module, name, *_ = STEPS[where]
    real = getattr(module, name)

    def cut(*args: Any) -> Any:
        result = real(*args)
        with admin.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE relation = %s::regclass",
                (sync.LOCK,),
            )
            assert cur.rowcount == 1
        admin.commit()
        return result

    with monkeypatch.context() as patched:
        patched.setattr(module, name, cut)
        with pytest.raises(sync.SyncFailed, match="another may have run at the same time"):
            run(config, SYNC_AT + HOUR)
    warning, as_of, _ = answer()
    if where == "the copy is checked":
        assert warning == f"{FAILED.format('SyncFailed')} {STOPPED.format('SyncFailed')}"
        assert as_of == NOW
    else:
        assert warning == STOPPED.format("SyncFailed") and as_of == NOW + HOUR
    assert status() == 1
    run(config, SYNC_AT + 2 * HOUR)
    assert answer()[0] is None


def watched(monkeypatch: pytest.MonkeyPatch, look: Any) -> None:
    """`look(statement)` before and after every statement any connection of the sync runs. What
    another connection sees then is what a sync stopped at that point leaves behind."""
    connect = psycopg2.connect

    class Cursor(psycopg2.extensions.cursor):  # type: ignore[misc]
        def execute(self, query: Any, args: Any = None) -> None:
            text = query.decode() if isinstance(query, bytes) else str(query)
            look(text)
            super().execute(query, args)
            look(text)

    monkeypatch.setattr(
        psycopg2, "connect", lambda *a, **k: connect(*a, **{**k, "cursor_factory": Cursor})
    )


def test_no_point_inside_a_load_shows_stages_or_owners_half_replaced(
    config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    run(config)
    shown = "SELECT * FROM business.open_deals ORDER BY deal_id"
    before = rows(SYNC_URL, shown)
    assert before and all(d[2] and d[4] for d in before)  # a stage and a manager's name
    seen: list[tuple[str, bool]] = []
    other = psycopg2.connect(SYNC_URL, options="-c lock_timeout=1s")
    with closing(other), monkeypatch.context() as patched:
        other.autocommit = True
        asking, cur = threading.Lock(), other.cursor()

        def look(text: str) -> None:
            with asking:  # dlt loads several tables at once
                try:
                    cur.execute(shown)
                    seen.append((text, cur.fetchall() == before))
                except psycopg2.errors.LockNotAvailable:  # a tool would wait here
                    seen.append((text, False))

        watched(patched, look)
        run(config, SYNC_AT + HOUR)  # nothing changed in HubSpot
    assert [text for text, same in seen if not same] == []
    for table in ("hubspot_deal_stages", "hubspot_owners"):  # both were replaced meanwhile
        assert any("DELETE FROM" in text and f'"{table}"' in text for text, _ in seen), table


def test_a_reader_open_across_a_load_keeps_its_stages_and_owners(
    config: Config, state: HubSpotState
) -> None:
    run(config)
    shown = "SELECT * FROM business.open_deals ORDER BY deal_id"
    before = rows(MCP_URL, shown)
    with closing(server_connection()) as reader, reader.cursor() as cur:
        cur.execute("SELECT 1 FROM business.freshness")  # the snapshot, as in a tool's call
        stages = state.pipelines[0]["stages"]
        gone = stages.pop(next(i for i, s in enumerate(stages) if s["label"] == before[0][2]))
        state.owners.pop()
        run(config, SYNC_AT + HOUR)
        cur.execute(shown)
        assert cur.fetchall() == before
    after = rows(MCP_URL, shown)
    # what HubSpot no longer lists is gone from the copy
    assert gone["label"] in {d[2] for d in before} - {d[2] for d in after}
    assert len({d[4] for d in after}) == len({d[4] for d in before})  # one name became NULL
    assert None in {d[4] for d in after} and None not in {d[4] for d in before}


def test_the_last_owner_gone_leaves_no_owner(config: Config, state: HubSpotState) -> None:
    run(config)
    state.owners.clear()
    run(config, SYNC_AT + HOUR)
    assert rows(SYNC_URL, "SELECT count(*) FROM raw.hubspot_owners") == [(0,)]


@pytest.mark.parametrize(
    "text",
    [
        "BEGIN; CREATE VIEW core.mine AS SELECT 1 AS one; COMMIT;",
        "CREATE VIEW core.mine AS SELECT 1 AS one; COMMIT;",
        "ROLLBACK; CREATE VIEW core.mine AS SELECT 1 AS one;",
    ],
)
@pytest.mark.parametrize("kind", ["translate", "questions"])
def test_a_file_that_ends_the_transaction_is_named_and_the_old_views_stay(
    config: Config, tmp_path: Path, kind: str, text: str
) -> None:
    folder = deployment(tmp_path, mine=(SQL, TOML))
    (folder / "translate").mkdir()
    mine = replace(config, deployment=folder)
    run(mine)
    before = rows(SYNC_URL, VIEWDEFS)
    path = folder / kind / "mine.sql"
    path.write_text(text + ("\n" + SQL if kind == "questions" else ""))
    (folder / "translate" / "nope.sql").write_text("CREATE VIEW core.nope AS SELECT * FROM nope;")
    with pytest.raises(ConfigError) as e:
        run(mine, SYNC_AT + HOUR)
    file = f"{kind}/mine.sql: BEGIN, COMMIT and ROLLBACK may not be in it"
    if kind == "questions":
        (folder / "translate" / "nope.sql").unlink()
        with pytest.raises(ConfigError) as e:
            run(mine, SYNC_AT + HOUR)
    assert file in str(e.value) and "\n" not in str(e.value)
    assert rows(SYNC_URL, VIEWDEFS) == before
    assert answer()[1:] == (NOW + HOUR, stale(NOW + HOUR))


def test_status_leaves_out_what_the_folder_no_longer_names(
    config: Config, capsys: pytest.CaptureFixture[str]
) -> None:
    run(config)
    with closing(psycopg2.connect(SYNC_URL)) as c:
        record(c, [Run("postgres", "removed", 0, error="RuntimeError"), Run("postgres", "sync", 0)])
    assert status() == 0
    assert "postgres" not in capsys.readouterr().out
    # a table may be called sync: only seamjoin's own row of that name is about a refusal
    assert ("postgres", "sync") in {r[:2] for r in rows(SYNC_URL, LATEST)}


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
        before.setattr(hubspot.source, "WHOLE", "replace")
        run(config)
    emails = "SELECT count(email) FROM raw.hubspot_owners"
    assert rows(SYNC_URL, emails)[0][0] > 0
    with psycopg2.connect(SYNC_URL) as c, c.cursor() as cur:
        cur.execute("DELETE FROM meta.sync_runs WHERE source = 'seamjoin'")
    c.close()
    # the server is new, the views are not
    assert answer() == (DIFFERENT, NOW, stale())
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
