"""The one-command demo, `python -m seamjoin.demo`, against the test server.

It runs with names of this test's own (`prefix`), never the command's. The printed counts are
compared with the generator's planted truth, not with the SQL. Docker itself is never called here:
every test replaces the call. Needs Postgres from `docker compose up -d`.
"""

import asyncio
import functools
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import psycopg2  # type: ignore[import-untyped]
import pytest
from psycopg2 import sql
from test_demo_bookings import clients, ref
from testdb import MAINTENANCE_URL

from seamjoin.demo import __main__ as demo
from seamjoin.demo import bookings_db
from seamjoin.demo.bookings import generate

pytestmark = pytest.mark.db
TELL_REMOVAL = demo._tell_removal


@pytest.fixture(autouse=True)
def environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """`main` sets these variables for its process: put back after each test. No Docker."""
    monkeypatch.setenv("RUNTIME__INTERCEPT_SIGNALS", "true")
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.setenv(name, "corp.example")
    monkeypatch.setattr(demo, "_tell_removal", lambda _: None)


@pytest.fixture
def server(test_database: None) -> Iterator[Any]:
    conn = psycopg2.connect(MAINTENANCE_URL)
    conn.autocommit = True
    with conn.cursor() as cur:
        yield cur
    conn.close()


def clear(server: Any, prefix: str) -> None:
    for kind, ends in (("DATABASE", ("", "_bookings")), ("ROLE", ("_sync", "_mcp"))):
        force = " WITH (FORCE)" if kind == "DATABASE" else ""
        for end in ends:
            name = sql.Identifier(prefix + end)
            server.execute(sql.SQL(f"DROP {kind} IF EXISTS {{}}{force}").format(name))


@pytest.fixture
def prefix(server: Any) -> Iterator[str]:
    name = f"seamjoin_t_{os.getpid()}_{secrets.token_hex(3)}"
    yield name
    clear(server, name)


def made(server: Any, prefix: str) -> set[str]:
    server.execute(
        """SELECT datname FROM pg_database WHERE starts_with(datname, %s)
           UNION ALL SELECT rolname FROM pg_roles WHERE starts_with(rolname, %s)""",
        (prefix, prefix),
    )
    return {name for (name,) in server.fetchall()}


def planted(now: datetime) -> dict[str, int]:
    data = generate(demo.SEED, now)
    truth = data["truth"]
    missed = truth["missed_visits"]
    ids, matching = set(missed["visit_ids"]), truth["matching"]
    nobody = sum(
        v["id"] in ids for c in clients(data["visits"]) if ref(c) in matching["none"] for v in c
    )
    return {
        "total": missed["total"],
        "open": missed["with_open_deal"],
        "ambiguous": missed["ambiguous"],
        "nobody": nobody,
        "not_open": missed["total"] - missed["with_open_deal"] - missed["ambiguous"] - nobody,
    }


def printed(text: str) -> dict[str, int]:
    found = {}
    for name, pattern in (
        ("total", r"(\d+)  visits missed or cancelled"),
        ("open", r"(\d+)    the client has an open deal"),
        ("not_open", r"(\d+)    no open deal found"),
        ("ambiguous", r"(\d+) match several"),
        ("nobody", r"(\d+) match none"),
    ):
        (value,) = re.findall(pattern, text)
        found[name] = int(value)
    return found


def test_the_printed_counts_are_the_planted_ones_twice_in_a_row(
    prefix: str, server: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    asked, ask = [], demo.ask
    monkeypatch.setattr(demo, "ask", lambda url: asked.append(urlsplit(url).username) or ask(url))
    before = datetime.now(UTC)
    demo.run(MAINTENANCE_URL, prefix=prefix)  # at this moment, as the command runs
    first = capsys.readouterr().out
    truth = planted(before)
    assert printed(first) == truth and min(truth.values()) > 0
    assert "Warning" not in first
    (stamp,) = re.findall(r"Data as of (\d\d \w+ \d\d:\d\d)", first)
    # the sync's five minutes and a few to run: compared as printed, so any day of the year will do
    recent = [before - timedelta(minutes=m) for m in range(9)]
    assert stamp in {f"{t.astimezone(ZoneInfo('Europe/Kyiv')):%d %B %H:%M}" for t in recent}

    # the mark is the start of the comment: a role of a demo with other words after it is ours
    server.execute(
        sql.SQL("COMMENT ON ROLE {} IS {}").format(
            sql.Identifier(f"{prefix}_sync"), sql.Literal(f"{demo.MARK}, which replaces it")
        )
    )
    other = datetime(2026, 11, 25, 15, tzinfo=UTC)
    demo.run(MAINTENANCE_URL, prefix=prefix, now=other)
    second = capsys.readouterr().out
    assert printed(second) == planted(other)
    assert "Monday 23 November 2026 (Europe/Kyiv time)\n  Data as of 25 November 17:00" in second
    names = {prefix, *(prefix + e for e in ("_bookings", "_sync", "_mcp"))}
    assert made(server, prefix) == names and all(n in second.splitlines()[-1] for n in names)
    assert asked == [f"{prefix}_mcp"] * 2  # "a role that can only read"


def test_a_failed_check_of_the_copy_gives_no_answer(
    prefix: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(demo.sync, "run", lambda *_, **__: [SimpleNamespace(ok=False)])
    with pytest.raises(demo.DemoError, match="the copy incomplete"):
        demo.run(MAINTENANCE_URL, prefix=prefix)


def test_a_proxy_of_the_machine_is_not_asked_for_the_emulator(
    prefix: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("HTTP_PROXY", "http_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:1")  # nobody listens there
    monkeypatch.setattr(demo, "local_postgres", lambda *_: MAINTENANCE_URL)
    monkeypatch.setattr(demo, "run", functools.partial(demo.run, prefix=prefix))
    assert demo.main() == 0
    assert os.environ["NO_PROXY"] == os.environ["no_proxy"] == "corp.example,127.0.0.1,localhost"


def test_an_mcp_server_that_does_not_start_says_why_without_its_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shutil.copytree(demo.DEPLOYMENT, tmp_path, dirs_exist_ok=True, ignore=lambda *_: [".env"])
    (tmp_path / ".env").write_text("not a setting\n")
    monkeypatch.setattr(demo, "DEPLOYMENT", tmp_path)
    with pytest.raises(demo.DemoError) as e:
        asyncio.run(demo.ask("postgresql://someone:hidden-word@127.0.0.1:1/x"))
    assert str(e.value).endswith(f"seamjoin: {tmp_path / '.env'} line 1: not NAME=value")
    assert "hidden-word" not in str(e.value)


def test_a_warning_and_a_week_not_over_are_printed_only_when_they_are_so() -> None:
    counts = ("total_visits", "with_open_deal", "no_open_deal", "cannot_tell", "ambiguous")
    week = dict.fromkeys((*counts, "no_contact"), 1)
    week |= {"week_starts_at": "2026-11-22T22:00:00Z", "week_ends_at": "2026-11-29T22:00:00Z"}

    def text(as_of: str, warning: str | None) -> str:
        answer = {"data_as_of": as_of, "warning": warning, "weeks": [week]}
        return demo.readable(answer, "Europe/Kyiv")

    during, after = (
        text("2026-11-29T21:59:00Z", "Some is lost."),
        text("2026-11-29T22:00:00Z", None),
    )
    assert "  Warning: Some is lost.\n" in during and "the week was not over" in during
    assert "Warning" not in after and "not over" not in after


def test_a_database_the_demo_did_not_make_is_left_alone(prefix: str, server: Any) -> None:
    name = f"{prefix}_bookings"
    url = bookings_db.database_url(MAINTENANCE_URL, name)
    bookings_db.create_database(MAINTENANCE_URL, name)
    bookings_db.load_visits(url, generate(1, datetime(2026, 12, 1, tzinfo=UTC))["visits"])
    with pytest.raises(demo.DemoError, match=f"database {name} exists and this demo did not make"):
        demo.run(MAINTENANCE_URL, prefix=prefix)
    assert made(server, prefix) == {name}  # refused before the first change
    conn = psycopg2.connect(url)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM visits")
        assert cur.fetchone()[0] > 0
    conn.close()


def test_a_run_stopped_between_two_steps_does_not_block_the_next(
    prefix: str, server: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = psycopg2.connect

    class Cursor(psycopg2.extensions.cursor):  # type: ignore[misc]
        def execute(self, query: Any, args: Any = None) -> None:
            super().execute(query, args)
            text = query if isinstance(query, str) else query.as_string(self)
            if text.startswith("CREATE"):  # the worst moment: made, and the next step not taken
                left.append(text)
                if len(left) == stop:
                    raise KeyboardInterrupt

    for stop in (1, 2, 3, 4):  # two roles, two databases: none is there before the first round
        left: list[str] = []
        with monkeypatch.context() as patch:
            patch.setattr(
                demo.psycopg2, "connect", lambda *a, **k: connect(*a, **k, cursor_factory=Cursor)
            )
            with pytest.raises(KeyboardInterrupt), demo.own_databases(MAINTENANCE_URL, prefix):
                pass
        assert len(left) == stop
        with demo.own_databases(MAINTENANCE_URL, prefix):
            pass
        clear(server, prefix)


def test_a_role_the_demo_did_not_make_keeps_its_password(prefix: str, server: Any) -> None:
    def role() -> Any:
        server.execute("SELECT * FROM pg_authid WHERE rolname = %s", (f"{prefix}_mcp",))
        return server.fetchone()

    server.execute(
        sql.SQL("CREATE ROLE {} PASSWORD 'theirs' NOLOGIN").format(sql.Identifier(f"{prefix}_mcp"))
    )
    before = role()
    with pytest.raises(demo.DemoError, match=f"role {prefix}_mcp exists"):
        demo.run(MAINTENANCE_URL, prefix=prefix)
    assert role() == before and made(server, prefix) == {f"{prefix}_mcp"}


def test_a_second_run_at_once_and_a_connected_program_are_told_apart(prefix: str) -> None:
    with (
        demo.own_databases(MAINTENANCE_URL, prefix),
        pytest.raises(demo.DemoError, match="another run of the demo"),
        demo.own_databases(MAINTENANCE_URL, prefix),
    ):
        pass
    reader = psycopg2.connect(bookings_db.database_url(MAINTENANCE_URL, prefix))
    with (
        pytest.raises(demo.DemoError, match="a program is connected"),
        demo.own_databases(MAINTENANCE_URL, prefix),
    ):
        pass
    reader.close()


# --- starting Postgres ----------------------------------------------------------------------------


@pytest.fixture
def docker(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """The Docker calls made; each fails as it does when Docker is not running."""
    calls: list[list[str]] = []

    def call(args: list[str], **_: Any) -> Any:
        calls.append(args)
        return subprocess.CompletedProcess(args, 1, "", "a line\nCannot connect to the daemon\n")

    monkeypatch.setattr(demo.subprocess, "run", call)
    return calls


def failed(capsys: pytest.CaptureFixture[str]) -> str:
    """The one line of an error."""
    assert demo.main() == 1
    (line,) = capsys.readouterr().err.splitlines()
    assert line.startswith("seamjoin demo: ")
    return line


def test_the_advice_for_a_port_that_will_not_do_is_true_on_every_later_run(
    docker: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    taken, ours = {56432, 56433, 65535}, set[int]()
    monkeypatch.setattr(demo, "_taken", lambda p: p in taken | ours)
    monkeypatch.setattr(demo, "_answers", lambda url: urlsplit(url).port in ours)
    monkeypatch.setenv("SEAMJOIN_PG_PORT", "56432")
    line = failed(capsys)  # 56433 is somebody's too
    assert "port 56432 is in use" in line and "SEAMJOIN_PG_PORT=56434 " in line
    ours.add(56434)  # the advice was followed: the same command finds that server again
    assert "SEAMJOIN_PG_PORT=56434 " in failed(capsys)
    monkeypatch.setenv("SEAMJOIN_PG_PORT", "65535")  # the last port there is
    assert "SEAMJOIN_PG_PORT=56434 " in failed(capsys)
    for wrong in ("0", "65536", "x"):
        monkeypatch.setenv("SEAMJOIN_PG_PORT", wrong)
        assert "1 to 65535" in failed(capsys)
    assert not docker


@pytest.mark.parametrize("ends", [None, KeyboardInterrupt, demo.DemoError("no")])
@pytest.mark.parametrize("container", ["1a2b", ""])
def test_every_run_says_how_to_remove_a_container_that_exists(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], ends: Any, container: str
) -> None:
    def run(_: str) -> None:
        if ends:
            raise ends

    asked = []

    def docker(args: list[str], **_: Any) -> Any:
        asked.append(args)
        return subprocess.CompletedProcess(args, 0, f"{container}\n", "")

    monkeypatch.setattr(demo, "_tell_removal", TELL_REMOVAL)
    monkeypatch.setattr(demo.subprocess, "run", docker)
    monkeypatch.setattr(demo, "local_postgres", lambda *_: "")  # it answers: a later run too
    monkeypatch.setattr(demo, "run", run)
    monkeypatch.setenv("SEAMJOIN_PG_PORT", "56440")
    demo.main()
    out = capsys.readouterr().out
    assert out.endswith("  docker compose -p seamjoin-demo-56440 down -v\n") == bool(container)
    ((*command, project, clone),) = asked
    assert command == ["docker", "ps", "--all", "--quiet"]  # a stopped one too
    assert project.endswith("compose.project=seamjoin-demo-56440")
    assert clone.endswith(f"compose.project.config_files={demo.ROOT / 'docker-compose.yml'}")

    def absent(*_: Any, **__: Any) -> Any:
        raise FileNotFoundError("docker")

    monkeypatch.setattr(demo.subprocess, "run", absent)
    demo.main()
    assert "docker compose" not in capsys.readouterr().out


def test_a_container_that_does_not_answer_is_not_waited_for_for_ever(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    done = subprocess.CompletedProcess([], 0, "", "")
    monkeypatch.setattr(demo.subprocess, "run", lambda *_, **__: done)
    monkeypatch.setattr(demo, "_taken", lambda _: False)
    monkeypatch.setattr(demo, "_answers", lambda _: False)
    monkeypatch.setattr(demo, "START_SECONDS", -1)
    monkeypatch.setenv("SEAMJOIN_PG_PORT", "56440")
    line = failed(capsys)
    assert "does not answer at 127.0.0.1:56440" in line and "SEAMJOIN_PG_PORT=56441 " in line


def test_a_refusal_of_postgres_says_what_to_do(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def run(_: str) -> None:
        raise psycopg2.OperationalError("a text that may quote a password")

    monkeypatch.setattr(demo, "local_postgres", lambda *_: "")
    monkeypatch.setattr(demo, "run", run)
    line = failed(capsys)
    assert "quote" not in line and "Run it again; if this repeats: Give the demo a" in line


def test_docker_is_asked_only_when_nothing_listens_and_never_to_recreate(
    docker: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with socket.create_server(("127.0.0.1", 0)) as other:
        port = other.getsockname()[1]
    monkeypatch.setenv("SEAMJOIN_PG_PORT", str(port))  # free again
    assert "is Docker running? It said: Cannot connect to the daemon" in failed(capsys)
    (args,) = docker
    assert args[:4] == ["docker", "compose", "-p", f"seamjoin-demo-{port}"]
    assert args[6:] == ["up", "--detach", "--no-recreate", "postgres"]

    def absent(*_: Any, **__: Any) -> Any:
        raise FileNotFoundError("docker")

    monkeypatch.setattr(demo.subprocess, "run", absent)
    assert "Docker is not installed" in failed(capsys)


def test_a_server_that_answers_is_used_without_docker(
    docker: Any, server: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    info = server.connection.info
    if (info.host, info.user) != ("127.0.0.1", "seamjoin"):
        pytest.skip("the test server is not the local container")
    monkeypatch.setenv("PGSSLMODE", "require")  # the container has no TLS
    demo.local_postgres(info.port, info.password)
    assert not docker


def test_ctrl_c_ends_in_one_line_and_leaves_no_connection(prefix: str, server: Any) -> None:
    script = (  # SIGINT: a shell's background job, as a test run may be, hands it down ignored
        "import signal; signal.signal(signal.SIGINT, signal.default_int_handler);"
        "import functools, sys; from seamjoin.demo import __main__ as d;"
        "d.local_postgres = lambda *_: sys.argv[1]; d._tell_removal = lambda _: None;"
        "d.run = functools.partial(d.run, prefix=sys.argv[2]); sys.exit(d.main())"
    )
    run = subprocess.Popen(
        [sys.executable, "-u", "-c", script, MAINTENANCE_URL, prefix],
        env={**os.environ, "PYTHONPATH": str(Path(demo.__file__).parents[2])},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )  # fmt: skip
    try:
        assert run.stdout is not None
        for line in run.stdout:
            if line.startswith("Databases:"):  # the emulator and the sync come next
                break
        run.send_signal(signal.SIGINT)
        _, err = run.communicate(timeout=30)
    finally:
        run.kill()
    assert (run.returncode, err) == (130, "seamjoin demo: stopped; run it again at any time\n")
    with demo.own_databases(MAINTENANCE_URL, prefix):  # nothing holds the databases or the lock
        pass


def test_ctrl_c_that_dlt_turned_into_a_failed_load_is_still_a_stop(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def run(_: str) -> None:
        try:
            raise KeyboardInterrupt
        except KeyboardInterrupt:
            raise demo.sync.SyncFailed("load into raw failed") from None  # as seamjoin.sync does

    monkeypatch.setattr(demo, "local_postgres", lambda *_: "")
    monkeypatch.setattr(demo, "run", run)
    assert demo.main() == 130
    assert capsys.readouterr().err == "seamjoin demo: stopped; run it again at any time\n"
