"""Canaries: no personal data or credential reaches logs, errors, the audit or answers.

The canaries: the generator's personal-data canaries (a contact's name, email and phone, a
prompt injection in a note), a secret pasted into a contact field, and credentials made to be found - the HubSpot token and both role
passwords. A sync and the MCP tool run through success and every failure path the tests can
cause; everything they print, log, raise or return, and every file dlt writes, is searched.
Limit: notes are not emulated and not synced yet (no note reaches raw), so the injection canary
is searched for but cannot appear. Deal names are typed by hand and are returned in answers by
design; a secret typed into one would be returned too (an open decision, not tested here).
What stays on disk: a package whose load failed keeps its data until the next good sync loads
and deletes it (tested: a package left between normalize and load).
"""

import asyncio
import gzip
import json
import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from mcp import Client

from seamjoin import sync
from seamjoin.config import Config
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.demo.company import (
    CANARY_INJECTION,
    CANARY_PII_EMAIL,
    CANARY_PII_NAME,
    CANARY_PII_PHONE,
    CANARY_SECRET,
    generate,
)
from seamjoin.demo.hubspot import HubSpotState, serve
from seamjoin.mcp import server as srv
from seamjoin.roles import MCP, SYNC, setup

pytestmark = pytest.mark.db

ADMIN_URL = "postgresql://seamjoin:seamjoin_local@127.0.0.1:56432/seamjoin"
TOKEN = "pat-canary-token-7f3a"
SYNC_PW, MCP_PW = "canary-sync-pw-7f3a", "canary-mcp-pw-7f3a"
CANARIES = [
    CANARY_PII_NAME, CANARY_PII_EMAIL, CANARY_PII_PHONE, CANARY_INJECTION, "canary-inject-7f3a",
    CANARY_SECRET, TOKEN, SYNC_PW, MCP_PW,
]  # fmt: skip
NOW = datetime(2026, 12, 1, tzinfo=UTC)
COMPANY = generate(1, NOW)


def url(role: str, pw: str, port: int = 56432) -> str:
    return f"postgresql://{role}:{pw}@127.0.0.1:{port}/seamjoin"


@pytest.fixture
def ready(tmp_path: Path) -> Iterator[tuple[Config, Path, HubSpotState]]:
    try:
        admin = psycopg2.connect(ADMIN_URL, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("no Postgres: run `docker compose up -d`")
    with admin.cursor() as cur:
        for schema in ("business", "core", "raw", "raw_staging", "meta"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    admin.commit()
    setup(admin, SYNC_PW, MCP_PW)
    admin.close()
    state = HubSpotState.from_company(COMPANY, NOW)
    with serve(state, TOKEN) as base:
        yield Config(url(SYNC, SYNC_PW), TOKEN, base, str(tmp_path / "dlt")), tmp_path, state


def sync_at(config: Config, hours: int = 0) -> None:
    at = NOW + timedelta(minutes=5, hours=hours)
    hub = HubSpot(config, search_interval_s=0, backoff_factor=0.01, max_attempts=2)
    sync.run(config, now_ms=int(at.timestamp() * 1000), hub=hub)


def tool(monkeypatch: pytest.MonkeyPatch, db_url: str | None, **args: Any) -> str:
    if db_url is None:
        monkeypatch.delenv("SEAMJOIN_MCP_DB_URL", raising=False)
    else:
        monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", db_url)

    async def go() -> Any:
        async with Client(srv.server) as c:
            return await c.call_tool("stale_deals", args)

    out = asyncio.run(go())
    return json.dumps(out.structured_content) + " ".join(
        getattr(c, "text", "") for c in out.content
    )


def chain(e: BaseException | None) -> str:
    texts = []
    while e is not None:
        texts.append(f"{type(e).__name__}: {e} {e.args!r}")
        e = e.__cause__ or e.__context__
    return "\n".join(texts)


def test_no_canary_leaves_through_logs_errors_audit_or_answers(
    ready: tuple[Config, Path, HubSpotState],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    config, tmp, state = ready
    caplog.set_level(logging.DEBUG)
    seen: list[str] = []

    for name, value in (
        ("SEAMJOIN_DB_URL", config.db_url),
        ("SEAMJOIN_HUBSPOT_TOKEN", TOKEN),
        ("SEAMJOIN_HUBSPOT_BASE_URL", config.hubspot_base_url),
        ("SEAMJOIN_PIPELINES_DIR", config.pipelines_dir or ""),
    ):
        monkeypatch.setenv(name, value)
    import dlt

    from seamjoin.connectors.hubspot import resources

    left = dlt.pipeline(  # a crash between normalize and load leaves a package with data
        pipeline_name="seamjoin_hubspot",
        destination=dlt.destinations.postgres(credentials=config.db_url),
        dataset_name="raw",
        pipelines_dir=config.pipelines_dir,
    )
    upper = int((NOW + timedelta(minutes=5)).timestamp() * 1000) - sync.SEARCH_LAG_MS
    left.extract(resources(HubSpot(config, search_interval_s=0), upper))  # every contact
    left.normalize()
    assert sync.main() == 0  # loads that package, then syncs: through the command line
    sync_at(config, hours=1)  # success again: nothing changed
    for broken in (  # failures: wrong token, database down, wrong password
        Config(config.db_url, "pat-wrong", config.hubspot_base_url, config.pipelines_dir),
        Config(url(SYNC, SYNC_PW, port=1), TOKEN, config.hubspot_base_url, str(tmp / "dlt2")),
        Config(url(SYNC, "wrong-" + SYNC_PW), TOKEN, config.hubspot_base_url, str(tmp / "dlt3")),
    ):
        with pytest.raises(Exception) as caught:
            sync_at(broken, hours=1)
        seen.append(chain(caught.value))

    state.set_now(NOW + timedelta(hours=2))  # every contact changes and lacks a property
    for cid in list(state.records["contacts"]):
        state.update("contacts", cid, firstname="Changed")
    state.drop_property("contacts", "phone")
    with pytest.raises(Exception) as caught:
        sync_at(config, hours=3)
    assert "property phone missing" in chain(caught.value)
    seen.append(chain(caught.value))

    seen.append(tool(monkeypatch, url(MCP, MCP_PW)))  # an answer
    seen.append(tool(monkeypatch, url(MCP, MCP_PW), days=0))  # refused argument
    seen.append(tool(monkeypatch, url(MCP, MCP_PW, port=1)))  # database down
    seen.append(tool(monkeypatch, url(MCP, "wrong-" + MCP_PW)))  # wrong password
    seen.append(tool(monkeypatch, None))  # unexpected failure

    out, err = capfd.readouterr()
    seen += [caplog.text, out, err]
    for path in tmp.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            data = gzip.decompress(data) if path.suffix == ".gz" else data
            seen.append(data.decode("utf-8", "replace"))
    text = "\n".join(seen)
    assert not [c for c in CANARIES if c in text]
    # Contacts reach no output at all, so no contact's email or phone may appear either.
    assert not [c.email for c in COMPANY.contacts if c.email and c.email in text]
    assert not [c.phone for c in COMPANY.contacts if c.phone and c.phone in text]
    assert len(text) > 1000  # the search ran over real output
