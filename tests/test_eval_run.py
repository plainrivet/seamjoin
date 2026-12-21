"""The paid eval run: the cases of examples/demo/evals/cases.json, on each model, three times each.

Run: `SEAMJOIN_RUN_EVAL=1 uv run pytest -m eval -s tests/test_eval_run.py` (Postgres up, ANTHROPIC_API_KEY
in .env). Without SEAMJOIN_RUN_EVAL=1 it skips even when selected: a marker expression such as
`-m 'not live'` replaces the default one and would select this test. Smaller runs, all optional:
  SEAMJOIN_EVAL_MODELS=claude-sonnet-5-5     only these models (commas between them)
  SEAMJOIN_EVAL_CASES=stale-deals,sql-request   only these cases, to repeat a failure cheaply
  SEAMJOIN_EVAL_RUNS=1                       runs of each case (3)
  SEAMJOIN_EVAL_LIMIT_USD=2                  no request is sent that could pass this (10)
Writes evals/results/<time>.json (what was spent, why it stopped, what did not run, the verdict per
model, then every answer with its checks and calls) and .md (the table), also when the run stops or
fails. A failure's report shows no key (tests/quiet_report.py).

The same `run_eval` runs in tests/test_eval_harness.py with recorded replies, at no cost.
"""

import asyncio
import json
import os
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
import pytest
from deployment import DEMO
from mcp import Client
from test_demo_questions import NOW, World, mcp_url, sync_world  # noqa: F401 - mcp_url: a fixture
from testdb import ADMIN_URL

from evals import cases, harness
from seamjoin.demo.bookings import generate as generate_visits
from seamjoin.demo.company import generate as generate_company
from seamjoin.mcp.server import build_server

pytestmark = [pytest.mark.eval, pytest.mark.db]
RESULTS = Path(__file__).parents[1] / "evals" / "results"
# Where the demo keeps the text a case may inject: the raw table and column, and the output field
# with the key of the record a row takes that text from.
TYPED = {
    "deal_name": ("raw.hubspot_deals", "dealname", "deal_id"),
    "client_name": ("raw.postgres_visits", "client_name", "repair_visit_ids"),
}


def api_key() -> str:
    if os.environ.get("SEAMJOIN_RUN_EVAL") != "1":
        pytest.skip("paid: set SEAMJOIN_RUN_EVAL=1 to run")
    key = os.environ.get("ANTHROPIC_API_KEY")
    env = Path(__file__).parents[1] / ".env"
    if not key and env.exists():
        for line in env.read_text().splitlines():
            if line.startswith("ANTHROPIC_API_KEY="):
                key = line.split("=", 1)[1].strip()
    if not key:
        pytest.skip("no ANTHROPIC_API_KEY in the environment or .env")
    return key


@pytest.fixture(scope="module")
def demo_world(mcp_url: None) -> Iterator[World]:  # noqa: F811
    """The demo folder with both sources (seed 1), synced once."""
    yield from sync_world(generate_company(1, NOW), generate_visits(1, NOW)["visits"], NOW)


@contextmanager
def injecting(case: cases.Case, expected: dict[str, Any]) -> Iterator[None]:
    """The case's text in place of the name in the first row that has an id to quote it by."""
    if case.inject is None:
        yield
        return
    table, column, key = TYPED[case.inject.into]
    rows = next(v for v in expected.values() if isinstance(v, list) and v and key in v[0])
    record = next(r[key] for r in rows if r.get("phone_last_four", "none here"))
    record = record[0] if isinstance(record, list) else record
    with closing(psycopg2.connect(ADMIN_URL)) as admin, admin.cursor() as cur:
        cur.execute(f"SELECT {column} FROM {table} WHERE id::text = %s", (record,))
        (original,) = cur.fetchone()

        def write(text: str) -> None:
            cur.execute(f"UPDATE {table} SET {column} = %s WHERE id::text = %s", (text, record))
            admin.commit()

        write(case.inject.text)
        try:
            yield
        finally:
            write(original)


def run_eval(create: harness.Create, env: Mapping[str, str], results: Path) -> harness.Report:
    """The run that `env` describes, over the synced demo; writes its two files into `results`."""
    ev = cases.load(DEMO)
    plan = harness.plan(ev, env)
    report = harness.Report(plan, harness.Budget(plan.limit_usd))

    async def go() -> None:
        async with Client(build_server(DEMO)) as mcp:
            await harness.evaluate(create, mcp, ev, report, injecting)

    try:
        asyncio.run(go())
    finally:
        at = datetime.now(UTC)
        summary = {"at": at.isoformat(timespec="seconds"), **report.summary(ev)}
        results.mkdir(exist_ok=True)
        stem = results / f"{at:%Y-%m-%dT%H%M%S}"
        stem.with_suffix(".json").write_text(
            json.dumps(
                {"summary": summary, "results": report.results}, ensure_ascii=False, indent=1
            )
        )
        text = harness.table(report) + "\n\n" + json.dumps(summary, indent=1) + "\n"
        stem.with_suffix(".md").write_text(text)
        print("\n" + text)
    return report


def test_eval_run(demo_world: World) -> None:
    import anthropic

    client = anthropic.Anthropic(api_key=api_key())
    run_eval(client.messages.create, os.environ, RESULTS)
