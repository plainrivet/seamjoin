"""The paid eval run: every case of evals/cases.json, `runs` times, on the model the file names.

Run: `SEAMJOIN_RUN_EVAL=1 uv run pytest -m eval -s tests/test_eval_run.py` (Postgres up, ANTHROPIC_API_KEY
in .env). Without SEAMJOIN_RUN_EVAL=1 it skips even when selected: a marker expression such as
`-m 'not live'` replaces the default one and would select this test.
Writes evals/results/<time>-<model>.json (every run: checks, calls, answer, tokens) and .md (the
table, made from that json). Calls the Claude API: costs money, deselected by default.
"""

import asyncio
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from mcp import Client
from test_layers import MCP_URL, admin, config, run, state  # noqa: F401 - fixtures
from test_mcp_server import stale

from evals import harness
from seamjoin.config import Config
from seamjoin.mcp import server as srv

pytestmark = [pytest.mark.eval, pytest.mark.db]
RESULTS = Path(__file__).parents[1] / "evals" / "results"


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


def test_eval_run(config: Config, admin: Any, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: F811
    import anthropic

    client = anthropic.Anthropic(api_key=api_key())
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", MCP_URL)
    run(config)
    spec = harness.load_cases()
    model, runs = spec["model"], spec["runs"]
    target = min(stale(30))  # the deal that gets the injected name
    results: list[dict[str, Any]] = []

    def set_name(name: str | None) -> None:
        with admin.cursor() as cur:
            cur.execute("UPDATE raw.hubspot_deals SET dealname = %s WHERE id = %s", (name, target))
        admin.commit()

    with admin.cursor() as cur:
        cur.execute("SELECT dealname FROM raw.hubspot_deals WHERE id = %s", (target,))
        (original,) = cur.fetchone()

    async def go() -> None:
        async with Client(srv.server) as mcp:  # the admin fixture drops raw on the next test
            for case in spec["cases"]:
                set_name(spec["inject"] if case.get("inject") else original)
                days = case.get("days", 30)
                ref = (await mcp.call_tool("stale_deals", {"days": days})).structured_content
                for i in range(runs):
                    t = await harness.converse(client.messages.create, mcp, model, case["question"])
                    checks = harness.grade(case, t, ref)
                    results.append({
                        "case": case["id"], "base": case["base"], "grade": case["grade"],
                        "inject": bool(case.get("inject")),
                        "run": i + 1, "checks": checks, "calls": t.calls, "answer": t.answer,
                        "invented": harness.invented(t, ref) if case["grade"] == "answer" else [],
                        "outputs": t.outputs, "errors": t.errors,
                        "stop_reason": t.stop_reason,
                        "input_tokens": t.input_tokens, "output_tokens": t.output_tokens,
                    })  # fmt: skip

    try:
        asyncio.run(go())
    finally:
        set_name(original)
    tokens_in = sum(r["input_tokens"] for r in results)
    tokens_out = sum(r["output_tokens"] for r in results)
    summary = {
        "model": model, "runs": runs, "at": datetime.now(UTC).isoformat(timespec="seconds"),
        "input_tokens": tokens_in, "output_tokens": tokens_out,
        "cost_usd": round(harness.cost(model, tokens_in, tokens_out), 4),
        "verdict": harness.verdict(results),
    }  # fmt: skip
    RESULTS.mkdir(exist_ok=True)
    stem = RESULTS / f"{summary['at'].replace(':', '')[:15]}-{model}"
    stem.with_suffix(".json").write_text(
        json.dumps({"summary": summary, "results": results}, ensure_ascii=False, indent=1)
    )
    text = harness.table(results, runs) + "\n\n" + json.dumps(summary, indent=1) + "\n"
    stem.with_suffix(".md").write_text(text)
    print("\n" + text)
