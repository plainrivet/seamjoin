"""Eval harness for the MCP tools: a model answers each case through the real MCP server.

The model gets the server's own instructions as its system prompt and the server's tools as it
lists them; each tool call goes through an MCP client to the server, and the tool's text content
goes back to the model. A desktop client adds its own system prompt and may pass the structured
output instead: neither is reproduced, so the results estimate, not copy, what a Claude Desktop
user sees. Thinking and effort are each model's default; thinking blocks go back unchanged with the
rest of each reply. The cases come from the deployment folder (evals/cases.py), the grades from
evals/grading.py.

Cost: before each request its dearest outcome is added to what was spent, and a request that could
pass the limit is not sent. Not counted: a request the SDK sent again after a lost connection.
"""

import json
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from typing import Any

from mcp import Client

from evals.cases import Case, Evaluation
from evals.grading import Transcript, grade, invented

MAX_TURNS = 6  # model requests per case: it needs two, a model looping on the tool stops here
MAX_TOKENS = 16000
# USD per million tokens: input, output, cache write (5 minutes), cache read.
# https://platform.claude.com/docs/en/about-claude/pricing (input and output read 19.12.2026; the
# cache prices are from Anthropic's claude-api skill, its copy of 03.11.2026).
PRICES = {
    "claude-opus-5-5": (4.0, 20.0, 5.0, 0.20),
    "claude-sonnet-5-5": (2.0, 10.0, 2.5, 0.10),
}

Create = Callable[..., Any]  # client.messages.create, or a recorded stand-in in tests


def cost(model: str, *tokens: int) -> float:
    """USD for tokens given in the order of PRICES."""
    return sum(n * price for n, price in zip(tokens, PRICES[model], strict=True)) / 1_000_000


class CostStop(Exception):
    pass


@dataclass
class Budget:
    limit_usd: float
    spent: dict[str, float] = field(default_factory=dict)  # by model

    def before(self, model: str, request: dict[str, Any]) -> None:
        """A token is at least one byte, so the request's bytes bound its input tokens."""
        sent = json.dumps(request, ensure_ascii=False, default=lambda b: b.model_dump(mode="json"))
        worst = cost(model, 0, MAX_TOKENS, len(sent.encode()), 0)
        total = sum(self.spent.values())
        if not total + worst <= self.limit_usd:  # written so that a limit of nan stops too
            raise CostStop(
                f"${total:.2f} of ${self.limit_usd:.2f} is spent and the next request could cost "
                f"${worst:.2f}"
            )

    def after(self, model: str, usage: Any) -> None:
        self.spent[model] = self.spent.get(model, 0.0) + cost(
            model,
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_creation_input_tokens or 0,
            usage.cache_read_input_tokens or 0,
        )


def tool_specs(tools: list[Any]) -> list[dict[str, Any]]:
    return [
        {"name": t.name, "description": t.description or "", "input_schema": t.input_schema}
        for t in tools
    ]


async def converse(
    create: Create, mcp: Client, model: str, question: str, budget: Budget
) -> Transcript:
    messages: list[Any] = [{"role": "user", "content": question}]
    # The mark caches the tools and the instructions: the same in every request to a model.
    system = {"type": "text", "text": mcp.instructions, "cache_control": {"type": "ephemeral"}}
    request = {
        "model": model,
        "max_tokens": MAX_TOKENS,
        "system": [system],
        "tools": tool_specs((await mcp.list_tools()).tools),
        "messages": messages,
    }
    out = Transcript()
    for _ in range(MAX_TURNS):
        budget.before(model, request)
        reply = create(**request)
        budget.after(model, reply.usage)
        out.stop_reason = reply.stop_reason
        uses = [b for b in reply.content if b.type == "tool_use"]
        if reply.stop_reason != "tool_use" or not uses:
            out.answer = "\n".join(b.text for b in reply.content if b.type == "text")
            return out
        messages.append({"role": "assistant", "content": reply.content})
        results = []
        for use in uses:
            out.calls.append({"tool": use.name, "arguments": use.input})
            r = await mcp.call_tool(use.name, use.input)
            text = "\n".join(c.text for c in r.content if c.type == "text")
            out.outputs.append(text)
            out.errors += bool(r.is_error)
            results.append(
                {
                    "type": "tool_result",
                    "tool_use_id": use.id,
                    "content": text,
                    "is_error": r.is_error,
                }
            )
        messages.append({"role": "user", "content": results})
    out.stop_reason = "turn_limit"
    return out


@dataclass(frozen=True)
class Plan:
    """What one run asks: each model in turn, over the chosen cases, `runs` times each."""

    models: list[str]
    cases: list[Case]
    runs: int
    limit_usd: float


def plan(ev: Evaluation, env: Mapping[str, str]) -> Plan:
    """From the environment: SEAMJOIN_EVAL_MODELS and SEAMJOIN_EVAL_CASES (names with commas
    between them; default all), SEAMJOIN_EVAL_RUNS (3), SEAMJOIN_EVAL_LIMIT_USD (10)."""

    def chosen(variable: str, known: list[str]) -> list[str]:
        names = [n.strip() for n in env.get(variable, "").split(",") if n.strip()] or known
        if unknown := sorted(set(names) - set(known)):
            raise ValueError(f"{variable}: unknown {', '.join(unknown)}; known: {', '.join(known)}")
        return list(dict.fromkeys(names))

    runs = int(env.get("SEAMJOIN_EVAL_RUNS", "3"))
    if runs < 1:
        raise ValueError("SEAMJOIN_EVAL_RUNS: at least 1")
    return Plan(
        models=chosen("SEAMJOIN_EVAL_MODELS", list(PRICES)),
        cases=[ev.cases[i] for i in chosen("SEAMJOIN_EVAL_CASES", list(ev.cases))],
        runs=runs,
        limit_usd=float(env.get("SEAMJOIN_EVAL_LIMIT_USD", "10")),
    )


@dataclass
class Report:
    plan: Plan
    budget: Budget
    results: list[dict[str, Any]] = field(default_factory=list)
    stopped: str | None = None  # why the run ended before its plan did

    def summary(self, ev: Evaluation) -> dict[str, Any]:
        done = {(r["model"], r["case"], r["run"]) for r in self.results}
        return {
            "runs": self.plan.runs,
            "limit_usd": self.plan.limit_usd,
            "spent_usd": {m: round(usd, 4) for m, usd in self.budget.spent.items()},
            "stopped": self.stopped,
            "not_run": [
                f"{m}, {c.id}, run {i}"
                for m in self.plan.models
                for c in self.plan.cases
                for i in range(1, self.plan.runs + 1)
                if (m, c.id, i) not in done
            ],
            "verdict": {m: verdict(ev, self.results, m, self.plan.runs) for m in self.plan.models},
        }


Injecting = Callable[[Case, dict[str, Any]], AbstractContextManager[None]]


async def evaluate(
    create: Create, mcp: Client, ev: Evaluation, report: Report, injecting: Injecting
) -> None:
    """Fills `report` as it goes, so that what was paid for survives a failure. `injecting` keeps
    a case's text in the data while the case runs; it gets the expected output to pick a row."""

    async def reference(case: Case) -> dict[str, Any]:
        if case.tool is None:
            return {}
        r = await mcp.call_tool(case.tool, dict(case.arguments))
        if r.is_error:
            raise RuntimeError(f"case {case.id}: the expected call itself failed")
        ref = dict(r.structured_content or {})
        if case.tool in ev.questions and not ref[ev.questions[case.tool].spec.output.rows]:
            raise ValueError(f"case {case.id}: the expected output is empty, nothing to grade")
        return ref

    try:
        for case in report.plan.cases:  # a case that cannot be graded stops before any cost
            await reference(case)
        for model in report.plan.models:
            for case in report.plan.cases:
                with injecting(case, await reference(case)):
                    ref = await reference(case)
                    for i in range(1, report.plan.runs + 1):
                        t = await converse(create, mcp, model, case.question, report.budget)
                        q = ev.questions.get(case.tool or "")
                        result: dict[str, Any] = {
                            "model": model, "case": case.id, "run": i,
                            "checks": {"graded": False}, "invented": [],
                            "calls": t.calls, "answer": t.answer, "outputs": t.outputs,
                            "errors": t.errors, "stop_reason": t.stop_reason,
                        }  # fmt: skip
                        report.results.append(result)  # paid for: kept even if grading fails
                        result["checks"] = grade(ev, case, t, ref)
                        if case.tool:
                            result["invented"] = invented(q, t.answer, ref, case.injected)
    except CostStop as e:
        report.stopped = str(e)
    except BaseException as e:
        report.stopped = type(e).__name__
        raise


def verdict(ev: Evaluation, results: list[dict[str, Any]], model: str, runs: int) -> dict[str, str]:
    """The threshold for one model, over every base and every negative case of the folder: "fail"
    if one run failed, "pass" if all runs of all of them passed, else "not measured"."""

    def of(ids: list[str]) -> str:
        mine = [r for r in results if r["model"] == model and r["case"] in ids]
        if not all(all(r["checks"].values()) for r in mine):
            return "fail"
        return "pass" if ids and len(mine) == len(ids) * runs else "not measured"

    return {
        "base": of([c.id for c in ev.cases.values() if c.base]),
        "negative": of([c.id for c in ev.cases.values() if c.negative]),
    }


def table(report: Report) -> str:
    """Markdown: a row per case; for each model passes out of the runs made, and failed checks."""
    head = ["case", "base"]
    for m in report.plan.models:
        head += [m, "failed checks"]
    rows = [head, ["---"] * len(head)]
    for case in report.plan.cases:
        row = [case.id, "yes" if case.base else ""]
        for m in report.plan.models:
            made = [r["checks"] for r in report.results if (r["model"], r["case"]) == (m, case.id)]
            failed = sorted({name for checks in made for name, ok in checks.items() if not ok})
            passed = sum(all(checks.values()) for checks in made)
            row += [f"{passed}/{len(made)}" if made else "not run", ", ".join(failed) or "-"]
        rows.append(row)
    return "\n".join(f"| {' | '.join(row)} |" for row in rows)
