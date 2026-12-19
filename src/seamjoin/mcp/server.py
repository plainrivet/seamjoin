"""MCP server over stdio for Claude Desktop. Run: python -m seamjoin.mcp.server

One tool, `stale_deals`. It reads only the views of `business` with the seamjoin_mcp role
(SEAMJOIN_MCP_DB_URL); the role, not this code, decides what is readable. Each
connection sets its own statement_timeout and read-only mode, so a role default someone changed
does not lift them.

Answers carry "data as of" (the latest sync that finished its check) and a warning as their first
field when the latest sync failed before its check, its check found lost records, or HubSpot
returned an empty list. Errors come back as tool errors with a plain reason and the error's
class only: no database or exception text reaches the model. One audit line per call goes to
stderr: tool, arguments, row count, duration, outcome - no values from the data. Every exception
becomes a ToolError here, so the SDK has no traceback (with data values) to log.
"""

import json
import logging
import os
import sys
import time
from datetime import datetime
from typing import Annotated, Any

import psycopg2  # type: ignore[import-untyped]
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

NO_SYNC = "No sync has finished yet, so there is no data. Run the sync first."
STATEMENT_TIMEOUT = "5s"  # an estimate: the query on the demo data takes milliseconds
audit = logging.getLogger("seamjoin.audit")

server = MCPServer(
    "seamjoin",
    instructions=(
        "seamjoin answers questions about the company's HubSpot deals from a local copy. It knows "
        "only what its tools describe; for anything else, say seamjoin does not know it."
    ),
)


class ManagerCount(BaseModel):
    manager_id: str | None
    manager_name: str | None
    stale_deals: int


class StaleDeal(BaseModel):
    deal_id: str
    deal_name: str | None
    stage: str | None
    manager_id: str | None
    manager_name: str | None
    last_changed_at: datetime | None  # None: HubSpot gave no time; listed rather than dropped
    days_without_change: int | None


class StaleDealsAnswer(BaseModel):
    warning: str | None = Field(description="Read first: set when the data may be incomplete.")
    data_as_of: datetime
    days: int
    per_manager: list[ManagerCount]
    deals: list[StaleDeal]


def connect() -> Any:
    return psycopg2.connect(
        os.environ["SEAMJOIN_MCP_DB_URL"],
        connect_timeout=5,
        options=(
            f"-c statement_timeout={STATEMENT_TIMEOUT} -c default_transaction_read_only=on"
            " -c timezone=UTC"  # day arithmetic in UTC: no daylight-saving hour in thresholds
        ),
    )


FRESHNESS = (
    "SELECT as_of, lost, refused_empty_source, error FROM business.freshness"
    " WHERE source = 'hubspot' AND object = 'deals'"
)
STALE = """
SELECT deal_id, deal_name, stage_label, manager_id, manager_name, last_changed_at,
       extract(day FROM %(as_of)s - last_changed_at)::int
FROM business.open_deals
WHERE last_changed_at < %(as_of)s - make_interval(days => %(days)s) OR last_changed_at IS NULL
ORDER BY last_changed_at NULLS FIRST, deal_id
"""


def _answer(days: int) -> StaleDealsAnswer:
    conn = connect()
    try:
        with conn.cursor() as cur:
            try:
                cur.execute(FRESHNESS)
            except psycopg2.errors.UndefinedTable:  # the layers come with the first good sync
                raise ToolError(NO_SYNC) from None
            fresh = cur.fetchone()
            if fresh is None or fresh[0] is None:
                raise ToolError(NO_SYNC)
            as_of, lost, refused, error = fresh
            cur.execute(STALE, {"as_of": as_of, "days": days})
            deals = [StaleDeal(**dict(zip(StaleDeal.model_fields, r, strict=True))) for r in cur]
    finally:
        conn.close()
    counts: dict[tuple[str | None, str | None], int] = {}
    for d in deals:
        counts[(d.manager_id, d.manager_name)] = counts.get((d.manager_id, d.manager_name), 0) + 1
    per_manager = [
        ManagerCount(manager_id=m, manager_name=n, stale_deals=c)
        for (m, n), c in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0][0] or ""))
    ]
    return StaleDealsAnswer(
        warning=_warning(lost, refused, error),
        data_as_of=as_of,
        days=days,
        per_manager=per_manager,
        deals=deals,
    )


def _warning(lost: int, refused: bool, error: str | None) -> str | None:
    if error:
        return (
            f"The last sync failed ({error}) before checking the copy. Changes after the data "
            "time may be missing or only partly loaded."
        )
    if refused:
        return (
            "At the last sync HubSpot listed no deals at all, so deletions were not applied. "
            "Check the HubSpot connection; this answer may be out of date."
        )
    if lost:
        return (
            f"The last sync check found {lost} HubSpot deal(s) missing from or outdated in the "
            "copy. This answer may be incomplete."
        )
    return None


@server.tool(annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
def stale_deals(
    days: Annotated[
        int, Field(ge=1, le=3650, description="No change for more than this many days.")
    ] = 30,
) -> StaleDealsAnswer:
    """Open HubSpot deals with no change for more than `days` days (30 by default), counted per
    manager, as of the last finished sync check (data_as_of). Answers only this question: it knows nothing about visits,
    bookings, contacts' history or anything outside open HubSpot deals."""
    started, outcome, rows = time.monotonic(), "ok", 0
    try:
        answer = _answer(days)
        rows = len(answer.deals)
        return answer
    except ToolError:
        outcome = "refused"
        raise
    except psycopg2.Error as e:
        outcome = f"database:{type(e).__name__}"
        raise ToolError(
            f"The seamjoin database did not answer ({type(e).__name__}). Check that Postgres is "
            "running and the sync has been set up."
        ) from None
    except Exception as e:  # noqa: BLE001 - every failure becomes a plain ToolError
        outcome = f"error:{type(e).__name__}"
        raise ToolError(f"seamjoin failed inside ({type(e).__name__}); see its log.") from None
    finally:
        audit.info(json.dumps({
            "tool": "stale_deals", "args": {"days": days}, "rows": rows,
            "ms": round((time.monotonic() - started) * 1000), "outcome": outcome,
        }))  # fmt: skip


def main() -> None:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(asctime)s %(message)s")
    server.run("stdio")


if __name__ == "__main__":
    main()
