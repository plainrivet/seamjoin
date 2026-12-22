"""Records change while they are being read, page by page. Which ones never arrive?

Both readers load the same 1200 deals from the HubSpot emulator (not live HubSpot). After the
third search page of the first run, 30 deals are renamed. Then each reader runs once more.
Exit status 1 if seamjoin's reader is missing a deal or holds an old version of one.
"""

import sys
import tempfile
import tomllib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from seamjoin.config import Config  # before dlt: importing seamjoin sets dlt up

# isort: split
import dlt
from dlt_standard import source as standard_source

from seamjoin.connectors.hubspot import HubSpot
from seamjoin.connectors.hubspot.source import changed
from seamjoin.demo.hubspot import HubSpotState, serve

DEALS = 1200
CHANGE_AFTER_PAGE = 3
NOW = datetime(2026, 1, 1, tzinfo=UTC)  # the emulator's clock: no real time is involved
TOKEN = "emulator-token"
DEMO = Path(__file__).parent.parent / "demo"


def emulator() -> HubSpotState:
    """1200 deals, one modified every hour before NOW."""
    state = HubSpotState(NOW)
    for i in range(DEALS):
        state.set_now(NOW - timedelta(hours=DEALS - i))
        state.add_deals(1, start=6_000_000 + i)
    state.set_now(NOW)
    return state


def rename_during_read(state: HubSpotState) -> list[str]:
    """Every 40th deal, evenly spread over the read order, is renamed once, after page 3, each a
    second after the one before."""
    ids = [str(6_000_000 + i) for i in range(20, DEALS, 40)]
    done = False

    def hook() -> None:
        nonlocal done
        searches = sum(path.endswith("/search") for _, path in state.requests)
        if searches == CHANGE_AFTER_PAGE + 1 and not done:  # before the next page is served
            done = True
            for second, i in enumerate(ids):
                state.set_now(NOW + timedelta(seconds=second))
                state.update("deals", i, dealname="Renamed")

    state.on_request(hook)
    return ids


Reader = Callable[[str, int], Any]  # (emulator URL, run number) -> what dlt should load


def standard(base: str, run: int) -> Any:
    fields = tomllib.loads((DEMO / "seamjoin.toml").read_text())["hubspot"]["deals"]
    return standard_source(base, TOKEN, list(fields))


def seamjoin(base: str, run: int) -> Any:
    settings = tomllib.loads((DEMO / "seamjoin.toml").read_text())
    env = {"SEAMJOIN_HUBSPOT_TOKEN": TOKEN, "SEAMJOIN_HUBSPOT_BASE_URL": base}
    hub = HubSpot(Config("", DEMO, settings, env), search_interval_s=0)
    upper = NOW + timedelta(hours=run - 1)  # a run reads what changed before it started
    return changed(hub, "deals", int(upper.timestamp() * 1000))


def measure(reader: Reader) -> tuple[list[tuple[int, int]], int, int]:
    """Per run (deals arrived, deals up to date); then deals missing at the end, and how many of
    those had been renamed."""
    state = emulator()
    renamed = rename_during_read(state)
    rows: dict[str, str] = {}  # deal id -> name: the destination, merged by id

    @dlt.destination(name="memory")
    def memory(items: Any, table: Any) -> None:
        for item in items:
            rows[item["id"]] = item.get("properties", item)["dealname"]

    counts = []
    with serve(state, TOKEN) as base, tempfile.TemporaryDirectory() as work:
        pipeline = dlt.pipeline("lost_records", destination=memory(), pipelines_dir=work)
        for run in (1, 2):
            pipeline.run(reader(base, run))
            current = {i: r.props["dealname"] for i, r in state.records["deals"].items()}
            counts.append((len(rows), sum(rows.get(i) == n for i, n in current.items())))
    missing = set(state.records["deals"]) - set(rows)
    return counts, len(missing), len(missing & set(renamed))


def main() -> int:
    print(f"{DEALS} deals in a HubSpot emulator; 30 renamed after search page {CHANGE_AFTER_PAGE}.")
    ok = True
    for label, reader in (
        ("dlt rest_api, `after` paging", standard),
        ("seamjoin keyset", seamjoin),
    ):
        counts, missing, renamed = measure(reader)
        print(f"{label}:")
        for run, (arrived, latest) in enumerate(counts, 1):
            print(f"  after run {run}: {arrived} of {DEALS} arrived, {latest} up to date")
        print(f"  never arrived: {missing} deals ({renamed} of them renamed)")
        if reader is seamjoin:
            ok = counts[-1] == (DEALS, DEALS)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
