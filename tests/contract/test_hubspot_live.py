"""Compare response SHAPES of the emulator with live HubSpot. Run: uv run pytest -m live tests/contract

Only key names and type names may appear in assertion messages: live data (owners are real
people) and the token must not reach output. pytest prints far more than the message (arguments of
every frame, library frames with headers, locals with -l), so tests/quiet_report.py replaces the
report of every failure here with the exception type and the first line of its message, and drops captured
output; tests/test_contract_output.py measures it without a network. Limit: `--noconftest` turns
it off. At most 10 live calls per run (this file makes 10).
"""

import json
import os
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from seamjoin.demo.company import generate
from seamjoin.demo.hubspot import API_VERSION, HubSpotState, serve

pytestmark = pytest.mark.live

LIVE_BASE = "https://api.hubapi.com"
TOKEN_VAR = "SEAMJOIN_HUBSPOT_TOKEN"
ROOT = Path(__file__).resolve().parents[2]
# archivedAt was not observed live, so it is not compared either way.
IGNORED_KEYS = {"archivedAt"}

CONTACT_SEARCH = {
    "limit": 1,
    "properties": ["firstname", "lastname", "email", "phone", "lastmodifieddate"],
    "sorts": [{"propertyName": "lastmodifieddate", "direction": "DESCENDING"}],
}
DEAL_SEARCH = {
    "limit": 1,
    "properties": ["dealname", "dealstage", "pipeline", "hubspot_owner_id", "hs_lastmodifieddate"],
    "sorts": [{"propertyName": "hs_lastmodifieddate", "direction": "DESCENDING"}],
}


def shape(value: Any) -> Any:
    """Map a JSON value to its type names. None stays None (compatible with any type)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, dict):
        return {k: shape(v) for k, v in value.items() if k not in IGNORED_KEYS}
    return [shape(value[0])] if value else []


def differences(live: Any, emu: Any, path: str = "$") -> list[str]:
    """Paths and type names only, never values."""
    if live is None or emu is None:
        return []
    if isinstance(live, dict) and isinstance(emu, dict):
        out = [f"{path}: keys only in live {sorted(live.keys() - emu.keys())}"] * bool(
            live.keys() - emu.keys()
        )
        out += [f"{path}: keys only in emulator {sorted(emu.keys() - live.keys())}"] * bool(
            emu.keys() - live.keys()
        )
        for k in live.keys() & emu.keys():
            out += differences(live[k], emu[k], f"{path}.{k}")
        return out
    if isinstance(live, list) and isinstance(emu, list):
        if live and emu:
            return differences(live[0], emu[0], f"{path}[0]")
        return [f"{path}: list is empty on one side"] * (bool(live) != bool(emu))
    return [] if live == emu else [f"{path}: live {live!r} vs emulator {emu!r}"]


def _token() -> str | None:
    if os.environ.get(TOKEN_VAR):
        return os.environ[TOKEN_VAR]
    env = ROOT / ".env"
    if env.is_file():
        for line in env.read_text().splitlines():
            if line.startswith(f"{TOKEN_VAR}="):
                return line.split("=", 1)[1].strip().strip("'\"") or None
    return None


@pytest.fixture(scope="module")
def token() -> str:
    found = _token()
    if not found:
        pytest.skip("contract not checked: no token")
    import truststore

    truststore.inject_into_ssl()
    return found


@pytest.fixture(scope="module")
def emulator_base() -> Iterator[str]:
    now = datetime.now(UTC)
    state = HubSpotState.from_company(generate(1, now), now)
    state.archive("contacts", generate(1, now).contacts[0].id)
    with serve(state, "emulator-token") as base:
        yield base


def fetch(base: str, token: str, method: str, path: str, body: Any = None) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def compare(
    token: str, emulator_base: str, method: str, path: str, body: Any = None
) -> tuple[Any, Any]:
    live_status, live = fetch(LIVE_BASE, token, method, path, body)
    emu_status, emu = fetch(emulator_base, "emulator-token", method, path, body)
    assert live_status == emu_status, f"status differs: live {live_status}, emulator {emu_status}"
    return live, emu


def assert_same_shape(live: Any, emu: Any) -> None:
    diffs = differences(shape(live), shape(emu))
    assert not diffs, "; ".join(diffs)


def search_path(obj: str) -> str:
    return f"/crm/objects/{API_VERSION}/{obj}/search"


@pytest.mark.parametrize(("name", "body"), [("contacts", CONTACT_SEARCH), ("deals", DEAL_SEARCH)])
def test_search_shape(token: str, emulator_base: str, name: str, body: dict[str, Any]) -> None:
    live, emu = compare(token, emulator_base, "POST", search_path(name), body)
    if not live.get("results"):
        pytest.skip(f"contract not checked for {name}: live account has no records")
    if "paging" not in live:
        pytest.skip(f"contract not checked for {name}: live account has one record, no paging")
    assert_same_shape(live, emu)


def test_archived_list_shape(token: str, emulator_base: str) -> None:
    path = f"/crm/objects/{API_VERSION}/contacts?limit=1&archived=true"
    live, emu = compare(token, emulator_base, "GET", path)
    if not live.get("results"):
        pytest.skip("contract not checked for archived contacts: live account has no records")
    assert_same_shape(live, emu)


def test_owners_shape(token: str, emulator_base: str) -> None:
    live, emu = compare(token, emulator_base, "GET", f"/crm/owners/{API_VERSION}?limit=1")
    if not live.get("results"):
        pytest.skip("contract not checked for owners: live account has no records")
    if "paging" not in live:  # one live owner: paging is data-dependent, compare the rest
        emu.pop("paging", None)
    assert_same_shape(live, emu)


def test_pipelines_shape(token: str, emulator_base: str) -> None:
    live, emu = compare(token, emulator_base, "GET", f"/crm/pipelines/{API_VERSION}/deals")
    if not live.get("results"):
        pytest.skip("contract not checked for pipelines: live account has no records")
    assert_same_shape(live, emu)


@pytest.mark.parametrize(
    "body", [{"limit": 201}, {"after": "10000", "limit": 1}, {"after": "10001", "limit": 1}]
)
def test_error_shapes(token: str, emulator_base: str, body: dict[str, Any]) -> None:
    live, emu = compare(token, emulator_base, "POST", search_path("contacts"), body)
    assert sorted(live) == sorted(emu), "error body key sets differ"
    assert_same_shape(live, emu)
    same_category = live.get("category") == emu.get("category")
    assert same_category, "error category differs"  # a bare comparison would print live text
    if body.get("after") == "10001":
        live_mentions, emu_mentions = "10000" in live["message"], "10000" in emu["message"]
        assert live_mentions, "live message no longer mentions 10000"
        assert emu_mentions, "emulator message no longer mentions 10000"


def test_association_batch_read_shape(token: str, emulator_base: str) -> None:
    """Two live calls in either path: the newest deal's id, then the batch read for it (a skip
    after the search makes one, so the file makes 10 live calls, 9 if this test skips). The live
    account has three deals, one with one linked contact; the newest may be any of them. A deal
    with contacts is compared with an emulator deal that has one, a deal without contacts (an
    `errors` entry) with an id the emulator does not hold, which it answers the same way."""
    _, deals = fetch(LIVE_BASE, token, "POST", search_path("deals"), DEAL_SEARCH)
    if not deals.get("results"):
        pytest.skip("contract not checked for associations: live account has no deals")
    path = f"/crm/associations/{API_VERSION}/deals/contacts/batch/read"
    live_status, live = fetch(
        LIVE_BASE, token, "POST", path, {"inputs": [{"id": deals["results"][0]["id"]}]}
    )
    linked = bool(live.get("results"))
    # The emulator's own deals: every demo deal is linked to one contact; an id it does not hold
    # gets the no-associations error.
    emu_id = generate(1, datetime.now(UTC)).deals[0].id if linked else "999999999"
    emu_status, emu = fetch(
        emulator_base, "emulator-token", "POST", path, {"inputs": [{"id": emu_id}]}
    )
    assert live_status == emu_status, f"status differs: live {live_status}, emulator {emu_status}"
    assert sorted(live) == sorted(emu), "answer key sets differ"
    assert_same_shape(live, emu)
    for entry in live.get("results", []):
        assert isinstance(entry["from"]["id"], str), "from.id is not a string"
        assert all(isinstance(t["toObjectId"], int) for t in entry["to"]), "toObjectId not an int"
    for error in live.get("errors", []):
        assert error["category"] == "OBJECT_NOT_FOUND", "error category differs"
        assert error["subCategory"] == "crm.associations.NO_ASSOCIATIONS_FOUND", (
            "subCategory differs"
        )
    assert live.get("results") or live.get("errors"), "the deal is in neither results nor errors"
