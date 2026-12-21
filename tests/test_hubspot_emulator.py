import json
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from seamjoin.demo.company import (
    ARCHIVED_DEAL_ID,
    BOUNDARY_DEAL_IDS,
    CLOSED_STAGES,
    STAGES,
    generate,
)
from seamjoin.demo.hubspot import API_VERSION, HubSpotState, serve

NOW = datetime(2026, 12, 19, 8, 0, 0, tzinfo=UTC)
TOKEN = "test-token"
COMPANY = generate(1, NOW)
ACTIVE_DEALS = [d for d in COMPANY.deals if not d.archived]

# Key sets below are the shapes observed on a live test account on 2026-12-19.
ITEM_KEYS = {"id", "properties", "createdAt", "updatedAt", "archived", "url"}
GENERIC_400 = {"status", "message", "correlationId"}


def ms_epoch(dt: datetime) -> str:
    return str(int(dt.timestamp() * 1000))


class Hub:
    def __init__(self, state: HubSpotState, base: str) -> None:
        self.state, self.base = state, base

    def call(
        self, method: str, path: str, body: Any = None, token: str | None = TOKEN
    ) -> tuple[int, dict[str, str], dict[str, Any]]:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method)
        if token is not None:
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, dict(resp.headers), json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), json.loads(e.read())

    def search(self, obj: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        status, _, payload = self.call("POST", f"/crm/objects/{API_VERSION}/{obj}/search", body)
        return status, payload

    def ids(self, obj: str, body: dict[str, Any]) -> list[str]:
        status, payload = self.search(obj, {"limit": 200, **body})
        assert status == 200
        return [r["id"] for r in payload["results"]]


def make_hub(state: HubSpotState) -> Iterator[Hub]:
    with serve(state, TOKEN) as base:
        yield Hub(state, base)


@pytest.fixture
def hub() -> Iterator[Hub]:
    yield from make_hub(HubSpotState.from_company(COMPANY, NOW))


@pytest.fixture
def big_hub() -> Iterator[Hub]:
    state = HubSpotState.from_company(COMPANY, NOW)
    state.add_contacts(10_000)
    yield from make_hub(state)


def test_search_shape(hub: Hub) -> None:
    status, payload = hub.search("contacts", {"limit": 2, "properties": ["firstname", "phone"]})
    assert status == 200
    assert set(payload) == {"total", "results", "paging"}
    assert payload["total"] == len(COMPANY.contacts)
    assert set(payload["paging"]) == {"next"} and set(payload["paging"]["next"]) == {"after"}
    item = payload["results"][0]
    assert set(item) == ITEM_KEYS
    assert item["archived"] is False
    # requested plus createdate, hs_object_id and the last-modified property
    assert set(item["properties"]) == {
        "firstname", "phone", "createdate", "hs_object_id", "lastmodifieddate"
    }  # fmt: skip
    assert item["createdAt"].endswith("Z") and len(item["createdAt"]) == len(
        "2026-12-19T07:45:12.345Z"
    )


def test_search_default_properties(hub: Hub) -> None:
    _, contacts = hub.search("contacts", {"limit": 1})
    assert set(contacts["results"][0]["properties"]) == {
        "createdate", "email", "firstname", "hs_object_id", "lastmodifieddate", "lastname"
    }  # fmt: skip
    _, deals = hub.search("deals", {"limit": 1})
    assert set(deals["results"][0]["properties"]) == {
        "dealname", "amount", "closedate", "pipeline", "dealstage", "createdate",
        "hs_lastmodifieddate", "hs_object_id",
    }  # fmt: skip
    assert deals["results"][0]["properties"]["amount"] is None
    assert deals["results"][0]["properties"]["pipeline"] == "default"


def test_no_paging_key_on_last_page(hub: Hub) -> None:
    _, payload = hub.search("contacts", {"limit": 200})
    assert "paging" not in payload
    assert len(payload["results"]) == len(COMPANY.contacts)


def test_no_paging_key_when_page_ends_exactly_at_total(hub: Hub) -> None:
    n = len(COMPANY.contacts)
    _, payload = hub.search("contacts", {"limit": n})
    assert len(payload["results"]) == n and "paging" not in payload
    _, payload = hub.search("contacts", {"limit": n - 1})
    assert payload["paging"]["next"]["after"] == str(n - 1)


def test_limit_zero_is_allowed(hub: Hub) -> None:
    # Live message says the range is [0..200].
    status, payload = hub.search("contacts", {"limit": 0})
    assert status == 200 and payload["results"] == [] and payload["total"] == len(COMPANY.contacts)


def test_limit_200_ok_201_rejected(hub: Hub) -> None:
    assert hub.search("contacts", {"limit": 200})[0] == 200
    status, payload = hub.search("contacts", {"limit": 201})
    message = "limit must be in range [0..200] (actual value: 201)"
    assert status == 400
    assert payload["message"] == message
    assert payload["category"] == "VALIDATION_ERROR"
    assert payload["context"] == {"limit": [message]}
    assert set(payload) == {"status", "message", "correlationId", "category", "context"}


def test_ten_thousand_cap(big_hub: Hub) -> None:
    status, payload = big_hub.search("contacts", {"after": "9990", "limit": 10})
    assert status == 200 and len(payload["results"]) == 10
    assert payload["total"] == len(COMPANY.contacts) + 10_000
    # Measured live 2026-12-19: exactly 10000 gives the generic 400, past it the cap message.
    status, payload = big_hub.search("contacts", {"after": "10000", "limit": 10})
    assert status == 400 and set(payload) == GENERIC_400
    assert payload["message"] == "There was a problem with the request."
    status, payload = big_hub.search("contacts", {"after": "10001", "limit": 10})
    assert status == 400
    assert set(payload) == GENERIC_400 | {"category", "context"}
    assert payload["category"] == "API_LIMIT"
    assert payload["context"] == {"after": ["10001"]}
    assert payload["message"] == (
        "This endpoint is limited to 10000 total results for any given query. "
        "Try adding filters or updating your query to return fewer results."
    )


def test_after_must_be_integer_string(hub: Hub) -> None:
    status, payload = hub.search("contacts", {"after": "abc"})
    assert status == 400 and set(payload) == GENERIC_400
    assert payload["message"] == "There was a problem with the request."


def test_paging_visits_every_active_contact_once(hub: Hub) -> None:
    hub.state.archive("contacts", COMPANY.contacts[5].id)
    seen: list[str] = []
    after: str | None = None
    while True:
        body: dict[str, Any] = {"limit": 7}
        if after:
            body["after"] = after
        _, payload = hub.search("contacts", body)
        seen += [r["id"] for r in payload["results"]]
        if "paging" not in payload:
            break
        after = payload["paging"]["next"]["after"]
    expected = [c.id for c in COMPANY.contacts if c.id != COMPANY.contacts[5].id]
    assert sorted(seen, key=int) == sorted(expected, key=int)
    assert len(seen) == len(set(seen))


def test_lastmodified_boundaries_in_epoch_ms(hub: Hub) -> None:
    cutoff = NOW - timedelta(days=30)
    boundary = BOUNDARY_DEAL_IDS[30]
    older, newer = BOUNDARY_DEAL_IDS[31], BOUNDARY_DEAL_IDS[29]

    def f(op: str, value: datetime) -> dict[str, Any]:
        flt = {"propertyName": "hs_lastmodifieddate", "operator": op, "value": ms_epoch(value)}
        return {"filterGroups": [{"filters": [flt]}]}

    gte = hub.ids("deals", f("GTE", cutoff))
    assert boundary in gte and newer in gte and older not in gte
    lt = hub.ids("deals", f("LT", cutoff))
    assert older in lt and boundary not in lt and newer not in lt
    assert hub.ids("deals", f("EQ", cutoff)) == [boundary]
    assert boundary not in hub.ids("deals", f("GT", cutoff))
    assert boundary in hub.ids("deals", f("LTE", cutoff))
    one_ms = timedelta(milliseconds=1)
    assert boundary not in hub.ids("deals", f("GTE", cutoff + one_ms))
    assert boundary in hub.ids("deals", f("GTE", cutoff - one_ms))


def test_filter_groups_are_ored_and_filters_anded(hub: Hub) -> None:
    done = {"propertyName": "dealstage", "operator": "EQ", "value": "done"}
    by_id = {"propertyName": "hs_object_id", "operator": "EQ", "value": BOUNDARY_DEAL_IDS[29]}
    got = hub.ids("deals", {"filterGroups": [{"filters": [done]}, {"filters": [by_id]}]})
    expected = {d.id for d in ACTIVE_DEALS if d.stage == "done"} | {BOUNDARY_DEAL_IDS[29]}
    assert set(got) == expected and len(got) == len(expected)
    both = hub.ids("deals", {"filterGroups": [{"filters": [done, by_id]}]})
    assert both == []  # the 29-day deal is open, so AND finds nothing


def test_has_property_operators(hub: Hub) -> None:
    def f(op: str) -> dict[str, Any]:
        flt = {"propertyName": "email", "operator": op}
        return {"filterGroups": [{"filters": [flt]}]}

    with_email = {c.id for c in COMPANY.contacts if c.email}
    assert set(hub.ids("contacts", f("HAS_PROPERTY"))) == with_email
    assert set(hub.ids("contacts", f("NOT_HAS_PROPERTY"))) == {
        c.id for c in COMPANY.contacts if not c.email
    }


def test_descending_sort_and_id_tie_break(hub: Hub) -> None:
    sort = {"propertyName": "hs_lastmodifieddate", "direction": "DESCENDING"}
    got = hub.ids("deals", {"sorts": [sort]})
    expected = [
        d.id for d in sorted(ACTIVE_DEALS, key=lambda d: (-d.updated_at.timestamp(), int(d.id)))
    ]
    assert got == expected
    asc = hub.ids("deals", {"sorts": [{**sort, "direction": "ASCENDING"}]})
    assert asc[0] == expected[-1]
    assert hub.ids("deals", {}) == sorted((d.id for d in ACTIVE_DEALS), key=int)


def test_two_sorts_rejected(hub: Hub) -> None:
    sort = {"propertyName": "dealname", "direction": "ASCENDING"}
    status, payload = hub.search("deals", {"sorts": [sort, sort]})
    assert status == 400 and set(payload) == GENERIC_400


def test_unknown_filter_property_is_generic_400(hub: Hub) -> None:
    flt = {"propertyName": "nope", "operator": "EQ", "value": "x"}
    status, payload = hub.search("contacts", {"filterGroups": [{"filters": [flt]}]})
    assert status == 400 and set(payload) == GENERIC_400
    assert payload["message"] == "There was a problem with the request."


def test_filter_count_limits(hub: Hub) -> None:
    flt = {"propertyName": "createdate", "operator": "HAS_PROPERTY"}

    def groups(n_groups: int, n_filters: int) -> dict[str, Any]:
        return {"filterGroups": [{"filters": [flt] * n_filters} for _ in range(n_groups)]}

    assert hub.search("contacts", groups(1, 6))[0] == 200
    assert hub.search("contacts", groups(1, 7))[0] == 400
    assert hub.search("contacts", groups(5, 1))[0] == 200
    assert hub.search("contacts", groups(6, 1))[0] == 400
    assert hub.search("contacts", groups(3, 6))[0] == 200  # 18 filters in all
    assert hub.search("contacts", groups(4, 5))[0] == 400  # 20 filters in all


def test_archived_hidden_from_search_and_shown_only_when_asked(hub: Hub) -> None:
    gone = COMPANY.contacts[0].id
    hub.state.set_now(NOW + timedelta(hours=1))
    hub.state.archive("contacts", gone)
    assert gone not in hub.ids("contacts", {})
    path = f"/crm/objects/{API_VERSION}/contacts"
    _, _, live = hub.call("GET", f"{path}?limit=100&archived=false")
    assert gone not in [r["id"] for r in live["results"]]
    _, _, archived = hub.call("GET", f"{path}?limit=100&archived=true")
    assert [r["id"] for r in archived["results"]] == [gone]
    item = archived["results"][0]
    assert set(item) == ITEM_KEYS | {"archivedAt"}
    assert item["archived"] is True and item["archivedAt"] == "2026-12-19T09:00:00.000Z"
    assert "hs_object_id" not in item["properties"]  # as live HubSpot answers this list
    assert set(archived) == {"results"}


def test_list_shape_and_paging(hub: Hub) -> None:
    path = f"/crm/objects/{API_VERSION}/deals"
    status, _, first = hub.call("GET", f"{path}?limit=5&properties=dealname,dealstage")
    assert status == 200
    assert set(first) == {"results", "paging"}
    assert set(first["paging"]["next"]) == {"after", "link"}
    assert set(first["results"][0]) == ITEM_KEYS
    assert set(first["results"][0]["properties"]) == {
        "dealname", "dealstage", "createdate", "hs_object_id", "hs_lastmodifieddate"
    }  # fmt: skip
    seen = [r["id"] for r in first["results"]]
    after = first["paging"]["next"]["after"]
    while after:
        _, _, page = hub.call("GET", f"{path}?limit=5&after={after}")
        seen += [r["id"] for r in page["results"]]
        after = page.get("paging", {}).get("next", {}).get("after")
    assert seen == sorted((d.id for d in ACTIVE_DEALS), key=int)


def test_update_bumps_lastmodified_and_reorders_search(hub: Hub) -> None:
    sort = {"propertyName": "hs_lastmodifieddate", "direction": "DESCENDING"}
    target = BOUNDARY_DEAL_IDS[31]
    assert hub.ids("deals", {"sorts": [sort]})[0] != target
    later = NOW + timedelta(hours=2)
    hub.state.set_now(later)
    hub.state.update("deals", target, dealstage="done")
    _, payload = hub.search("deals", {"sorts": [sort], "limit": 1, "properties": ["dealstage"]})
    item = payload["results"][0]
    assert item["id"] == target
    assert item["properties"]["dealstage"] == "done"
    assert item["properties"]["hs_lastmodifieddate"] == "2026-12-19T10:00:00.000Z"
    assert item["updatedAt"] == "2026-12-19T10:00:00.000Z"
    assert item["createdAt"] != item["updatedAt"]


def test_fail_next_429_body_and_retry_after(hub: Hub) -> None:
    hub.state.fail_next(2)
    status, headers, body = hub.call("POST", f"/crm/objects/{API_VERSION}/deals/search", {})
    assert status == 429
    assert set(body) == {
        "status", "message", "errorType", "correlationId", "policyName", "requestId"
    }  # fmt: skip
    assert body["errorType"] == "RATE_LIMIT" and body["policyName"] == "SECONDLY"
    assert "Retry-After" not in headers
    hub.state.fail_next(1, retry_after=3, policy="DAILY")
    status, headers, body = hub.call("POST", f"/crm/objects/{API_VERSION}/deals/search", {})
    assert status == 429 and headers["Retry-After"] == "3" and body["policyName"] == "DAILY"
    assert hub.search("deals", {})[0] == 200


def test_fail_next_counts_down_then_recovers(hub: Hub) -> None:
    hub.state.fail_next(2, status=500)
    statuses = [hub.search("deals", {})[0] for _ in range(3)]
    assert statuses == [500, 500, 200]


def test_drop_property_removes_key_everywhere(hub: Hub) -> None:
    hub.state.drop_property("contacts", "phone")
    _, payload = hub.search("contacts", {"limit": 1, "properties": ["phone", "email"]})
    assert set(payload["results"][0]["properties"]) == {
        "email", "createdate", "hs_object_id", "lastmodifieddate"
    }  # fmt: skip
    _, _, listed = hub.call("GET", f"/crm/objects/{API_VERSION}/contacts?properties=phone")
    assert "phone" not in listed["results"][0]["properties"]
    flt = {"propertyName": "phone", "operator": "HAS_PROPERTY"}
    assert hub.search("contacts", {"filterGroups": [{"filters": [flt]}]})[0] == 400


def test_auth_required(hub: Hub) -> None:
    for token in (None, "wrong"):
        status, _, body = hub.call("GET", f"/crm/owners/{API_VERSION}", token=token)
        assert status == 401
        assert set(body) == {"status", "message", "correlationId", "category"}
        assert body["category"] == "INVALID_AUTHENTICATION"


def test_hook_can_archive_between_pages(hub: Hub) -> None:
    path = f"/crm/objects/{API_VERSION}/contacts?limit=10"
    _, _, first = hub.call("GET", path)
    after = first["paging"]["next"]["after"]
    hub.state.on_request(lambda: hub.state.archive("contacts", after))
    _, _, second = hub.call("GET", f"{path}&after={after}")
    assert after not in [r["id"] for r in second["results"]]
    assert len(second["results"]) == 10


def test_owners(hub: Hub) -> None:
    status, _, payload = hub.call("GET", f"/crm/owners/{API_VERSION}?limit=100")
    assert status == 200 and set(payload) == {"results"}
    assert [o["id"] for o in payload["results"]] == [m.id for m in COMPANY.managers]
    owner = payload["results"][0]
    assert set(owner) == {
        "id", "email", "firstName", "lastName", "type", "userId", "userIdIncludingInactive",
        "createdAt", "updatedAt", "archived",
    }  # fmt: skip
    assert owner["type"] == "PERSON" and isinstance(owner["userId"], int)
    assert owner["email"] == COMPANY.managers[0].email
    _, _, paged = hub.call("GET", f"/crm/owners/{API_VERSION}?limit=1")
    assert set(paged["paging"]["next"]) == {"after", "link"}


def test_pipelines(hub: Hub) -> None:
    status, _, payload = hub.call("GET", f"/crm/pipelines/{API_VERSION}/deals")
    assert status == 200 and set(payload) == {"results"}
    (pipeline,) = payload["results"]
    assert set(pipeline) == {
        "id", "label", "displayOrder", "createdAt", "updatedAt", "archived", "stages"
    }  # fmt: skip
    assert pipeline["id"] == "default" and pipeline["label"] == "Repairs"
    assert pipeline["createdAt"] == "2026-12-19T08:00:00Z"  # no milliseconds
    assert [s["id"] for s in pipeline["stages"]] == list(STAGES)
    stage = pipeline["stages"][0]
    assert set(stage) == {
        "id", "label", "displayOrder", "metadata", "createdAt", "updatedAt", "writePermissions",
        "archived",
    }  # fmt: skip
    assert set(stage["metadata"]) == {"isClosed", "probability"}
    closed = {s["id"] for s in pipeline["stages"] if s["metadata"]["isClosed"] == "true"}
    assert closed == set(CLOSED_STAGES) == {"done", "declined"}
    assert {s["metadata"]["isClosed"] for s in pipeline["stages"]} == {"true", "false"}


def test_deal_and_contact_content(hub: Hub) -> None:
    _, payload = hub.search("deals", {"limit": 200, "properties": ["hubspot_owner_id", "dealname"]})
    by_id = {r["id"]: r["properties"] for r in payload["results"]}
    deal = COMPANY.deals[0]
    assert by_id[deal.id]["hubspot_owner_id"] == deal.manager_id
    assert by_id[deal.id]["dealname"] == deal.name


# Branches the first review found untested.


def test_operators_are_closed_list_and_missing_value_never_matches(hub: Hub) -> None:
    flt = {"propertyName": "email", "operator": "NEQ", "value": "x"}
    assert hub.search("contacts", {"filterGroups": [{"filters": [flt]}]})[0] == 400
    flt = {"propertyName": "email", "operator": "LTE", "value": "zzzz"}
    assert set(hub.ids("contacts", {"filterGroups": [{"filters": [flt]}]})) == {
        c.id for c in COMPANY.contacts if c.email
    }


def test_createdate_filters_as_epoch_ms(hub: Hub) -> None:
    first = min(COMPANY.contacts, key=lambda c: c.created_at)
    flt = {"propertyName": "createdate", "operator": "LTE", "value": ms_epoch(first.created_at)}
    assert hub.ids("contacts", {"filterGroups": [{"filters": [flt]}]}) == [first.id]


def test_eighteen_filters_in_all(hub: Hub) -> None:
    flt = {"propertyName": "createdate", "operator": "HAS_PROPERTY"}
    groups = [{"filters": [flt] * 6}] * 3
    assert hub.search("contacts", {"filterGroups": groups})[0] == 200
    groups = [{"filters": [flt] * 6}] * 3 + [{"filters": [flt]}]
    assert hub.search("contacts", {"filterGroups": groups})[0] == 400


def test_limit_type_and_lower_bound(hub: Hub) -> None:
    assert hub.search("contacts", {"limit": -1})[0] == 400
    assert hub.search("contacts", {"limit": True})[0] == 400


def test_sort_spec_must_be_an_object_and_missing_values_go_last(hub: Hub) -> None:
    assert hub.search("contacts", {"sorts": ["email"]})[0] == 400
    got = hub.ids("contacts", {"sorts": [{"propertyName": "email", "direction": "ASCENDING"}]})
    no_email = [c.id for c in COMPANY.contacts if not c.email]
    assert set(got[-len(no_email) :]) == set(no_email)


def test_unknown_object_and_other_api_version_are_404(hub: Hub) -> None:
    assert hub.search("tickets", {})[0] == 404
    assert hub.call("POST", "/crm/v3/objects/contacts/search", {})[0] == 404
    assert hub.call("GET", "/crm/objects/2026-03/contacts")[0] == 404
    assert hub.call("POST", "/crm/objects/2026-03/contacts/search", {})[0] == 404


def test_list_and_owner_links_carry_limit_and_after(hub: Hub) -> None:
    _, _, page = hub.call("GET", f"/crm/objects/{API_VERSION}/contacts?limit=2")
    nxt = page["paging"]["next"]
    assert nxt["link"].endswith(f"?limit=2&after={nxt['after']}")
    _, _, owners = hub.call("GET", f"/crm/owners/{API_VERSION}?limit=1")
    nxt = owners["paging"]["next"]
    assert nxt["after"] == COMPANY.managers[1].id
    assert nxt["link"].endswith(f"?limit=1&after={nxt['after']}")
    _, _, second = hub.call("GET", f"/crm/owners/{API_VERSION}?limit=1&after={nxt['after']}")
    assert [o["id"] for o in second["results"]] == [COMPANY.managers[1].id]


def test_update_rejects_unknown_property(hub: Hub) -> None:
    with pytest.raises(KeyError, match="nope"):
        hub.state.update("contacts", COMPANY.contacts[0].id, nope="x")


def test_failed_request_runs_no_hook_and_names_policy(hub: Hub) -> None:
    calls: list[int] = []
    hub.state.on_request(lambda: calls.append(1))
    hub.state.fail_next(1, policy="DAILY")
    status, _, body = hub.call("POST", f"/crm/objects/{API_VERSION}/deals/search", {})
    assert status == 429 and calls == []
    assert "daily" in body["message"] and body["requestId"]
    assert hub.search("deals", {})[0] == 200 and calls == [1]


def test_archived_demo_deal_only_in_archived_list(hub: Hub) -> None:
    assert ARCHIVED_DEAL_ID not in hub.ids("deals", {})
    _, _, listed = hub.call("GET", f"/crm/objects/{API_VERSION}/deals?archived=true")
    assert [d["id"] for d in listed["results"]] == [ARCHIVED_DEAL_ID]


def test_list_limit_is_100_as_measured(hub: Hub) -> None:
    assert hub.call("GET", f"/crm/objects/{API_VERSION}/contacts?limit=100")[0] == 200
    status, _, body = hub.call("GET", f"/crm/objects/{API_VERSION}/contacts?limit=101")
    assert status == 400 and body["category"] == "VALIDATION_ERROR"
    assert body["message"] == "You can only request at most 100 objects in one request."
    assert hub.call("GET", f"/crm/owners/{API_VERSION}?limit=101")[0] == 400


def test_hard_delete_removes_everywhere(hub: Hub) -> None:
    deal = ACTIVE_DEALS[0].id
    hub.state.delete("deals", deal)
    assert deal not in hub.ids("deals", {})
    for archived in ("false", "true"):
        _, _, listed = hub.call(
            "GET", f"/crm/objects/{API_VERSION}/deals?limit=100&archived={archived}"
        )
        assert deal not in {d["id"] for d in listed["results"]}


def test_added_contacts_spread_and_end_at_now() -> None:
    state = HubSpotState(NOW)
    state.add_contacts(3, timedelta(seconds=1))
    recs = [state.records["contacts"][str(5_000_000 + i)] for i in range(3)]
    assert [r.updated for r in recs] == [NOW - timedelta(seconds=2 - i) for i in range(3)]


def test_object_id_filters_and_sorts_as_a_number() -> None:
    state = HubSpotState(NOW)
    state.add_contacts(2, start=9)  # ids "9" and "10": as text "10" < "9"
    with serve(state, TOKEN) as base:
        hub = Hub(state, base)
        flt = {"propertyName": "hs_object_id", "operator": "GT", "value": "9"}
        assert hub.ids("contacts", {"filterGroups": [{"filters": [flt]}]}) == ["10"]
        sort = {"propertyName": "hs_object_id", "direction": "DESCENDING"}
        assert hub.ids("contacts", {"sorts": [sort]}) == ["10", "9"]


def test_property_list_names_the_schema_and_drops_a_dropped_property(hub: Hub) -> None:
    path = f"/crm/properties/{API_VERSION}/contacts"
    _, _, before = hub.call("GET", path)
    assert {"firstname", "phone", "lastmodifieddate"} <= {p["name"] for p in before["results"]}
    hub.state.drop_property("contacts", "phone")
    _, _, after = hub.call("GET", path)
    assert "phone" not in {p["name"] for p in after["results"]}


ASSOCIATIONS = f"/crm/associations/{API_VERSION}/deals/contacts/batch/read"
# Key sets of the batch read, observed on a live test account on 2026-12-21.
ASSOCIATION_KEYS = {"completedAt", "status", "startedAt", "results", "errors", "numErrors"}
TYPE_KEYS = {"category", "typeId", "label", "fromObjectTypeId", "toObjectTypeId"}
ERROR_KEYS = {"status", "category", "subCategory", "message", "context"}


def test_association_batch_read_answers_with_the_observed_shape_and_status(hub: Hub) -> None:
    linked = ACTIVE_DEALS[0]
    unlinked = "6000000"
    hub.state.add_deals(1)
    status, _, body = hub.call(
        "POST", ASSOCIATIONS, {"inputs": [{"id": linked.id}, {"id": unlinked}]}
    )
    assert status == 207
    assert set(body) == ASSOCIATION_KEYS
    assert all(isinstance(body[k], str) for k in ("completedAt", "status", "startedAt"))
    [result] = body["results"]
    assert result["from"] == {"id": linked.id}  # a string
    [to] = result["to"]
    assert to["toObjectId"] == int(linked.contact_id)  # an int
    assert set(to) == {"toObjectId", "associationTypes"}
    [kind] = to["associationTypes"]
    assert set(kind) == TYPE_KEYS and kind["label"] is None and isinstance(kind["typeId"], int)
    [error] = body["errors"]  # a deal with no contacts: only here, not an empty `to`
    assert set(error) == ERROR_KEYS
    assert error["category"] == "OBJECT_NOT_FOUND"
    assert error["subCategory"] == "crm.associations.NO_ASSOCIATIONS_FOUND"
    assert error["context"] == {
        "fromObjectId": [unlinked], "fromObjectType": ["deal"], "toObjectType": ["contact"],
    }  # fmt: skip
    assert body["numErrors"] == 1
    status, _, body = hub.call("POST", ASSOCIATIONS, {"inputs": [{"id": linked.id}]})
    assert status == 200  # no deal without links: 200, and no error keys at all
    assert set(body) == ASSOCIATION_KEYS - {"errors", "numErrors"}


def test_association_batch_read_takes_1000_inputs_not_1001_and_needs_the_token(hub: Hub) -> None:
    ids = [{"id": ACTIVE_DEALS[0].id}] * 1000
    assert hub.call("POST", ASSOCIATIONS, {"inputs": ids})[0] == 200
    assert hub.call("POST", ASSOCIATIONS, {"inputs": [*ids, ids[0]]})[0] == 400
    assert hub.call("POST", ASSOCIATIONS, {"inputs": [{"id": 5}]})[0] == 400
    assert hub.call("POST", ASSOCIATIONS, {"inputs": [{"id": "1"}]}, token=None)[0] == 401


def test_search_items_carry_no_associations_and_a_link_moves_the_last_modified_time(
    hub: Hub,
) -> None:
    deal = ACTIVE_DEALS[0]
    props = ["dealname", "dealstage", "pipeline", "hubspot_owner_id"]

    def item() -> dict[str, Any]:
        _, payload = hub.search(
            "deals",
            {"limit": 1, "properties": props, "filterGroups": [{"filters": [
                {"propertyName": "hs_object_id", "operator": "EQ", "value": deal.id}]}]},
        )  # fmt: skip
        return payload["results"][0]  # type: ignore[no-any-return]

    before = item()
    assert not any("associations" in k for k in before)
    hub.state.set_now(NOW + timedelta(hours=1))
    spare = next(c.id for c in COMPANY.contacts if c.id != deal.contact_id)
    hub.state.link(deal.id, spare)
    linked = item()
    assert linked["properties"].pop("hs_lastmodifieddate") != before["properties"].pop(
        "hs_lastmodifieddate"
    )
    assert linked["properties"] == before["properties"]
    hub.state.set_now(NOW + timedelta(hours=2))
    hub.state.unlink(deal.id, spare)
    unlinked = item()
    assert unlinked["properties"]["hs_lastmodifieddate"] == "2026-12-19T10:00:00.000Z"
    _, _, body = hub.call("POST", ASSOCIATIONS, {"inputs": [{"id": deal.id}]})
    assert [t["toObjectId"] for t in body["results"][0]["to"]] == [int(deal.contact_id)]


def test_the_emulator_counts_the_requests_it_receives(hub: Hub) -> None:
    hub.call("POST", ASSOCIATIONS, {"inputs": []})
    hub.call("GET", f"/crm/owners/{API_VERSION}")
    assert hub.state.requests == [("POST", ASSOCIATIONS), ("GET", f"/crm/owners/{API_VERSION}")]
