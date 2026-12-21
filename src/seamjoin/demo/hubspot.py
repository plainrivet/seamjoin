"""An emulator of the slice of the HubSpot CRM API that seamjoin reads. Stdlib only.

It serves a `Company` (see company.py) over local HTTP. Tests and the demo talk to it instead
of live HubSpot. It is not HubSpot: `tests/contract/test_hubspot_live.py` compares its response
shapes with a live test account, and only shapes. Behaviour that was not measured is marked
"NOT measured" below.

Sources (read 2026-12-19):
- Search guide, https://developers.hubspot.com/docs/api-reference/search/guide : at most 200
  objects per page; at most 10,000 results per query, paging past that is a 400; `after` comes
  from `paging.next.after` and is an integer string; no `paging` key means no more results;
  at most 5 filterGroups with 6 filters each and 18 filters in all; one sort only; date filter
  values are epoch milliseconds as strings; archived objects never appear in search; the search
  rate limit is 5 requests per second per account.
- Usage guidelines, https://developers.hubspot.com/docs/developer-tooling/platform/usage-guidelines :
  a 429 body has status, message, errorType "RATE_LIMIT", correlationId, policyName ("DAILY" or
  "SECONDLY") and requestId. The page does not mention Retry-After, so the emulator sends none
  unless `fail_next(retry_after=...)` asks for it.
- Versioning, https://developers.hubspot.com/docs/developer-tooling/platform/versioning :
  date-based paths since 2026-03-30; the current version is 2026-09.
- Response shapes were observed on a live test account on 2026-12-19 (shapes only, no values).
  The property list (`list_properties`): path and shape checked live on 2026-12-20.

- Deal to contact associations, batch read: `POST /crm/associations/2026-09/deals/contacts/batch/read`
  with `{"inputs":[{"id":...}]}`, documented limit 1,000 inputs. Shape and status were observed
  on a live test account on 2026-12-21 (shape only, no values): 207 when some deal is in `errors`,
  200 and no `errors` or `numErrors` keys when none is; a deal without linked
  contacts is listed only in `errors`, with category OBJECT_NOT_FOUND and subCategory
  crm.associations.NO_ASSOCIATIONS_FOUND. The documentation says the search endpoint returns no
  associations (not checked live). Live, one deal, one link and one unlink made in the HubSpot
  interface from the deal's side each changed that deal's hs_lastmodifieddate (only id,
  hs_lastmodifieddate and the association count were read). NOT measured: linking from the contact
  side, through the API, a contact merge, whether other deal properties change, whether the
  association read can lag behind the deal's time.

Notes are not emulated in this step: the first question does not need them and the scope the
notes endpoint requires was not verified.
"""

import json
import operator
import threading
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

from seamjoin.demo.company import CLOSED_STAGES, STAGES, Company

API_VERSION = "2026-09"

MAX_LIMIT = 200
MAX_OFFSET = 10_000
MAX_GROUPS = 5
MAX_FILTERS_PER_GROUP = 6
MAX_FILTERS_TOTAL = 18

LAST_MODIFIED = {"contacts": "lastmodifieddate", "deals": "hs_lastmodifieddate"}
DATE_PROPS = frozenset({"createdate", "lastmodifieddate", "hs_lastmodifieddate"})
CONTACT_PROPS = ("firstname", "lastname", "email", "phone", "createdate", "lastmodifieddate")
DEAL_PROPS = (
    "dealname", "dealstage", "pipeline", "hubspot_owner_id", "createdate", "hs_lastmodifieddate",
    "closedate", "amount",
)  # fmt: skip
DEFAULT_PROPS = {
    "contacts": ("createdate", "email", "firstname", "hs_object_id", "lastmodifieddate", "lastname"),
    "deals": (
        "dealname", "amount", "closedate", "pipeline", "dealstage", "createdate",
        "hs_lastmodifieddate", "hs_object_id",
    ),
}  # fmt: skip

MAX_ASSOCIATION_INPUTS = 1_000  # documented
# The emulator's own copy: it stays stdlib only and does not import the code it stands in for.
NO_ASSOCIATIONS = "crm.associations.NO_ASSOCIATIONS_FOUND"

GENERIC_400 = "There was a problem with the request."
CAP_400 = (
    "This endpoint is limited to 10000 total results for any given query. "
    "Try adding filters or updating your query to return fewer results."
)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_OPERATORS = {
    "EQ": operator.eq,
    "GT": operator.gt,
    "GTE": operator.ge,
    "LT": operator.lt,
    "LTE": operator.le,
}


def ms(dt: datetime) -> str:
    """Format like live HubSpot: UTC, millisecond precision, trailing Z."""
    dt = dt.astimezone(UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def epoch_ms(value: datetime | str) -> int:
    dt = datetime.fromisoformat(value) if isinstance(value, str) else value
    return (dt - _EPOCH) // timedelta(milliseconds=1)


class ApiError(Exception):
    def __init__(
        self,
        status: int,
        message: str = GENERIC_400,
        extra: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        # `status` is "error" (measured live on 2026-12-19).
        self.body: dict[str, Any] = {
            "status": "error",
            "message": message,
            "correlationId": str(uuid.uuid4()),
            **(extra or {}),
        }
        self.headers = headers or {}


@dataclass
class Record:
    id: str
    props: dict[str, str | None]
    created: datetime
    updated: datetime
    archived: bool = False
    archived_at: datetime | None = None


class HubSpotState:
    def __init__(self, now: datetime) -> None:
        self.lock = threading.Lock()
        self.now = now
        self.records: dict[str, dict[str, Record]] = {"contacts": {}, "deals": {}}
        self.schema: dict[str, set[str]] = {
            "contacts": {*CONTACT_PROPS, "hs_object_id"},
            "deals": {*DEAL_PROPS, "hs_object_id"},
        }
        self.owners: list[dict[str, Any]] = []
        self.pipelines: list[dict[str, Any]] = []
        self._fault: tuple[int, int | None, str] | None = None
        self._fault_left = 0
        self._hooks: list[Callable[[], None]] = []
        # Deal id -> ids of its linked contacts, in the order they were linked.
        self.links: dict[str, list[str]] = {}
        # Every request the server received, (method, path), failed ones included.
        self.requests: list[tuple[str, str]] = []
        # The deal ids of every association batch read that was answered, one list per request.
        self.association_asks: list[list[str]] = []
        # Test hook: given the association batch read's status and body, returns the pair to send.
        self.rewrite_associations: (
            Callable[[int, dict[str, Any]], tuple[int, dict[str, Any]]] | None
        ) = None

    @classmethod
    def from_company(cls, company: Company, now: datetime) -> "HubSpotState":
        state = cls(now)
        for c in company.contacts:
            state._add("contacts", c.id, c.created_at, c.updated_at, {
                "firstname": c.first_name, "lastname": c.last_name, "email": c.email,
                "phone": c.phone,
            })  # fmt: skip
        for d in company.deals:
            state._add("deals", d.id, d.created_at, d.updated_at, {
                "dealname": d.name, "dealstage": d.stage, "pipeline": "default",
                "hubspot_owner_id": d.manager_id, "closedate": None, "amount": None,
            })  # fmt: skip
            state.links[d.id] = [d.contact_id]
            if d.archived:
                state.records["deals"][d.id].archived = True
                state.records["deals"][d.id].archived_at = d.updated_at
        for m in company.managers:
            user_id = 5_000_000 + int(m.id)
            state.owners.append({
                "id": m.id, "email": m.email, "firstName": m.first_name,
                "lastName": m.last_name, "type": "PERSON", "userId": user_id,
                "userIdIncludingInactive": user_id, "createdAt": ms(now), "updatedAt": ms(now),
                "archived": False,
            })  # fmt: skip
        stamp = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")  # pipelines: no ms
        stages = [
            {
                "id": name,
                "label": name.capitalize(),
                "displayOrder": i,
                "metadata": {
                    "isClosed": "true" if name in CLOSED_STAGES else "false",
                    # The probability values are made up: only the type (string) was observed.
                    "probability": "1.0"
                    if name == "done"
                    else "0.0"
                    if name == "declined"
                    else "0.5",
                },
                "createdAt": stamp,
                "updatedAt": stamp,
                # The value is made up: only the type (string) was observed.
                "writePermissions": "CRM_PERMISSIONS_ENFORCEMENT",
                "archived": False,
            }
            for i, name in enumerate(STAGES)
        ]
        state.pipelines.append({
            "id": "default", "label": "Repairs", "displayOrder": 0, "createdAt": stamp,
            "updatedAt": stamp, "archived": False, "stages": stages,
        })  # fmt: skip
        return state

    def _add(
        self,
        object_type: str,
        id_: str,
        created: datetime,
        updated: datetime,
        props: dict[str, str | None],
    ) -> None:
        full: dict[str, str | None] = {
            **props,
            "createdate": ms(created),
            LAST_MODIFIED[object_type]: ms(updated),
            "hs_object_id": id_,
        }
        self.records[object_type][id_] = Record(id_, full, created, updated)

    def add_contacts(self, n: int, step: timedelta = timedelta(0), start: int = 5_000_000) -> None:
        """Add n contacts with ids from `start` on, modified `step` apart, ending at `now`
        (step 0: all share one millisecond)."""
        with self.lock:
            for i in range(n):
                at = self.now - step * (n - 1 - i)
                self._add(
                    "contacts", str(start + i), at, at,
                    {"firstname": f"Extra{i}", "lastname": "Contact", "email": None, "phone": None},
                )  # fmt: skip

    def delete(self, object_type: str, id_: str) -> None:
        """Hard delete: gone from search and from both lists."""
        with self.lock:
            del self.records[object_type][id_]

    # Control methods for tests.

    def update(self, object_type: str, id_: str, **props: str | None) -> None:
        with self.lock:
            rec = self.records[object_type][id_]
            unknown = set(props) - self.schema[object_type]
            if unknown:
                raise KeyError(f"unknown properties: {sorted(unknown)}")
            rec.props.update(props)
            rec.props[LAST_MODIFIED[object_type]] = ms(self.now)
            rec.updated = self.now

    def link(self, deal_id: str, contact_id: str) -> None:
        """Link a contact to a deal. The deal's last-modified time moves to `now` (measured live
        for a link made in the interface from the deal's side; other deal properties are not
        touched here, NOT measured whether HubSpot changes any)."""
        with self.lock:
            self.links.setdefault(deal_id, []).append(contact_id)
            self._touch(deal_id)

    def unlink(self, deal_id: str, contact_id: str) -> None:
        """Remove the link; the deal's last-modified time moves to `now` (measured live, as `link`)."""
        with self.lock:
            self.links[deal_id].remove(contact_id)
            self._touch(deal_id)

    def _touch(self, deal_id: str) -> None:
        rec = self.records["deals"][deal_id]
        rec.props["hs_lastmodifieddate"] = ms(self.now)
        rec.updated = self.now

    def add_deals(self, n: int, start: int = 6_000_000) -> None:
        """Add n deals with ids from `start` on, all modified at `now`, linked to nobody."""
        with self.lock:
            for i in range(n):
                self._add(
                    "deals", str(start + i), self.now, self.now,
                    {"dealname": f"Extra deal {i}", "dealstage": "request", "pipeline": "default",
                     "hubspot_owner_id": None, "closedate": None, "amount": None},
                )  # fmt: skip

    def archive(self, object_type: str, id_: str) -> None:
        with self.lock:
            rec = self.records[object_type][id_]
            rec.archived = True
            rec.archived_at = self.now

    def set_now(self, now: datetime) -> None:
        with self.lock:
            self.now = now

    def fail_next(
        self, n: int, status: int = 429, retry_after: int | None = None, policy: str = "SECONDLY"
    ) -> None:
        with self.lock:
            self._fault = (status, retry_after, policy)
            self._fault_left = n

    def drop_property(self, object_type: str, name: str) -> None:
        with self.lock:
            self.schema[object_type].discard(name)

    def on_request(self, callback: Callable[[], None]) -> None:
        """Call `callback` before each request is served (not before one failed by fail_next)."""
        self._hooks.append(callback)

    # Used by the HTTP handler.

    def take_fault(self) -> ApiError | None:
        with self.lock:
            if self._fault is None or self._fault_left <= 0:
                return None
            self._fault_left -= 1
            status, retry_after, policy = self._fault
        # The message text is NOT measured; the other fields follow the usage guidelines.
        extra = {
            "errorType": "RATE_LIMIT",
            "policyName": policy,
            "requestId": str(uuid.uuid4()),
        }
        headers = {} if retry_after is None else {"Retry-After": str(retry_after)}
        return ApiError(status, f"You have reached your {policy.lower()} limit.", extra, headers)

    def run_hooks(self) -> None:
        for callback in list(self._hooks):
            callback()


# Pure functions: filter, sort, page, shape.


MAX_LIST_LIMIT = 100  # measured live 2026-12-19
LIST_LIMIT_400 = "You can only request at most 100 objects in one request."


def _list_limit(raw: str) -> int:
    limit = _limit(raw)
    if limit > MAX_LIST_LIMIT:
        raise ApiError(400, LIST_LIMIT_400, {"category": "VALIDATION_ERROR"})
    return limit


def _limit(raw: object) -> int:
    if isinstance(raw, str):
        try:
            raw = int(raw)
        except ValueError:
            raise ApiError(400) from None
    if not isinstance(raw, int) or isinstance(raw, bool):
        raise ApiError(400)
    if not 0 <= raw <= MAX_LIMIT:
        message = f"limit must be in range [0..{MAX_LIMIT}] (actual value: {raw})"
        raise ApiError(
            400, message, {"category": "VALIDATION_ERROR", "context": {"limit": [message]}}
        )
    return raw


def _after(raw: object) -> int:
    if raw is None:
        return 0
    if not isinstance(raw, str) or not raw.isdecimal():
        raise ApiError(400)
    return int(raw)


Filter = tuple[str, str, Any]


def parse_filters(schema: set[str], body: dict[str, Any]) -> list[list[Filter]]:
    groups = body.get("filterGroups", [])
    if not isinstance(groups, list) or len(groups) > MAX_GROUPS:
        raise ApiError(400)
    parsed: list[list[Filter]] = []
    total = 0
    for group in groups:
        raw = group.get("filters") if isinstance(group, dict) else None
        if not isinstance(raw, list) or len(raw) > MAX_FILTERS_PER_GROUP:
            raise ApiError(400)
        total += len(raw)
        out: list[Filter] = []
        for f in raw:
            if not isinstance(f, dict):
                raise ApiError(400)
            name, op = f.get("propertyName"), f.get("operator")
            if name not in schema:
                raise ApiError(400)
            if op in ("HAS_PROPERTY", "NOT_HAS_PROPERTY"):
                out.append((name, op, None))
                continue
            if op not in _OPERATORS or "value" not in f:
                raise ApiError(400)
            try:
                numeric = name in DATE_PROPS or name == "hs_object_id"
                value: Any = int(str(f["value"])) if numeric else str(f["value"])
            except ValueError:
                raise ApiError(400) from None
            out.append((name, op, value))
        parsed.append(out)
    if total > MAX_FILTERS_TOTAL:
        raise ApiError(400)
    return parsed


def _value(rec: Record, name: str) -> int | str | None:
    raw = rec.props.get(name)
    if raw is None:
        return None
    if name in DATE_PROPS:
        return epoch_ms(raw)
    return int(raw) if name == "hs_object_id" else raw  # HubSpot compares ids as numbers


def _passes(rec: Record, f: Filter) -> bool:
    name, op, expected = f
    actual = _value(rec, name)
    if op == "HAS_PROPERTY":
        return actual is not None
    if op == "NOT_HAS_PROPERTY":
        return actual is None
    if actual is None:
        return False
    return bool(_OPERATORS[op](actual, expected))


def matches(rec: Record, groups: list[list[Filter]]) -> bool:
    if not groups:
        return True
    return any(all(_passes(rec, f) for f in group) for group in groups)


def sort_records(records: list[Record], schema: set[str], sorts: object) -> list[Record]:
    """Default order is id ascending. One sort at most; ties by id ascending (NOT measured live)."""
    ordered = sorted(records, key=lambda r: int(r.id))
    if not sorts:
        return ordered
    if not isinstance(sorts, list) or len(sorts) > 1:
        raise ApiError(400)
    spec = sorts[0]
    if not isinstance(spec, dict):
        raise ApiError(400)
    name, direction = spec.get("propertyName"), spec.get("direction", "ASCENDING")
    if name not in schema or direction not in ("ASCENDING", "DESCENDING"):
        raise ApiError(400)
    present = [r for r in ordered if r.props.get(name) is not None]
    missing = [r for r in ordered if r.props.get(name) is None]
    # `sorted` is stable, also with reverse=True, so ties keep id-ascending order.
    present.sort(key=lambda r: cast(Any, _value(r, name)), reverse=direction == "DESCENDING")
    return present + missing  # where missing values go: NOT measured live


def shape_item(
    state: HubSpotState, object_type: str, rec: Record, requested: list[str] | None
) -> dict[str, Any]:
    """Properties are requested ∪ {createdate, hs_object_id, last-modified}, as observed live
    (the list of archived records without `properties` then drops hs_object_id: list_objects)."""
    names = requested or list(DEFAULT_PROPS[object_type])
    names = [*names, "createdate", "hs_object_id", LAST_MODIFIED[object_type]]
    schema = state.schema[object_type]
    props = {n: rec.props.get(n) for n in dict.fromkeys(names) if n in schema}
    item: dict[str, Any] = {
        "id": rec.id,
        "properties": props,
        "createdAt": ms(rec.created),
        "updatedAt": ms(rec.updated),
        "archived": rec.archived,
        # The format of `url` was NOT measured; only that it is a string.
        "url": f"https://app.hubspot.com/contacts/0/record/0-{1 if object_type == 'contacts' else 3}/{rec.id}",
    }
    if rec.archived:
        # archivedAt was NOT observed live; it is here because HubSpot documents archived objects.
        item["archivedAt"] = ms(cast(datetime, rec.archived_at))
    return item


def _object_type(name: str) -> str:
    if name not in ("contacts", "deals"):
        raise ApiError(404, f"Unknown object type: {name}")
    return name


def search(state: HubSpotState, object_type: str, body: dict[str, Any]) -> dict[str, Any]:
    limit = _limit(body.get("limit", 10))
    offset = _after(body.get("after"))
    # Measured live on 2026-12-19: after="10000" gives the generic 400, after="10001" the cap
    # message with category API_LIMIT. Both are 400s, as the search guide says.
    if offset == MAX_OFFSET:
        raise ApiError(400)
    if offset > MAX_OFFSET:
        raise ApiError(400, CAP_400, {"category": "API_LIMIT", "context": {"after": [str(offset)]}})
    schema = state.schema[object_type]
    groups = parse_filters(schema, body)
    live = [r for r in state.records[object_type].values() if not r.archived]
    found = sort_records([r for r in live if matches(r, groups)], schema, body.get("sorts"))
    requested = body.get("properties")
    if requested is not None and (
        not isinstance(requested, list) or not all(isinstance(p, str) for p in requested)
    ):
        raise ApiError(400)
    page = found[offset : offset + limit]
    out: dict[str, Any] = {
        "total": len(found),
        "results": [shape_item(state, object_type, r, requested) for r in page],
    }
    if offset + limit < len(found):
        # Whether HubSpot sends after="10000" at the cap was NOT measured.
        out["paging"] = {"next": {"after": str(offset + limit)}}
    return out


def _page_by_id(items: list[Any], after: int, limit: int) -> tuple[list[Any], str | None]:
    """Opaque paging: `after` is the id of the first item of the page."""
    rest = [i for i in items if int(i["id"] if isinstance(i, dict) else i.id) >= after]
    page, more = rest[:limit], rest[limit:]
    if not more:
        return page, None
    first = more[0]
    return page, str(first["id"] if isinstance(first, dict) else first.id)


def list_objects(
    state: HubSpotState, object_type: str, query: dict[str, list[str]], link_base: str
) -> dict[str, Any]:
    limit = _list_limit(query.get("limit", ["10"])[0])
    after = _after(query.get("after", [None])[0])
    archived = query.get("archived", ["false"])[0] == "true"
    props = query.get("properties", [""])[0]
    requested = props.split(",") if props else None
    records = sorted(
        (r for r in state.records[object_type].values() if r.archived == archived),
        key=lambda r: int(r.id),
    )
    page, next_after = _page_by_id(records, after, limit)
    out: dict[str, Any] = {"results": [shape_item(state, object_type, r, requested) for r in page]}
    if archived and requested is None:  # measured live 20.12.2026: no hs_object_id here
        for item in out["results"]:
            item["properties"].pop("hs_object_id", None)
    if next_after is not None:
        link = f"{link_base}?limit={limit}&after={next_after}"
        out["paging"] = {"next": {"after": next_after, "link": link}}
    return out


def list_owners(state: HubSpotState, query: dict[str, list[str]], link_base: str) -> dict[str, Any]:
    limit = _list_limit(query.get("limit", ["10"])[0])
    after = _after(query.get("after", [None])[0])
    page, next_after = _page_by_id(state.owners, after, limit)
    out: dict[str, Any] = {"results": page}
    if next_after is not None:
        link = f"{link_base}?limit={limit}&after={next_after}"
        out["paging"] = {"next": {"after": next_after, "link": link}}
    return out


def list_properties(state: HubSpotState, object_type: str) -> dict[str, Any]:
    """The object's property list. Path and shape checked against live HubSpot on 2026-12-20 (200,
    `results` of items with `name`); live items carry more keys, seamjoin reads only `name`. A
    dropped property is gone."""
    names = sorted(state.schema[object_type])  # the handler holds state.lock
    return {
        "results": [{"name": n, "type": "datetime" if n in DATE_PROPS else "string"} for n in names]
    }


def batch_read_associations(
    state: HubSpotState, body: dict[str, Any]
) -> tuple[int, dict[str, Any]]:
    """Deals to contacts. Status (207 with errors, 200 without) and the body shape are
    as observed live; the order of
    `results` and `to`, the text of `message`, the values of `status` and the times, and the
    answer for an id that is no live deal are NOT measured (here: input order, link order, and an
    id that is no live deal gets the same no-associations error)."""
    inputs = body.get("inputs")
    if not isinstance(inputs, list) or len(inputs) > MAX_ASSOCIATION_INPUTS:
        raise ApiError(400)
    ids: list[str] = []
    for item in inputs:
        if not isinstance(item, dict) or not isinstance(item.get("id"), str):
            raise ApiError(400)
        ids.append(item["id"])
    state.association_asks.append(ids)
    deals = state.records["deals"]
    type_ = {
        "category": "HUBSPOT_DEFINED", "typeId": 3, "label": None,
        "fromObjectTypeId": "0-3", "toObjectTypeId": "0-1",
    }  # fmt: skip
    results: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for id_ in ids:
        contacts = state.links.get(id_, []) if id_ in deals and not deals[id_].archived else []
        if contacts:
            results.append({
                "from": {"id": id_},
                "to": [{"toObjectId": int(c), "associationTypes": [dict(type_)]} for c in contacts],
            })  # fmt: skip
        else:
            errors.append({
                "status": "error",
                "category": "OBJECT_NOT_FOUND",
                "subCategory": NO_ASSOCIATIONS,
                "message": f"No associations found for deal {id_}.",
                "context": {
                    "fromObjectId": [id_], "fromObjectType": ["deal"], "toObjectType": ["contact"],
                },
            })  # fmt: skip
    payload = {
        "completedAt": ms(state.now), "status": "COMPLETE", "startedAt": ms(state.now),
        "results": results,
        **({"errors": errors, "numErrors": len(errors)} if errors else {}),
    }  # fmt: skip
    status = 207 if errors else 200
    if state.rewrite_associations is not None:
        return state.rewrite_associations(status, payload)
    return status, payload


def route(
    state: HubSpotState, method: str, path: str, query: dict[str, list[str]], body: bytes, base: str
) -> tuple[int, dict[str, Any]]:
    parts = path.strip("/").split("/")
    if method == "POST" and parts == [
        "crm", "associations", API_VERSION, "deals", "contacts", "batch", "read"
    ]:  # fmt: skip
        try:
            parsed = json.loads(body or b"{}")
        except ValueError:
            raise ApiError(400) from None
        if not isinstance(parsed, dict):
            raise ApiError(400)
        return batch_read_associations(state, parsed)
    return 200, _route_json(state, method, path, parts, query, body, base)


def _route_json(
    state: HubSpotState,
    method: str,
    path: str,
    parts: list[str],
    query: dict[str, list[str]],
    body: bytes,
    base: str,
) -> dict[str, Any]:
    if (
        method == "POST"
        and len(parts) == 5
        and parts[:3] == ["crm", "objects", API_VERSION]
        and parts[4] == "search"
    ):
        try:
            parsed = json.loads(body or b"{}")
        except ValueError:
            raise ApiError(400) from None
        if not isinstance(parsed, dict):
            raise ApiError(400)
        return search(state, _object_type(parts[3]), parsed)
    if method == "GET":
        link_base = f"{base}{path}"
        if len(parts) == 4 and parts[:3] == ["crm", "objects", API_VERSION]:
            return list_objects(state, _object_type(parts[3]), query, link_base)
        if parts == ["crm", "owners", API_VERSION]:
            return list_owners(state, query, link_base)
        if parts == ["crm", "pipelines", API_VERSION, "deals"]:
            return {"results": state.pipelines}
        if len(parts) == 4 and parts[:3] == ["crm", "properties", API_VERSION]:
            return list_properties(state, _object_type(parts[3]))
    raise ApiError(404, f"No route for {method} {path}")


class _Server(ThreadingHTTPServer):
    state: HubSpotState
    token: str


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self._serve("GET")

    def do_POST(self) -> None:
        self._serve("POST")

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _serve(self, method: str) -> None:
        server = cast(_Server, self.server)
        state = server.state
        url = urlsplit(self.path)
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        with state.lock:
            state.requests.append((method, url.path))
        try:
            if self.headers.get("Authorization") != f"Bearer {server.token}":
                raise ApiError(
                    401,
                    "Authentication credentials not found.",
                    {"category": "INVALID_AUTHENTICATION"},
                )
            fault = state.take_fault()
            if fault is not None:
                raise fault
            state.run_hooks()
            base = f"http://{self.headers.get('Host')}"
            with state.lock:
                status, payload = route(state, method, url.path, parse_qs(url.query), body, base)
            self._send(status, payload, {})
        except ApiError as e:
            self._send(e.status, e.body, e.headers)

    def _send(self, status: int, payload: dict[str, Any], headers: dict[str, str]) -> None:
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)


@contextmanager
def serve(state: HubSpotState, token: str) -> Iterator[str]:
    """Run the emulator on 127.0.0.1 at a free port; yield its base URL."""
    server = _Server(("127.0.0.1", 0), _Handler)
    server.state = state
    server.token = token
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
