"""Reading HubSpot. Everything that knows HubSpot's URLs, paging and limits is in this file.

Reading changed records uses keyset paging, never the `after` offset (see `changed`), so a
change during the read cannot shift unread records out of a page, and no query pages towards
the 10,000-result cap.

Facts this relies on (developers.hubspot.com, read 2026-12-19, and a live test account):
- search: at most 200 per page, 10,000 results per query, archived records never returned,
  5 requests per second per account (api-reference/search/guide);
- list: at most 100 per page (measured live: "You can only request at most 100 objects in
  one request.");
- a requested property that does not exist is silently left out of the response (measured
  live) - so a renamed or removed field must be caught here, by name. It is caught on the
  first changed record that lacks it; a sync that reads no changes keeps the copy it has.
"""

import time
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from dlt.sources.helpers.requests import Client

from seamjoin.config import Config

API_VERSION = "2026-09"
SEARCH_PAGE = 200
LIST_PAGE = 100
SEARCH_INTERVAL_S = 0.2  # 5 searches per second per account

LAST_MODIFIED = {"contacts": "lastmodifieddate", "deals": "hs_lastmodifieddate"}
PROPERTIES = {
    "contacts": ("firstname", "lastname", "email", "phone", "createdate", "lastmodifieddate"),
    "deals": (
        "dealname", "dealstage", "pipeline", "hubspot_owner_id", "createdate",
        "hs_lastmodifieddate",
    ),
}  # fmt: skip


class SyncError(Exception):
    """The source answered in a way the sync cannot trust; the message says what and where."""


def epoch_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


class HubSpot:
    def __init__(
        self,
        config: Config,
        *,
        search_page: int = SEARCH_PAGE,
        search_interval_s: float = SEARCH_INTERVAL_S,
        backoff_factor: float = 1,
        max_attempts: int = 6,
    ) -> None:
        self.base = config.hubspot_base_url
        self.search_page = search_page
        self.search_interval_s = search_interval_s
        # dlt's client retries 429 and 5xx, honouring Retry-After when the server sends it
        # (HubSpot's documentation does not say it does) and backing off exponentially otherwise.
        self.http = Client(
            request_max_attempts=max_attempts,
            request_backoff_factor=backoff_factor,
            respect_retry_after_header=True,
        ).session
        self.http.headers["Authorization"] = f"Bearer {config.hubspot_token}"
        self._next_search = 0.0

    def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        resp = self.http.get(f"{self.base}{path}", params=params)
        return dict(resp.json())

    def _search(self, object_type: str, body: dict[str, Any]) -> dict[str, Any]:
        wait = self._next_search - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._next_search = time.monotonic() + self.search_interval_s
        path = f"/crm/objects/{API_VERSION}/{object_type}/search"
        resp = self.http.post(f"{self.base}{path}", json=body)
        return dict(resp.json())

    def changed(self, object_type: str, lower_ms: int, upper_ms: int) -> Iterator[dict[str, Any]]:
        """Records with lower_ms <= last-modified < upper_ms, each once, as flat dicts.

        Every query starts at offset 0 and moves by a key, never by `after`: by last-modified,
        and inside one millisecond that fills a whole page, by record id. A record that changes
        during the read gets a last-modified at or past the upper bound and leaves the window;
        the records after it do not shift, because the next query starts from a key, not from a
        count. The next sync reads the changed record.
        """
        prop = LAST_MODIFIED[object_type]
        seen: set[str] = set()

        def page(filters: list[dict[str, Any]], sort: str) -> list[dict[str, Any]]:
            body = {
                "filterGroups": [{"filters": [
                    {"propertyName": prop, "operator": "LT", "value": str(upper_ms)}, *filters,
                ]}],
                "sorts": [{"propertyName": sort, "direction": "ASCENDING"}],
                "properties": list(PROPERTIES[object_type]),
                "limit": self.search_page,
            }  # fmt: skip
            return list(self._search(object_type, body)["results"])

        def fresh(results: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
            for item in results:
                if item["id"] not in seen:
                    seen.add(item["id"])
                    yield flatten(object_type, item)

        lower = lower_ms
        while True:
            results = page([{"propertyName": prop, "operator": "GTE", "value": str(lower)}], prop)
            yield from fresh(results)
            if len(results) < self.search_page:
                return
            last = epoch_ms(results[-1]["properties"][prop])
            if last > lower:
                lower = last  # records at `last` are read again by the next query; `seen` skips
                continue
            # A whole page shares one millisecond: walk it by id (filter and sort by
            # hs_object_id were checked live on 2026-12-19, on two records).
            after_id = "0"
            while True:
                results = page(
                    [
                        {"propertyName": prop, "operator": "EQ", "value": str(lower)},
                        {"propertyName": "hs_object_id", "operator": "GT", "value": after_id},
                    ],
                    "hs_object_id",
                )
                yield from fresh(results)
                if len(results) < self.search_page:
                    break
                after_id = results[-1]["id"]
            lower += 1

    def ids(self, object_type: str) -> dict[str, int]:
        """Every non-archived id with its last-modified time in ms."""
        prop = LAST_MODIFIED[object_type]
        out: dict[str, int] = {}
        for item in self._list(f"/crm/objects/{API_VERSION}/{object_type}", {"properties": prop}):
            out[item["id"]] = epoch_ms(item["properties"][prop])
        return out

    def owners(self) -> Iterator[dict[str, Any]]:
        for o in self._list(f"/crm/owners/{API_VERSION}", {}):
            yield {
                "id": o["id"],
                "first_name": o.get("firstName"),
                "last_name": o.get("lastName"),
                "email": o.get("email"),
            }

    def stages(self) -> Iterator[dict[str, Any]]:
        for pipeline in self._get(f"/crm/pipelines/{API_VERSION}/deals", {})["results"]:
            for s in pipeline["stages"]:
                yield {
                    "pipeline_id": pipeline["id"],
                    "id": s["id"],
                    "label": s["label"],
                    "display_order": s["displayOrder"],
                    "is_closed": s["metadata"]["isClosed"] == "true",
                }

    def _list(self, path: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        after: str | None = None
        while True:
            query = {**params, "limit": LIST_PAGE, **({"after": after} if after else {})}
            data = self._get(path, query)
            yield from data["results"]
            nxt = data.get("paging", {}).get("next")
            if not nxt:
                return
            after = nxt["after"]


def flatten(object_type: str, item: dict[str, Any]) -> dict[str, Any]:
    """One row for raw: id plus every requested property; a missing property stops the sync."""
    props = item["properties"]
    missing = [p for p in PROPERTIES[object_type] if p not in props]
    if missing:
        raise SyncError(
            f"HubSpot {object_type} {item['id']}: property {', '.join(missing)} missing from the "
            "response (renamed or removed in HubSpot?)"
        )
    return {"id": item["id"], **{p: props[p] for p in PROPERTIES[object_type]}}
