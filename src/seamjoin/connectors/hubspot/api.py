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
  live) - so a renamed or removed field must be caught here, by name: `check_fields` compares
  the configured fields with HubSpot's property list at the start of every sync (path and
  shape of that list checked live on 2026-12-20; only each item's `name` is read), and `flatten` stops
  on a record that lacks one.
"""

import time
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from dlt.sources.helpers.requests import Client

from seamjoin.config import Config, ConfigError

API_VERSION = "2026-09"
SEARCH_PAGE = 200
LIST_PAGE = 100
SEARCH_INTERVAL_S = 0.2  # 5 searches per second per account

HUBSPOT_API = "https://api.hubapi.com"
OBJECTS = ("contacts", "deals")
LAST_MODIFIED = {"contacts": "lastmodifieddate", "deals": "hs_lastmodifieddate"}
TYPES = ("text", "time")  # a field's type in seamjoin.toml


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
        self.fields, token, self.base = settings(config)
        self.search_page = search_page
        self.search_interval_s = search_interval_s
        # dlt's client retries 429 and 5xx, honouring Retry-After when the server sends it
        # (HubSpot's documentation does not say it does) and backing off exponentially otherwise.
        self.http = Client(
            request_max_attempts=max_attempts,
            request_backoff_factor=backoff_factor,
            respect_retry_after_header=True,
        ).session
        self.http.headers["Authorization"] = f"Bearer {token}"
        self._next_search = 0.0

    def check_fields(self) -> None:
        """Every configured field exists in HubSpot, checked before anything is read."""
        for object_type in OBJECTS:
            path = f"/crm/properties/{API_VERSION}/{object_type}"
            known = {p["name"] for p in self._get(path, {})["results"]}
            missing = [f for f in self.fields[object_type] if f not in known]
            if missing:
                raise SyncError(
                    f"HubSpot {object_type}: property {', '.join(missing)} missing from HubSpot"
                    " (renamed or removed, or misspelled in seamjoin.toml?)"
                )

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
                "properties": list(self.fields[object_type]),
                "limit": self.search_page,
            }  # fmt: skip
            return list(self._search(object_type, body)["results"])

        def fresh(results: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
            for item in results:
                if item["id"] not in seen:
                    seen.add(item["id"])
                    yield flatten(object_type, tuple(self.fields[object_type]), item)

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


def settings(config: Config) -> tuple[dict[str, dict[str, str]], str, str]:
    """The [hubspot] section checked: fields per object, the token from the variable it names,
    the base URL (SEAMJOIN_HUBSPOT_BASE_URL, for the emulator; HubSpot's otherwise)."""
    section = config.settings.get("hubspot")
    if not isinstance(section, dict):
        raise ConfigError("seamjoin.toml: no [hubspot] section")
    token_env = section.get("token_env")
    if not isinstance(token_env, str) or not token_env.strip():
        raise ConfigError("seamjoin.toml: [hubspot] needs token_env, the token's variable name")
    token = config.env.get(token_env.strip(), "").strip()
    if not token:
        raise ConfigError(f"missing setting: {token_env.strip()}")
    base = config.env.get("SEAMJOIN_HUBSPOT_BASE_URL", "").strip().rstrip("/")
    return fields(section), token, base or HUBSPOT_API


def fields(section: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Per object, the fields seamjoin.toml asks for, each `text` or `time`, in its order. The
    last-modified field must be one: the incremental read and reconciliation go by it."""
    out = {}
    for object_type in OBJECTS:
        got = section.get(object_type)
        if not isinstance(got, dict):
            raise ConfigError(f"seamjoin.toml: no [hubspot.{object_type}] fields")
        for name, kind in got.items():
            if kind not in TYPES:
                raise ConfigError(
                    f"seamjoin.toml: hubspot {object_type} field {name}: type must be "
                    f"{' or '.join(TYPES)}"
                )
        if got.get(LAST_MODIFIED[object_type]) != "time":
            raise ConfigError(
                f"seamjoin.toml: hubspot {object_type} needs field {LAST_MODIFIED[object_type]}"
                ' = "time"'
            )
        out[object_type] = dict(got)
    return out


def flatten(object_type: str, properties: tuple[str, ...], item: dict[str, Any]) -> dict[str, Any]:
    """One row for raw: id plus every requested property; a missing property stops the sync."""
    props = item["properties"]
    missing = [p for p in properties if p not in props]
    if missing:
        raise SyncError(
            f"HubSpot {object_type} {item['id']}: property {', '.join(missing)} missing from the "
            "response (renamed or removed in HubSpot, or misspelled in seamjoin.toml?)"
        )
    return {"id": item["id"], **{p: props[p] for p in properties}}
