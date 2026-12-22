"""Reading HubSpot. Everything that knows HubSpot's URLs, paging and limits is in this file.

Reading changed records uses keyset paging, never the `after` offset (see `changed`), so a
change during the read cannot shift unread records out of a page, and no query pages towards
the 10,000-result cap.

Facts this relies on (developers.hubspot.com, read 2026-12-19, and a live test account):
- search: at most 200 per page, 10,000 results per query, archived records never returned,
  5 requests per second per account (api-reference/search/guide);
- list: at most 100 per page (measured live: "You can only request at most 100 objects in
  one request.");
- association batch read, deals to contacts (documented limit 1,000 inputs per request; the
  documentation says the search endpoint returns no associations, not checked live). Live test
  account, 2026-12-21: the answer is HTTP 207 when some deal is in `errors`
  and 200 without the `errors` and `numErrors` keys when none is (one linked deal), with `results` (one per deal that has contacts:
  `from.id` a string, `to` entries with `toObjectId` an int) and `errors` (one per deal without
  contacts, category OBJECT_NOT_FOUND, subCategory crm.associations.NO_ASSOCIATIONS_FOUND, the
  deal's id in `context.fromObjectId`). Not measured: `paging` inside a result (stops the sync), how many `to` entries come before
  paging, rate limits of this endpoint. That a link change moves the deal's last-modified time is
  measured only in part: see `deals_to_link` in source.py;
- a requested property that does not exist is silently left out of the response (measured
  live) - so a renamed or removed field must be caught here, by name: `check_fields` compares
  the configured fields with HubSpot's property list at the start of every sync (path and
  shape of that list checked live on 2026-12-20; only each item's `name` is read), and `flatten` stops
  on a record that lacks one.
"""

import re
import time
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.sources.helpers.requests import Client
from requests import RequestException

from seamjoin.config import Config, ConfigError, SyncError, variable

API_VERSION = "2026-09"
SEARCH_PAGE = 200
LIST_PAGE = 100
ASSOCIATION_BATCH = 1000  # documented limit of inputs per association batch read
NO_ASSOCIATIONS = ("OBJECT_NOT_FOUND", "crm.associations.NO_ASSOCIATIONS_FOUND")
SEARCH_INTERVAL_S = 0.2  # 5 searches per second per account

HUBSPOT_API = "https://api.hubapi.com"
OBJECTS = ("contacts", "deals")
LAST_MODIFIED = {"contacts": "lastmodifieddate", "deals": "hs_lastmodifieddate"}
# The fields core.sql reads (a test compares): the deployment may add others, not leave these out.
CORE_FIELDS = {
    "contacts": ("firstname", "lastname", "email", "phone", "createdate"),
    "deals": ("dealname", "dealstage", "pipeline", "hubspot_owner_id", "createdate"),
}
TYPES = ("text", "time")  # a field's type in seamjoin.toml
GROUP_NAME = re.compile(r"[a-z]+(_[a-z]+)*")  # a group's name in [hubspot.stage_groups]


def epoch_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


class HubSpot:
    def __init__(
        self,
        config: Config,
        *,
        search_page: int = SEARCH_PAGE,
        search_interval_s: float = SEARCH_INTERVAL_S,
        association_batch: int = ASSOCIATION_BATCH,
        backoff_factor: float = 1,
        max_attempts: int = 6,
    ) -> None:
        self.fields, token, self.base, self.stage_group_of = settings(config)
        self.search_page = search_page
        self.search_interval_s = search_interval_s
        self.association_batch = association_batch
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
        return dict(self._ask("GET", path, params=params)[1])

    def _ask(self, method: str, path: str, **sent: Any) -> tuple[int, Any]:
        """Status and body. What the client's retries did not cure is one plain line."""
        try:
            resp = self.http.request(method, f"{self.base}{path}", **sent)
            return resp.status_code, resp.json()
        except RequestException as e:
            status = None if e.response is None else e.response.status_code
            if status in (401, 403):
                raise SyncError(
                    f"HubSpot refused the token (HTTP {status}): it is wrong, expired, or lacks the"
                    f" right to read {path}"
                ) from None
            what = type(e).__name__ if status is None else f"HTTP {status}"
            raise SyncError(
                f"HubSpot gave no answer to {path} ({what}): sync again later"
            ) from None

    def _search(self, object_type: str, body: dict[str, Any]) -> dict[str, Any]:
        wait = self._next_search - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._next_search = time.monotonic() + self.search_interval_s
        path = f"/crm/objects/{API_VERSION}/{object_type}/search"
        return dict(self._ask("POST", path, json=body)[1])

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

    def deal_contacts(self, deal_ids: list[str]) -> dict[str, list[str]]:
        """Per deal id, the ids of its linked contacts (empty for a deal with none), in batches of
        `association_batch` ids, one request each. Every input must be accounted for exactly once
        in `results` or `errors`; anything else stops the sync (see `_association_links`)."""
        out: dict[str, list[str]] = {}
        for start in range(0, len(deal_ids), self.association_batch):
            batch = deal_ids[start : start + self.association_batch]
            path = f"/crm/associations/{API_VERSION}/deals/contacts/batch/read"
            sent = {"inputs": [{"id": i} for i in batch]}
            out |= _association_links(batch, *self._ask("POST", path, json=sent))
        return out

    def owners(self) -> Iterator[dict[str, Any]]:
        for o in self._list(f"/crm/owners/{API_VERSION}", {}):
            yield {
                "id": o["id"],
                "first_name": storable(o.get("firstName")),
                "last_name": storable(o.get("lastName")),
            }

    def stages(self) -> Iterator[dict[str, Any]]:
        """Every stage of every pipeline with its configured group (None when it has none). A
        group names stage ids, not pipeline and id: two pipelines that both have a stage with that
        id both get its group, and one listing it is enough for a named stage to count as listed."""
        pipelines = self._get(f"/crm/pipelines/{API_VERSION}/deals", {})["results"]
        listed = {s["id"] for pipeline in pipelines for s in pipeline["stages"]}
        for stage, group in self.stage_group_of.items():
            # No stage at all is for the load to refuse (`stages_or_stop`), with its own message.
            if listed and stage not in listed:
                raise SyncError(
                    f"HubSpot lists no deal stage {stage!r}, named in seamjoin.toml"
                    f" [hubspot.stage_groups] {group}"
                )
        for pipeline in pipelines:
            for s in pipeline["stages"]:
                yield {
                    "pipeline_id": pipeline["id"],
                    "id": s["id"],
                    "label": storable(s["label"]),
                    "display_order": s["displayOrder"],
                    "is_closed": s["metadata"]["isClosed"] == "true",
                    "stage_group": self.stage_group_of.get(s["id"]),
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


def settings(config: Config) -> tuple[dict[str, dict[str, str]], str, str, dict[str, str]]:
    """The [hubspot] section checked: fields per object, the token from the variable it names,
    the base URL (SEAMJOIN_HUBSPOT_BASE_URL, for the emulator; HubSpot's otherwise), and the
    group of each stage named in [hubspot.stage_groups]."""
    section = config.settings.get("hubspot")
    if not isinstance(section, dict):
        raise ConfigError("seamjoin.toml: no [hubspot] section")
    token_env = variable(section, "token_env", "[hubspot]")
    token = config.env.get(token_env, "").strip()
    if not token:
        raise ConfigError(f"missing setting: {token_env}")
    if not re.fullmatch(r"[!-~]+", token):
        raise ConfigError(
            f"{token_env} is not a HubSpot key: it holds a space or a letter not in ASCII"
        )
    base = config.env.get("SEAMJOIN_HUBSPOT_BASE_URL", "").strip().rstrip("/")
    return fields(section), token, base or HUBSPOT_API, stage_groups(section)


NAMING = NamingConvention(max_length=63)  # dlt's names of columns, as Postgres takes them


def fields(section: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Per object, the fields seamjoin.toml asks for, each `text` or `time`, in its order. The
    last-modified field must be one: the incremental read and reconciliation go by it. So must
    CORE_FIELDS: a field left out of the list stays empty in raw, and matching finds nobody."""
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
            if NAMING.normalize_path(name) != name:  # raw would hold it under another name
                raise ConfigError(
                    f"seamjoin.toml: hubspot {object_type} field {name} is not supported: the loader"
                    " would rename its column"
                )
        if got.get(LAST_MODIFIED[object_type]) != "time":
            raise ConfigError(
                f"seamjoin.toml: hubspot {object_type} needs field {LAST_MODIFIED[object_type]}"
                ' = "time"'
            )
        lacking = [f for f in CORE_FIELDS[object_type] if f not in got]
        if lacking:
            raise ConfigError(
                f"seamjoin.toml: [hubspot.{object_type}] must also list {', '.join(lacking)}:"
                " seamjoin's own views read it"
            )
        out[object_type] = dict(got)
    return out


def stage_groups(section: dict[str, Any]) -> dict[str, str]:
    """Stage id to group name from [hubspot.stage_groups] (optional): names in words (a-z, single
    underscores) to non-empty lists of distinct stage ids. A stage in two groups is an error: a
    deal has one group."""
    got = section.get("stage_groups", {})
    if not isinstance(got, dict):
        raise ConfigError("seamjoin.toml: [hubspot.stage_groups] must be a table")
    out: dict[str, str] = {}
    for group, stages in got.items():
        where = f"seamjoin.toml: [hubspot.stage_groups] {group}"
        if not GROUP_NAME.fullmatch(group):
            raise ConfigError(
                f"{where}: the name must be words of a-z joined by single underscores"
            )
        if (
            not isinstance(stages, list)
            or not stages
            or not all(isinstance(s, str) and s and s == s.strip() for s in stages)
            or len(set(stages)) != len(stages)
        ):
            raise ConfigError(
                f"{where} must be a non-empty list of distinct stage ids"
                " (strings, no spaces around them)"
            )
        for stage in stages:
            if stage in out:
                raise ConfigError(f"{where}: stage {stage} is also in group {out[stage]}")
            out[stage] = group
    return out


def storable(value: Any) -> Any:
    """Half of a cut emoji cannot be stored in Postgres: it becomes the replacement character."""
    if not isinstance(value, str):
        return value
    return value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")


def flatten(object_type: str, properties: tuple[str, ...], item: dict[str, Any]) -> dict[str, Any]:
    """One row for raw: id plus every requested property; a missing property stops the sync."""
    props = item["properties"]
    missing = [p for p in properties if p not in props]
    if missing:
        raise SyncError(
            f"HubSpot {object_type} {item['id']}: property {', '.join(missing)} missing from the "
            "response (renamed or removed in HubSpot, or misspelled in seamjoin.toml?)"
        )
    return {"id": item["id"], **{p: storable(props[p]) for p in properties}}


def _association_links(batch: list[str], status: int, body: Any) -> dict[str, list[str]]:
    """One batch answer checked against the ids asked for: a deal's contacts from `results`, no
    contacts from the "no associations" error, and anything else a SyncError naming what and
    where (the batch's first deal, the deal, or the answer's key)."""
    where = f"HubSpot deal-contact associations (batch of {len(batch)} from deal {batch[0]})"

    def bad(what: str) -> SyncError:
        return SyncError(f"{where}: {what}")

    if status not in (200, 207):
        raise bad(f"unexpected HTTP status {status}")
    if not isinstance(body, dict) or not isinstance(body.get("results"), list):
        raise bad("the answer has no `results` list")
    errors = body.get("errors", [])
    if not isinstance(errors, list):
        raise bad("`errors` is not a list")
    asked, found = set(batch), {}
    for result in body["results"]:
        origin = result.get("from") if isinstance(result, dict) else None
        deal = origin.get("id") if isinstance(origin, dict) else None
        if not isinstance(deal, str):
            raise bad("a result has no string from.id")
        if deal not in asked:
            raise bad(f"deal {deal} was not asked for")
        if deal in found:
            raise bad(f"deal {deal} appears twice in `results`")
        if "paging" in result:
            raise bad(f"deal {deal}: the result carries paging; its links are not all read")
        to = result.get("to")
        if not isinstance(to, list):
            raise bad(f"deal {deal}: `to` is not a list")
        ids = []
        for entry in to:
            target = entry.get("toObjectId") if isinstance(entry, dict) else None
            if not isinstance(target, int) or isinstance(target, bool):
                raise bad(f"deal {deal}: a `to` entry has no integer toObjectId")
            ids.append(str(target))
        found[deal] = list(dict.fromkeys(ids))
    for error in errors:
        if not isinstance(error, dict):
            raise bad("an entry of `errors` is not an object")
        kind = (error.get("category"), error.get("subCategory"))
        context = error.get("context")
        from_ids = context.get("fromObjectId") if isinstance(context, dict) else None
        if kind != NO_ASSOCIATIONS:
            raise bad(
                f"error {kind[0]} / {kind[1]} for deal(s) {from_ids} (status {error.get('status')})"
            )
        if (
            not isinstance(from_ids, list)
            or not from_ids
            or not all(isinstance(i, str) for i in from_ids)
        ):
            raise bad("a no-associations error has no context.fromObjectId list of strings")
        for deal in from_ids:
            if deal not in asked:
                raise bad(f"deal {deal} was not asked for")
            if deal in found:
                raise bad(f"deal {deal} is in `results` and in `errors`, or twice in `errors`")
            found[deal] = []
    missing = [i for i in batch if i not in found]
    if missing:
        raise bad(f"deal {missing[0]} is in neither `results` nor `errors` ({len(missing)} such)")
    return found
