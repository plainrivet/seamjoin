"""The standard way: dlt's `rest_api` source, its built-in cursor paginator and its incremental.

Only `epoch_ms` is code of ours; every other line is a documented dlt feature, named in the comment.
"""

from datetime import datetime
from typing import Any

from dlt.extract.source import DltSource
from dlt.sources.rest_api import rest_api_source

PAGE = 200  # HubSpot's largest search page


def epoch_ms(value: str) -> int:
    return int(datetime.fromisoformat(value).timestamp() * 1000)


def source(base_url: str, token: str, properties: list[str]) -> DltSource:
    modified = "hs_lastmodifieddate"
    since = {"propertyName": modified, "operator": "GTE", "value": "{incremental.start_value}"}
    body: dict[str, Any] = {
        "filterGroups": [{"filters": [since]}],  # placeholder filled from the incremental
        "sorts": [{"propertyName": modified, "direction": "ASCENDING"}],
        "properties": properties,
        "limit": PAGE,
    }
    return rest_api_source(
        {
            "client": {"base_url": base_url, "auth": {"type": "bearer", "token": token}},
            "resources": [
                {
                    "name": "deals",
                    "primary_key": "id",  # key of the merge and of incremental's deduplication
                    "write_disposition": "merge",  # a record read again replaces its row
                    "endpoint": {
                        "path": "crm/objects/2026-09/deals/search",
                        "method": "POST",
                        "json": body,
                        "data_selector": "results",
                        # JSONResponseCursorPaginator: paging.next.after goes into the next body
                        "paginator": {
                            "type": "cursor",
                            "cursor_path": "paging.next.after",
                            "cursor_body_path": "after",
                        },
                        # dlt.sources.incremental: keeps the newest value seen between runs
                        "incremental": {
                            "cursor_path": f"properties.{modified}",
                            "initial_value": "1970-01-01T00:00:00.000Z",
                            "convert": epoch_ms,  # the filter takes epoch milliseconds
                        },
                    },
                }
            ],
        }
    )
