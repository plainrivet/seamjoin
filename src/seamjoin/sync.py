"""One sync: load changes into `raw` with dlt, reconcile ids, rebuild `core` and `business`.

Run: python -m seamjoin.sync
"""

import os
import sys
import time
from typing import Any

import dlt
import psycopg2  # type: ignore[import-untyped]  # no stubs: not downloading types-psycopg2

from seamjoin import layers
from seamjoin.config import Config, load
from seamjoin.connectors.hubspot import HubSpot, reconcile, resources
from seamjoin.meta import Run

# HubSpot says new and changed records may take "a few moments" to reach search; the upper
# bound stays this far behind this machine's clock (an estimate). A record that reaches search
# later than this, or a clock more than this ahead of HubSpot's, is read by no sync until it
# changes again; reconciliation reports it as lost (older or absent in raw), not silently.
SEARCH_LAG_MS = 5 * 60 * 1000


def run(config: Config, *, now_ms: int | None = None, hub: HubSpot | None = None) -> list[Run]:
    hub = hub or HubSpot(config)
    upper_ms = (now_ms if now_ms is not None else int(time.time() * 1000)) - SEARCH_LAG_MS
    options: dict[str, Any] = (
        {"pipelines_dir": config.pipelines_dir} if config.pipelines_dir else {}
    )
    pipeline = dlt.pipeline(
        pipeline_name="seamjoin_hubspot",
        destination=dlt.destinations.postgres(credentials=config.db_url),
        dataset_name="raw",
        **options,
    )
    # A load interrupted earlier (kill, crash) leaves a package that dlt would load INSTEAD of
    # extracting anything new; load it first, then extract.
    if pipeline.has_pending_data:
        pipeline.run()
    pipeline.run(resources(hub, upper_ms))
    conn: Any = psycopg2.connect(config.db_url)
    try:
        runs = reconcile(hub, conn, upper_ms)
        layers.build(conn)
        return runs
    finally:
        conn.close()


def main() -> int:
    runs = run(load(os.environ))
    for r in runs:
        print(f"{r.source} {r.object}: source {r.source_count}, raw {r.raw_count}, "
              f"deleted {r.deleted}, lost {len(r.lost_ids)}, {'ok' if r.ok else 'NOT OK'}")  # fmt: skip
    return 0 if all(r.ok for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
