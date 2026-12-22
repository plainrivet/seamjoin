"""examples/lost-records: the standard reader loses records that shift during the read, ours none.

Runs the example itself against the emulator; no Postgres.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "examples" / "lost-records"))

import lost_records


def test_standard_paging_loses_records_and_seamjoin_loses_none() -> None:
    _, standard_missing, _ = lost_records.measure(lost_records.standard)
    counts, missing, _ = lost_records.measure(lost_records.seamjoin)

    assert standard_missing > 0
    assert missing == 0
    assert counts[-1] == (lost_records.DEALS, lost_records.DEALS)
