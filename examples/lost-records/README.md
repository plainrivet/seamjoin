# Records that change while they are read

```
uv run python examples/lost-records/lost_records.py
```

No Docker, no database, no account. Everything runs against the emulator in
`src/seamjoin/demo/hubspot.py`, **not against live HubSpot**. The emulator treats the search
cursor `after` as a position in the current result list; we have not checked that live HubSpot
does the same.

The emulator holds 1200 deals. A first run reads them in pages of 200; after the third page, 30
deals are renamed (every 40th in read order, one a second). Then a second run reads what changed since.

- `dlt_standard.py`: dlt's `rest_api` source, cursor paginator and incremental, sorted oldest
  change first. A renamed deal moves to the end of the list, the deals behind it move up, and
  some move onto pages already read. Nobody touched the deals that go missing, so no later run
  asks for them again.
- seamjoin (`src/seamjoin/connectors/hubspot`): the next query starts from the last modification
  time read, not from a position. A deal renamed before it was read is left for the next run, so
  after run 1 it is still missing, and one renamed after it was read is old until run 2.
  After run 1 it therefore has fewer deals up to date (1170) than the dlt reader (1185); after
  run 2 it has all 1200.

Both write into the same in-memory table, merged by id. This runs the connector's reader only,
without the reconciliation a full seamjoin sync does afterwards.

## What else avoids the loss

The result depends on the configuration. Measured with this example by editing
`dlt_standard.py`, with dlt 1.33.0:

| Change | Never arrived | Arrived, but still old after run 2 |
|---|---|---|
| none | 15 | 0 |
| `"direction": "DESCENDING"` | 0 | 0 |
| remove `"sorts"` (the emulator then orders by id) | 0 | 15 |
| `"lag": 30 * 86400` in `incremental` | 0 | 0 |
| `"lag": 3600` in `incremental` | 15 | 0 |

- **Newest first** survives renames: records move towards pages already read, so some are read
  twice and merged. It does not survive records that leave the list during the read: with 30
  already-read deals deleted instead of renamed, 30 other deals never arrived.
- **Order by id** does not move on a rename, so every deal arrives. But the incremental cursor takes the newest
  time it saw, and deals read before their rename, with an earlier time, stay old. Deletions shift this order
  too: 30 other deals never arrived.
- **`lag`** makes the next run re-read a time window. It works only if the window reaches back
  past the oldest deal that was skipped; in a first load that can be the whole history.

So this is not "dlt loses records". It is: paging by position over a list that changes can skip
records, and the incremental cursor then moves past them.
