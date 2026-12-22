# 15 of 1,200 records never arrived, and nothing failed

*Everything here ran on an emulator of HubSpot's search, not on live HubSpot. The emulator treats the `after` value of
a search page as a position in the list; HubSpot's documentation does not say.*

A sync reads 1,200 deals, page by page. While it reads, people keep working: 30 deals get a new name. The sync ends
without an error. Then it runs again, to pick up what changed.

After both runs, 15 deals are missing. Nobody had touched those 15. Until someone edits them, no later run will ask
for them: as far as the sync knows, they are old news.

```
dlt rest_api, `after` paging:
  after run 1: 1185 of 1200 arrived, 1185 up to date
  after run 2: 1185 of 1200 arrived, 1185 up to date
  never arrived: 15 deals (0 of them renamed)
```

## How a record gets lost

That paging by position skips records when the list changes is well known. What makes it worse here is the bookmark an
incremental sync keeps: it turns a skipped record into a lost one.

The setup is a common one. Ask for records sorted by last change, oldest first. Take pages of 200 by position: 0, 200,
400 and so on. Remember the newest change time you saw, and start there next time.

After page 3 the sync has read 600 deals. Now 30 deals are renamed, spread evenly over the list, so 15 of them are
among the 600 already read. Each renamed deal gets a new change time and moves to the end.

```
                                          position 600: page 4 starts here
                                          v
before:  [ 600 deals, all read           ][ 15 deals ][ the rest             ]
after:   [ 585 of them     ][ 15 deals   ][ the rest             ][ renamed  ]
```

Fifteen places opened up at the front, so everything behind moved up by fifteen. Page 4 still starts at position 600.
The 15 deals that slid across that line are on no page the sync reads.

The second half of the trap is the bookmark. The sync has seen the renamed deals, with the newest times of all. Next
time it asks for changes after that moment. The lost 15 are older, so they are not in the answer.

Nothing warns you: no failed request, no error, and a count that looks about right.

## What helps

**Page by key, not by position.** Take the change time of the last record on the page and ask for records from that
time on, always from the start of the result. A deal that moves away shifts nothing, because the next question does
not depend on how many came before. [seamjoin](../README.md), the tool this example comes from, copies HubSpot and a
client's own database into one Postgres, and its HubSpot connector pages this way. Two details matter:

- Fix an upper limit before the first page, and leave anything changed later to the next run. In the example this
  means that after run 1 seamjoin holds *fewer* current deals than the other reader, 1,170 against 1,185. After run 2
  it holds all 1,200.
- Many records can share one change time, after a bulk edit for instance. If a whole page has the same time, go on by
  record id inside it.

**Or change the settings you have.** The reader that lost records here is [dlt](https://dlthub.com/docs), a good open
source loader, version 1.33.0, with the generic REST source as I configured it. Some settings avoid the loss:

| Change | Never arrived | Arrived, but still old after run 2 |
| --- | --- | --- |
| none: oldest change first | 15 | 0 |
| newest change first | 0 | 0 |
| no sorting (the emulator then sorts by id) | 0 | 15 |
| read the last 30 days again on each run (`lag`) | 0 | 0 |
| read the last hour again on each run (`lag`) | 15 | 0 |

None of them is free. Newest first survives renames, but not deletions: when 30 deals already read were deleted
instead, 30 others never arrived. Reading a window again works only if the window reaches back to the oldest lost
record. Here the lost deals were about 25 days old, so 30 days was enough; on a first load it can mean all of history.
dlt documents [`lag`](https://dlthub.com/docs/general-usage/incremental/lag) and warns that its
[`row_order`](https://dlthub.com/docs/general-usage/incremental/cursor) setting needs a source that returns rows in
order; on the pages I read I found no word about pages that shift.

**Whatever you do, compare.** Now and then, fetch the list of all ids with their change times from the source and
compare it with your copy. It finds records that are missing or carry another change time, whatever the cause, as long
as that list itself is complete. seamjoin does it on every sync, and says in its answers when records are missing.

## What this does not show

- Whether live HubSpot behaves like this. Its [search
  documentation](https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm) asks for an integer in
  `after`, which suggests a position, but I did not find it stated, and did not test it. The emulator treats it as
  one.
- How often it happens. The number 15 comes from my setup: 30 renames at one moment, half of them on pages already
  read. With no changes during the read, nothing is lost.
- What a slow search index does. HubSpot says that changes reach the search with a delay. A record that shows up late
  can be missed by paging by key too; the comparison above is what catches it.
- Anything about dlt's ready-made HubSpot source. The example uses the generic REST source.

## Run it

You need [uv](https://docs.astral.sh/uv/). In a clone of this repository:

```sh
uv run python examples/lost-records/lost_records.py
```

It prints the result above and seamjoin's. The code is in [examples/lost-records](../examples/lost-records); the rows
of the table need the small edits its README names, and the run with deletions is not in the repository. If you know a
case where this goes differently, open an issue.
