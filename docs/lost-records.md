# My sync finished without errors. Three records were missing

Before writing a sync of my own, I tried a ready one. I took [dlt](https://dlthub.com/docs), an open source loader, an
emulator of a booking service, and 1,200 invented records. While it was reading, I changed 30 records, as people do on
an ordinary working day.

The load finished without errors. The database held 1,197 records.

I ran it again. Still 1,197. Those three records would not arrive until somebody happened to edit them. And nothing said
so: no error, and 1,197 looks like a perfectly normal number.

## Where they went

I had set up the reading in a common way: pages by position (`offset`), the records changed longest ago first. Picture
eight records and pages of four:

```
first page:          [A B C D] E F G H      A B C D are read
someone changes B:    A C D E [F G H B]     B is now the newest and moves to the end
second page:         offset=4, so it starts at F
```

E is never read. It stood fifth, and when B left for the end, it moved up to fourth place, onto a page already turned.

That is only half of it. The sync remembers the newest change time it has seen, to ask only for newer records next time.
It has seen B, changed a moment ago. E was changed earlier, so to the sync it is old news. A skipped record has become a
lost one.

The record that goes missing here is not the one that was changed. It is another one, which nobody touched.

## What I did

**I stopped counting places.** Instead of "give me the records from the fifth on", the sync says "give me the records
from D's change time on", D being the last one it read. It no longer matters who moved where: E comes right after D. On
the same data, all 1,200 arrived.

This has a trap of its own: after a bulk edit, many records share one change time. So the boundary is included, repeats
are dropped by record id, and if a whole page has the same time, the sync reads through that group by id.

**I added a comparison.** After each read, the sync takes the list of all ids with their change times from the source
and compares it with its copy. What is missing or outdated, it reads once more. If that does not help, the sync reports
the record as lost. This is not free: the whole list has to be read every time, and I have not measured it on large
tables. But the first change closes one way to lose records, and the comparison can catch other ones too, as long as an
edit moves the change time and the source's list is complete.

## Check your own

1. Take all record ids with their last change times from the source, in one export or query. If you have to read them in
   pages, ask each time for ids after the last one you saw, not by position.
2. Take the same from your copy.
3. Find the ids your copy lacks, and those whose time in the copy is older. Some of them may simply be waiting for the
   next sync.
4. Run one more sync and compare those records again. Every difference that is still there needs an explanation.

If something is left, look at how your sync turns pages. `offset`, `skip` or a page number, together with sorting by
change time, is the first thing to check.

## What I do not know

- Everything here is invented data on emulators, not a client's case. The HubSpot emulator below treats the search cursor
  `after` as a position in the list. I have not checked that live HubSpot does the same.
- How many records you lose depends on how many change during the read. If nothing changes, nothing is lost this way.
- This is not a fault in dlt: it did what I configured. Other settings avoid the loss, and each has its price.

## Run it yourself

The code of that first experiment was throwaway and is not in this repository. A similar one is, on an emulator of
HubSpot's search: 30 deals are renamed between two pages, and 15 of 1,200 never arrive. seamjoin's reader has all 1,200
after its second run, before any comparison. You need only [uv](https://docs.astral.sh/uv/), no Docker and no keys. In a
clone of this repository:

```sh
uv run python examples/lost-records/lost_records.py
```

My settings are in [dlt_standard.py](../examples/lost-records/dlt_standard.py); the version of dlt and the settings that
help are in [the example's README](../examples/lost-records/README.md).

Both changes are at work in [seamjoin](../README.md), an early open source tool. It copies HubSpot and your own Postgres
database into one place, so that Claude can answer the questions you define about both. If you know a case where this
goes differently, open an issue.
