# seamjoin

Work in progress. Not ready for use.

seamjoin syncs HubSpot and your own Postgres database into a Postgres you own, and lets Claude answer questions
across both through a narrow, read-only MCP server.

See it answer: with only Docker and uv installed, run `uv run python -m seamjoin.demo` in a clone of this repository
(invented data, no key, no AI model). It may start a Postgres container, which keeps running; every run says how to remove it.

The HubSpot used in tests and the demo is an emulator (`src/seamjoin/demo/hubspot.py`), not live HubSpot.
`uv run pytest -m live tests/contract` compares its response shapes with a live test account when a token is present.
Measured against a live test account: response shapes and the 10,000-result search cap. Taken from
HubSpot's documentation only: rate limits and the 429 response (the documentation does not mention
`Retry-After`, so the emulator can answer with or without it). A check that had no live records to
compare is reported as skipped, not passed.

The demo makes databases and roles of its own (`seamjoin_demo*`) in the local Docker Postgres and touches no others.
To run `examples/demo` by hand: `python -m seamjoin.demo.bookings_db` fills the demo's other source (field visits of the
same fictional company), a database `seamjoin_bookings`; `SEAMJOIN_BOOKINGS_URL`, the variable `examples/demo/seamjoin.toml`
names, is its address, `postgresql://seamjoin:seamjoin_local@127.0.0.1:56432/seamjoin_bookings` (the password is for that container only).
People are matched between the two sources in SQL (`src/seamjoin/layers/match.sql`, `core.person_links`): the key is
the phone in international form, else the email; a name is never a key. With both sources configured, the folder's
`translate/*.sql` must define `core.visits` with at least `visit_id`, `phone` and `email` (see `examples/demo/translate`).
The section `[phones]` of `seamjoin.toml` is then required too: the country whose numbers people
write without a country code (its code, its trunk prefix such as `0`, how many digits follow).
What it does not cover is listed at the top of `match.sql`.
`raw` then holds the clients' names, phones and emails in plain text. Give the sync a role that can only read the
client's database.

`seamjoin sync | serve | status --deployment <folder>` (or `SEAMJOIN_DEPLOYMENT=<folder>`). The folder is
the client's own: `seamjoin.toml` (sources and their fields; secrets only as names of environment variables),
`translate/*.sql`, `questions/`, and a `.env` that its `.gitignore` excludes. `examples/demo` is the demo deployment.
Whoever writes these files is trusted like an administrator of seamjoin's database: their SQL runs
with the sync role.

Each question the server answers is a pair of files in the folder's `questions/`: `<name>.sql` (views the sync builds in
`business`, a line `-- answer`, then one SELECT with parameters bound as values) and `<name>.toml` (the tool's description,
its integer parameters with defaults and bounds, the sources its freshness comes from, and the fields of the answer, in
order, with a mark for the client's text). The server adds the data time, the warning, text cleaning, errors and the
audit line to every question; the answer holds only the declared fields, and a SELECT must `LIMIT` itself (there is no row
cap). Every file is checked as the server starts, but not its SQL: the sync checks that, after its
data load. A wrong file stops the server with one line naming it, and makes the sync fail (exit 2)
with the data already loaded and the old views in place; until a sync succeeds, `status` and a warning in
every answer say so. **An edit in the folder needs a sync, then a restart of the server** (in Claude
Desktop: quit and open it): the sync builds the views, the server reads the files as it starts. A
running server answers by the files it started with, with no word of an edit; once only one of the two is done, every
answer warns, and `status` tells of an edit not synced. One deployment per database: a sync of another folder replaces the
copy and the views, and the answers of the first one warn of it only if the two folders' files differ (not the `.env`):
two copies of one folder with different source addresses need two databases. `examples/demo/questions/stale_deals.*` is the worked
example; the format is described at the top of `src/seamjoin/questions.py`.

The top-level `timezone` of `seamjoin.toml` (an IANA name, required, written before the first `[table]`; the demo uses `Europe/Kyiv`) is the business time zone: the server's
database session uses it, so a day in a question is a day of that clock, daylight saving included.
The optional `stale_after_hours` beside it makes every answer and `status` say when the data is older than that.
