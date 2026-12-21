# seamjoin

Work in progress. Not ready for use.

seamjoin syncs HubSpot and your own Postgres database into a Postgres you own, and lets Claude answer questions
across both through a narrow, read-only MCP server.

The HubSpot used in tests and the demo is an emulator (`src/seamjoin/demo/hubspot.py`), not live HubSpot.
`uv run pytest -m live tests/contract` compares its response shapes with a live test account when a token is present.
Measured against a live test account: response shapes and the 10,000-result search cap. Taken from
HubSpot's documentation only: rate limits and the 429 response (the documentation does not mention
`Retry-After`, so the emulator can answer with or without it). A check that had no live records to
compare is reported as skipped, not passed.

The demo bookings database (field visits of the same fictional company) comes from `src/seamjoin/demo/bookings.py`;
`python -m seamjoin.demo.bookings_db` creates and fills it as its own database (`seamjoin_bookings`) in the local Docker Postgres.
The demo deployment reads it: set `SEAMJOIN_BOOKINGS_URL` (the variable `examples/demo/seamjoin.toml` names; a
sync without it stops with `missing setting: SEAMJOIN_BOOKINGS_URL`) to that database, for the local container
`postgresql://seamjoin:seamjoin_local@127.0.0.1:56432/seamjoin_bookings` (the password is for that container only).
People are matched between the two sources in SQL (`src/seamjoin/layers/match.sql`, `core.person_links`): the key is
the phone in international form, else the email; a name is never a key. With both sources configured, the folder's
`translate/*.sql` must define `core.visits` with at least `visit_id`, `phone` and `email` (see `examples/demo/translate`).
`raw` then holds the clients' names, phones and emails in plain text. Give the sync a role that can only read the
client's database.

`seamjoin sync | serve | status --deployment <folder>` (or `SEAMJOIN_DEPLOYMENT=<folder>`). The folder is
the client's own: `seamjoin.toml` (sources and their fields; secrets only as names of environment variables),
`translate/*.sql`, and a `.env` that its `.gitignore` excludes. `examples/demo` is the demo deployment.
