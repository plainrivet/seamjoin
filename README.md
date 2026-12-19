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
