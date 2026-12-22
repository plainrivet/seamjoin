"""seamjoin: sync two sources into a database you own; read it through a narrow MCP server."""

import os

# dlt sends anonymous usage data to its own server by default; seamjoin sends nothing anywhere
# but the sources and the client's database. Set on import, before any dlt pipeline reads its
# settings; it overrides the user's own dlt setting, whatever it was.
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"

# dlt prints a refused load with Postgres's text, which quotes the refused row: a person's name,
# phone and e-mail. seamjoin raises its own error without them (sync.SyncFailed).
os.environ["RUNTIME__LOG_LEVEL"] = "CRITICAL"

# dlt takes the first Ctrl-C during a load for itself and goes on. A stopped sync has to stop: the
# next one reads again what this one did not finish (sync._loader).
os.environ["RUNTIME__INTERCEPT_SIGNALS"] = "false"

# dlt's usual JSON library, orjson, has four published defects (one critical, two high) and no
# fixed release as of 22 December 2026: PYSEC-2026-4403 to 4406. With this dlt uses simplejson;
# orjson is installed with dlt but never imported.
os.environ["DLT_USE_JSON"] = "simplejson"
