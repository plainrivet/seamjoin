"""seamjoin: sync two sources into a database you own; read it through a narrow MCP server."""

import os

# dlt sends anonymous usage data to its own server by default; seamjoin sends nothing anywhere
# but the sources and the client's database. Set on import, before any dlt pipeline reads its
# settings; it overrides the user's own dlt setting, whatever it was.
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
