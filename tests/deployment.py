"""The demo deployment folder (examples/demo) and a Config for it, as tests build one.

The demo reads two sources. Most tests need HubSpot only, and a sync of the bookings database
would add a second database to each: they use `hubspot_only()`, the demo's own seamjoin.toml cut
before its [postgres] section and without translate/ (of its questions/ only stale_deals is kept). The tests that need both use DEMO.
"""

import atexit
import functools
import shutil
import tempfile
from pathlib import Path

from mcp.server.mcpserver import MCPServer

from seamjoin.config import Config, load
from seamjoin.mcp.server import build_server

DEMO = Path(__file__).parent.parent / "examples" / "demo"
POSTGRES_SECTION = "\n[postgres]\n"  # the demo's toml keeps it after every HubSpot section


@functools.cache
def hubspot_only() -> Path:
    """A folder with the demo's HubSpot sections only (made once, removed when the run ends)."""
    text = (DEMO / "seamjoin.toml").read_text()
    assert POSTGRES_SECTION in text, "examples/demo/seamjoin.toml has no [postgres] section"
    kept, dropped = text.split(POSTGRES_SECTION)
    assert "[hubspot" not in dropped, "a HubSpot section after [postgres] would be lost here"
    folder = Path(tempfile.mkdtemp(prefix="seamjoin_demo_"))
    atexit.register(shutil.rmtree, folder, ignore_errors=True)
    (folder / "seamjoin.toml").write_text(kept.rstrip() + "\n")
    shutil.copy(DEMO / ".gitignore", folder / ".gitignore")
    (folder / "questions").mkdir()
    for suffix in (".sql", ".toml"):  # stale_deals reads HubSpot only: the others need the visits
        shutil.copy(DEMO / "questions" / f"stale_deals{suffix}", folder / "questions")
    return folder


@functools.cache
def server() -> MCPServer:
    """The MCP server of the HubSpot-only demo folder: its one question, stale_deals."""
    return build_server(hubspot_only())


def demo_config(
    db_url: str, token: str, base: str, pipelines_dir: str, deployment: Path | None = None
) -> Config:
    return load(
        {
            "SEAMJOIN_DEPLOYMENT": str(deployment or hubspot_only()),
            "SEAMJOIN_DB_URL": db_url,
            "SEAMJOIN_HUBSPOT_TOKEN": token,
            "SEAMJOIN_HUBSPOT_BASE_URL": base,
            "SEAMJOIN_PIPELINES_DIR": pipelines_dir,
        }
    )
