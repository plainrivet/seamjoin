"""The server starts as Claude Desktop starts it: a subprocess over stdio."""


def test_the_server_starts_over_stdio() -> None:
    # The command Claude Desktop runs; no database is needed to list tools.
    import asyncio
    import sys
    from pathlib import Path

    from deployment import hubspot_only
    from mcp import Client, StdioServerParameters

    import seamjoin

    async def go() -> list[str]:
        params = StdioServerParameters(
            command=sys.executable,
            args=["-m", "seamjoin.mcp.server"],
            env={
                "SEAMJOIN_MCP_DB_URL": "postgresql://nobody@127.0.0.1:1/x",
                "SEAMJOIN_DEPLOYMENT": str(hubspot_only()),
                # the code this test session imported, not whatever the venv's editable install
                # points at
                "PYTHONPATH": str(Path(seamjoin.__file__).parents[1]),
            },
        )
        async with Client(params) as c:
            return [t.name for t in (await c.list_tools()).tools]

    assert sorted(asyncio.run(go())) == ["describe", "stale_deals"]
