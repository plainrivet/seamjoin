"""The server starts as Claude Desktop starts it: a subprocess over stdio."""


def test_the_server_starts_over_stdio() -> None:
    # The command Claude Desktop runs; no database is needed to list tools.
    import asyncio
    import sys

    from mcp import Client, StdioServerParameters

    async def go() -> list[str]:
        params = StdioServerParameters(
            command=sys.executable,
            args=["-m", "seamjoin.mcp.server"],
            env={"SEAMJOIN_MCP_DB_URL": "postgresql://nobody@127.0.0.1:1/x"},
        )
        async with Client(params) as c:
            return [t.name for t in (await c.list_tools()).tools]

    assert asyncio.run(go()) == ["stale_deals"]
