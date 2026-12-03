"""Check MCP startup and documentation search without calling financial APIs."""

import argparse
import asyncio
import os
import shutil
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def check(uv_path: str) -> None:
    repo = Path(__file__).resolve().parent.parent
    entry = (
        repo
        / "tools/kis-code-assistant/node_modules/@koreainvestment/kis-code-assistant-mcp/bin/cli.js"
    )
    node = shutil.which("node")
    if not node:
        raise RuntimeError("Node.js is required")
    params = StdioServerParameters(
        command=node,
        args=[str(entry)],
        env={"UV_PATH": uv_path},
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            names = {tool.name for tool in tools.tools}
            if "search_domestic_stock_api" not in names:
                raise RuntimeError("Domestic stock documentation search is missing")
            answer = await session.call_tool(
                "search_domestic_stock_api",
                {"query": "현재가 API 문서 검색", "function_name": "inquire_price"},
            )
            text = "\n".join(part.text for part in answer.content if hasattr(part, "text"))
            if answer.isError or "inquire_price" not in text:
                raise RuntimeError("Expected API documentation was not returned")
            print(f"PASS: initialize, {len(names)} tools, documentation search")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uv-path", default=os.environ.get("UV_PATH") or shutil.which("uv"))
    args = parser.parse_args()
    if not args.uv_path:
        parser.error("Install uv or pass --uv-path")
    asyncio.run(check(str(Path(args.uv_path).resolve())))
