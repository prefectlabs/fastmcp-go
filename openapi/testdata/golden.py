# /// script
# requires-python = ">=3.10"
# dependencies = ["fastmcp==4.2.8"]
#
# [tool.uv]
# exclude-newer = "2026-12-10T00:00:00Z"
# ///
"""Python FastMCP's components for the OpenAPI documents in testdata/docs.

For each document, this writes testdata/golden/<name>.json with the
tools, resources, and resource templates that a client lists from
FastMCP.from_openapi, under two configurations: "default", with Python's
defaults, and "components", with the route maps and tags that
golden_test.go's componentsOptions sets. golden_test.go checks that the
Go provider lists the same components.

Run it from the openapi directory:

    uv run --script testdata/golden.py
"""

import asyncio
import json
import re
from pathlib import Path

import httpx2
from fastmcp import Client, FastMCP
from fastmcp.server.providers.openapi import MCPType, RouteMap

HERE = Path(__file__).parent

CONFIGS = {
    "default": {},
    "components": {
        "route_maps": [
            RouteMap(methods=["DELETE"], mcp_type=MCPType.EXCLUDE),
            RouteMap(
                methods=["GET"],
                pattern=re.compile(r"\{"),
                mcp_type=MCPType.RESOURCE_TEMPLATE,
                mcp_tags={"templated"},
            ),
            RouteMap(methods=["GET"], mcp_type=MCPType.RESOURCE),
        ],
        "tags": {"api"},
    },
}


def dump(items):
    return [item.model_dump(mode="json", by_alias=True, exclude_none=True) for item in items]


async def components(spec, options):
    client = httpx2.AsyncClient(base_url="http://api.test")
    server = FastMCP.from_openapi(spec, client=client, **options)
    async with Client(server) as c:
        return {
            "tools": dump(await c.list_tools()),
            "resources": dump(await c.list_resources()),
            "resourceTemplates": dump(await c.list_resource_templates()),
        }


async def main():
    out = HERE / "golden"
    out.mkdir(exist_ok=True)
    for path in sorted((HERE / "docs").glob("*.json")):
        spec = json.loads(path.read_text())
        golden = {name: await components(spec, opts) for name, opts in CONFIGS.items()}
        (out / path.name).write_text(json.dumps(golden, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
