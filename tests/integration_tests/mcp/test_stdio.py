"""Subprocess transport tests for the MCP stdio adapter."""

from __future__ import annotations

import asyncio
import sys
from typing import TYPE_CHECKING

import anyio
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters
from mcp.client.stdio import stdio_client


if TYPE_CHECKING:
    from pathlib import Path


_STDIO_TIMEOUT_SECONDS = 10.0
_TOOL_NAMES = (
    "chatgpt_start_prompt",
    "chatgpt_ask",
    "chatgpt_create_conversation",
    "chatgpt_continue_conversation",
    "chatgpt_get_job",
    "chatgpt_get_result",
    "chatgpt_cancel_job",
    "chatgpt_login_status",
    "chatgpt_establish_session",
    "chatgpt_capabilities",
)


def test_run_stdio_preserves_protocol_pure_stdout(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        stderr_path = tmp_path / "stdio.stderr"
        parameters = StdioServerParameters(
            command=sys.executable,
            args=[
                "-m",
                "tests.integration_tests.mcp.stdio_server",
                str(tmp_path / "stdio.db"),
            ],
        )

        with anyio.fail_after(_STDIO_TIMEOUT_SECONDS), stderr_path.open("w", encoding="utf-8") as stderr:
            async with stdio_client(parameters, errlog=stderr) as streams:
                async with ClientSession(*streams) as session:
                    _ = await session.initialize()
                    tools = (await session.list_tools()).tools

        assert tuple(tool.name for tool in tools) == _TOOL_NAMES

    asyncio.run(exercise())
