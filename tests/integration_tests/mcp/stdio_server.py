"""Test-only executable for exercising the real MCP stdio transport."""

from __future__ import annotations

import sys
from pathlib import Path

import anyio

from chatgpt_ui_mcp import ChatGPTUIConfig
from chatgpt_ui_mcp.mcp import run_stdio


def main() -> None:
    """Run the MCP adapter using an isolated test configuration."""
    state_path = Path(sys.argv[1])
    config = ChatGPTUIConfig.local(
        state_path=state_path,
        browser_profile_path=state_path.parent / "browser-profile",
    )
    anyio.run(run_stdio, config)


if __name__ == "__main__":
    main()
