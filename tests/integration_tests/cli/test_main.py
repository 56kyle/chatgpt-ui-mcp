"""Integration tests for installed command-line entry points."""

from __future__ import annotations

import re
import shutil
import subprocess
import sys


_COMMANDS = ("mcp", "login-status", "establish-session", "health", "capabilities")


def _help_commands(output: str) -> tuple[str, ...]:
    return tuple(re.findall(r"^[|?]\s([a-z][a-z-]*)\s{2,}", output, flags=re.MULTILINE))


def test_module_help_subprocess_lists_exact_commands() -> None:
    completed = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "chatgpt_ui_mcp", "--help"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0
    assert _help_commands(completed.stdout) == _COMMANDS


def test_console_script_help_lists_exact_commands() -> None:
    executable = shutil.which("chatgpt-ui-mcp")
    assert executable is not None
    completed = subprocess.run(  # noqa: S603
        [executable, "--help"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0
    assert _help_commands(completed.stdout) == _COMMANDS
