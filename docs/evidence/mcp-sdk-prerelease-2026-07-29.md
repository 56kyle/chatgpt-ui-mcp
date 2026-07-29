# MCP SDK prerelease evidence: 2026-07-29

## Scope

This record captures the package audit and offline prerelease checks for the MCP
Python SDK. It does not establish live ChatGPT behavior or Codex
interoperability.

## Package audit

The project declares `mcp>=2.0,<3`, and the lock resolved `mcp==2.0.0`.

At the audit time:

- PyPI identified `2.0.0`, released on 2026-07-28, as the current stable
  release.
- The package license was MIT.
- The package required Python 3.10 or later and published a universal wheel.
- The official repository and SDK documentation were active.
- The resolved Windows and Python 3.14 environment added 30 packages.
- `pip-audit` reported no known advisories for the resolved environment.
- Project checks covered Python 3.10 through 3.14.

The package was one day into a new major release. The project therefore keeps a
`<3` upper bound and a lockfile. The advisory result applies only to the audited
versions and date.

## Offline adapter and package checks

The prerelease evidence recorded:

- An exact ten-tool catalog.
- One SDK client owned by the MCP server lifespan.
- Official in-memory protocol tests and a real `stdio` protocol test.
- 32 passing MCP tests.
- No MCP resources, prompts, or native Tasks.
- No OpenCLI or live conversation gateway.
- A passing `nox -s build-python` session.
- A passing isolated wheel installation.
- A console entry point with five commands.
- Migration SQL and `py.typed` in the wheel.

These results support dependency adoption in [ADR
0009](../decisions/0009-adopt-mcp-python-sdk-v2.md). They do not complete the
confirmation for [ADR 0006](../decisions/0006-thin-local-mcp-adapter.md) because
Codex interoperability is still unverified. That check requires explicit user
egress approval.

## Sources

- [MCP on PyPI](https://pypi.org/project/mcp/)
- [Official MCP Python SDK documentation](https://py.sdk.modelcontextprotocol.io/get-started/)