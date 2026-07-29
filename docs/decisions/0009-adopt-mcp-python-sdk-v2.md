# 0009: Adopt MCP Python SDK v2

## Status

Accepted

## Context and problem statement

The local MCP adapter needs protocol types, server lifecycle support, and
`stdio` transport support. The project has no earlier MCP implementation to
migrate.

MCP Python SDK v2 was the current official stable major version at the audit
time, but version `2.0.0` was only one day old. Adoption must use the official
package while limiting exposure to a future incompatible major version.

## Decision drivers

- Use the current official MCP Python implementation.
- Support the project's Python 3.10 through 3.14 matrix.
- Avoid immediate MCP v1 migration debt.
- Keep the dependency range below the next incompatible major version.
- Confirm license, advisories, dependency footprint, and build compatibility.
- Separate package adoption from MCP architecture and client-interoperability
  acceptance.

## Considered options

- Adopt plain `mcp>=2.0,<3`
- Adopt MCP Python SDK v1
- Implement the protocol and `stdio` transport directly
- Defer the dependency until live gateway work

## Decision outcome

Adopt the official package as `mcp>=2.0,<3`. The prerelease lock resolves
`mcp==2.0.0`.

The audit recorded these facts:

- PyPI listed `2.0.0`, released on 2026-07-28, as the current stable release.
- The package uses the MIT license and publishes a universal wheel.
- Package metadata requires Python 3.10 or later.
- The project verified its supported Python 3.10 through 3.14 range.
- The resolved Windows and Python 3.14 audit environment added 30 packages.
- `pip-audit` reported no known advisories in that resolved environment.
- The official repository and documentation were active at the audit time.
- The project had no existing MCP implementation, so adopting v2 avoids an
  immediate v1-to-v2 migration.

The one-day-old major version is a maturity risk. Keep the upper bound at `<3`,
retain the lockfile, review lock changes, and rerun protocol, package, and
advisory checks before an upgrade. A clean advisory result is time-bound
evidence, not a guarantee that the dependency has no vulnerabilities.

This dependency decision did not by itself accept [ADR
0006](0006-thin-local-mcp-adapter.md). ADR 0006 was accepted later, after its
exact catalog, one-client lifespan, `stdio` behavior, and Codex interoperability
were verified together.

### Consequences

- Good, because the adapter uses the official protocol implementation.
- Good, because the selected major supports the project Python range.
- Good, because the project does not take on known v1 migration work.
- Good, because the upper bound prevents an automatic incompatible-major
  upgrade.
- Bad, because the new major has little field history.
- Bad, because the resolved dependency footprint is material for a local
  adapter.
- Bad, because package adoption does not prove client interoperability.

### Confirmation

Confirm adoption through:

- Lockfile resolution and frozen installation.
- The supported Python test matrix.
- An advisory scan of the resolved environment.
- MCP in-memory and real-`stdio` protocol tests.
- An isolated wheel installation and console-entry-point check.
- Review of the wheel contents for `py.typed` and migration SQL.

## Pros and cons of the options

### MCP Python SDK v2

- Good, because it is the current official major version.
- Bad, because version `2.0.0` has limited maturity evidence.

### MCP Python SDK v1

- Good, because it has more release history.
- Bad, because the project would adopt known migration debt before release.

### Direct protocol implementation

- Good, because it can reduce third-party dependencies.
- Bad, because the project would own protocol and transport correctness.

### Defer adoption

- Good, because it avoids the current maturity risk.
- Bad, because the implemented local adapter cannot use official protocol
  support.

## More information

- [MCP on PyPI](https://pypi.org/project/mcp/)
- [Official MCP Python SDK documentation](https://py.sdk.modelcontextprotocol.io/get-started/)
- [MCP SDK prerelease evidence](../evidence/mcp-sdk-prerelease-2026-07-29.md)