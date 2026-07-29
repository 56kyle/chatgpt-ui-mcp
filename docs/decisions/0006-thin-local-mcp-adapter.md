# 0006: Start with a thin local MCP adapter

## Status

Accepted

The exact tool catalog, one-client lifespan, and `stdio` behavior passed offline
contract tests. Codex 0.139.0 then discovered the catalog and called the offline
capability, login-status, and start-prompt tools. The controlled start-prompt
failure did not create a durable job.

## Context and problem statement

MCP clients need access to selected orchestration operations. The initial
deployment is local, and MCP clients differ in their support for long-running
native Tasks.

## Decision drivers

- Reuse the SDK client and application contract
- Keep the exposed tool set small and typed
- Support long-running work without depending on MCP Tasks
- Avoid an unneeded remote service in the first release
- Permit later transport evolution

## Considered options

- Thin MCP adapter over `stdio` with durable application jobs
- Remote MCP transport from the first release
- MCP-specific orchestration and native Tasks only

## Decision outcome

Choose a local `stdio` adapter that owns one configured `ChatGPTUI` client during
its lifespan. MCP tools call that SDK client. They do not assemble or invoke
application services independently.

Keep application jobs independent from native MCP Tasks. Add a Tasks mapping only
after client and protocol compatibility is verified.

The MCP SDK dependency requires a current package audit before adoption.

### Consequences

- Good, because local clients avoid a service deployment.
- Good, because the job contract works across MCP capability differences.
- Good, because MCP does not duplicate orchestration.
- Good, because SDK lifecycle and exception mapping remain authoritative.
- Bad, because remote clients are deferred.
- Bad, because MCP task and application job IDs need mapping if Tasks are added.

### Confirmation

The decision is confirmed by:

- Contract tests for the exact ten-tool catalog, schemas, annotations, effects,
  controlled errors, and operation without native MCP Tasks.
- One `ChatGPTUI` client owned by the MCP server lifespan.
- In-memory protocol tests and a real `stdio` protocol test.
- Codex 0.139.0 discovery of all ten tools.
- Codex calls to capabilities and degraded login status.
- One allowlisted Codex start-prompt call that returned the controlled
  `DEPENDENCY_UNAVAILABLE` envelope.
- A durable-job count of zero immediately before and after that call.

These checks confirm the local offline adapter. They do not confirm a live
conversation gateway, browser automation, or visible ChatGPT responses.

## Pros and cons of the options

### Thin local adapter

- Good, because it matches the first deployment.
- Bad, because it is not remotely accessible.

### Remote transport first

- Good, because it supports remote clients.
- Bad, because it adds an unrequested service and transport concerns.

### MCP-specific orchestration

- Good, because it can optimize for one protocol.
- Bad, because behavior diverges from the primary SDK.

## More information

See [Interfaces](../design/interfaces.md).

Package ownership and dependency direction are defined by
[ADR 0007](0007-package-boundaries-and-dependency-direction.md).

See [MCP SDK prerelease evidence](../evidence/mcp-sdk-prerelease-2026-07-29.md)
and the [Codex interoperability gate](../evidence/codex-mcp-interoperability-2026-07-29.md).
