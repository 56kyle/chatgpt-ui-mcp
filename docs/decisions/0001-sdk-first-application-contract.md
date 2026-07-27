# 0001: Use an SDK-first application contract

## Status

Proposed

## Context and problem statement

Python applications and MCP clients need the same prompt, conversation, job, and
result behavior. An HTTP service would add a transport boundary that the initial
local use case does not require. Implementing separate SDK and MCP workflows
would create behavior drift.

## Decision drivers

- The Python SDK is the primary requested integration.
- The first deployment is local.
- Browser and persistence details must remain replaceable.
- SDK and MCP behavior must stay consistent.
- Tests need controllable application boundaries.

## Considered options

- SDK-first application services with MCP as an adapter
- HTTP service with generated or hand-written clients
- Separate SDK and MCP implementations

## Decision outcome

Choose the SDK-first option. Define asynchronous application services and typed
public Python models. The MCP layer maps tools to those services.

Accept this ADR when the first vertical SDK contract is pinned by tests and the
MCP design can map to it without a second workflow.

### Consequences

- Good, because embedded Python use does not need an extra network hop.
- Good, because both public interfaces share orchestration and errors.
- Good, because application protocols support deterministic tests.
- Bad, because remote Python callers have no first-release transport.
- Bad, because process isolation requires a later deployment decision.

### Confirmation

SDK contract tests and MCP mapping tests must show one application-service path
for equivalent operations.

## Pros and cons of the options

### SDK-first application services

- Good, because it matches the primary use case.
- Good, because it minimizes initial infrastructure.
- Bad, because remote access is deferred.

### HTTP service

- Good, because it creates an immediate process and network boundary.
- Bad, because it adds an unrequested adapter and deployment surface.

### Separate implementations

- Good, because each interface can evolve independently.
- Bad, because orchestration, errors, and recovery can diverge.

## More information

See [Interfaces](../design/interfaces.md) and
[Architecture](../design/architecture.md).
