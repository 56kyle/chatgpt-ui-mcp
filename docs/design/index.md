# Design baseline

This section defines the implemented offline slice and the planned live
architecture for `chatgpt-ui-mcp`. The package remains at version `0.0.0` with
the planning classifier.

The implemented offline slice opens and migrates SQLite state, recovers expired
leases, supports local durable reads and selected mutations, reports component
health, and can expose the SDK through a local MCP `stdio` server. With no
conversation gateway configured, the prompt runtime is dormant and new prompt
work fails before durable mutation.

The live conversation gateway, OpenCLI integration, browser authentication, and
visible response extraction are not implemented or accepted. Codex
interoperability is verified only for the offline `stdio` contract. Unless a
page identifies behavior as implemented, it describes a target design.

The design has one primary goal: provide a typed Python interface that submits
prompts through the visible ChatGPT website and returns the corresponding visible
responses. A narrow MCP adapter exposes the same application behavior to MCP
clients.

```{toctree}
---
maxdepth: 2
---

product
requirements
architecture
system-design
interfaces
credential-isolation
operations
validation
roadmap
risks-and-open-questions
../decisions/index
```

## Reading paths

For product and architecture review, read:

1. [Product definition](product.md)
2. [Requirements](requirements.md)
3. [Architecture](architecture.md)
4. [Risks and open questions](risks-and-open-questions.md)

For implementation, read:

1. [System design](system-design.md)
2. [SDK and MCP interfaces](interfaces.md)
3. [Validation plan](validation.md)
4. [Implementation roadmap](roadmap.md)

For authentication and operation, read:

1. [Credential isolation](credential-isolation.md)
2. [Operations](operations.md)
3. [Validation plan](validation.md)

## Status and authority

The requirements document is the product-behavior baseline. Proposed architectural
choices remain open until an architecture decision record is accepted. If an ADR
and a design page disagree, the accepted ADR controls and the design page must be
updated in the same change.

[ADR 0008](../decisions/0008-persistence-capable-degraded-startup.md) defines
the implemented offline startup and readiness boundary. [ADR
0009](../decisions/0009-adopt-mcp-python-sdk-v2.md) records the MCP SDK package
adoption. [ADR 0006](../decisions/0006-thin-local-mcp-adapter.md) accepts the
local MCP adapter after catalog, lifespan, `stdio`, and Codex interoperability
evidence passed.

The source design package was prepared on July 27, 2026 and adapted to this
repository on the same date. Verify UI behavior and dependency capabilities
against current primary sources before implementation.
