# Design baseline

This section defines the planned behavior and architecture for `chatgpt-ui-mcp`.
The repository is still in the planning stage. Unless a document explicitly says
otherwise, these pages describe a target design, not implemented behavior.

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

The source design package was prepared on July 27, 2026 and adapted to this
repository on the same date. Verify UI behavior and dependency capabilities
against current primary sources before implementation.
