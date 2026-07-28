# 0007: Define package boundaries and dependency direction

## Status

Accepted

## Context and problem statement

The project needs package boundaries before its first behavior-bearing Python
implementation. The design must keep orchestration rules independent from I/O,
give the SDK one coherent lifecycle, and prevent the MCP adapter from creating a
second application path.

The initial proposal used a `domain` package, a separate public `contracts`
package, and a runtime composition root. Review found three problems:

- `domain` did not describe the package's specific responsibility.
- A separate `contracts` package would duplicate representations before a real
  distinction exists.
- A runtime composition root conflicts with the documented
  `async with ChatGPTUI(config)` lifecycle.

The design must also distinguish the runtime job executor from the browser-facing
port and keep persistence operations atomic at the application boundary.

## Decision drivers

- Names must communicate ownership and behavior.
- Orchestration rules must remain pure and independently testable.
- Public types must not be duplicated without a distinct representation.
- `ChatGPTUI(config)` must own a complete local lifecycle.
- MCP and Python callers must use one orchestration path.
- State changes, idempotency, leases, results, and conversation ownership require
  explicit atomic operations.
- Packages must appear only when they own implemented behavior.
- The package must remain compatible with the repository's supported Python
  versions and strict type checks.

## Considered options

- `orchestration`, `application`, SDK-owned assembly, adapters, runtime machinery,
  and MCP over the SDK
- `domain`, separate public contracts, and an independent runtime composition root
- A flat package with SDK, persistence, browser, and scheduling code together
- Separate SDK and MCP composition paths over application services

## Decision outcome

Use these target responsibilities:

```text
orchestration
      ^
 application <--- adapters
      ^
     sdk ------> runtime
      ^
     mcp
```

### `orchestration`

Own pure durable-orchestration semantics:

- Opaque identifiers
- Job and conversation states
- Legal transitions and invariants
- Completion policy
- Reconciliation policy
- The semantic exception hierarchy in `exceptions.py`

The package does not import persistence, browser, MCP, process, logging,
configuration, or runtime modules.

### `application`

Own use cases and the ports they require. Application code asks
`orchestration` code to validate transitions and invariants. It never assigns job
states directly.

Persistence ports expose atomic, use-case-shaped operations, including:

- Create or return an idempotent job
- Transition a job with optimistic version checking
- Claim the next eligible job and its lease atomically
- Renew or release a lease
- Store completion
- Acquire or release conversation write ownership

These operations can use repositories internally. Application services do not
coordinate table-shaped repositories or database transactions.

### `adapters`

Implement application ports for persistence, browser interaction,
authentication, and telemetry. Adapters return typed observations and operational
outcomes. They do not decide state transitions or construct SDK exceptions.

Name the narrow browser port `ChatGPTConversationGateway`. Name the runtime
component that executes a leased job `PromptJobWorker`.

### `runtime`

Own asynchronous machinery such as task supervision, wake channels, semaphores,
worker pools, polling, and shutdown coordination. Runtime code uses application
use cases and ports. It does not import the SDK or MCP packages.

### `sdk`

Own the public `ChatGPTUI` facade and its service groups. `ChatGPTUI(config)`
validates public configuration, constructs adapter-specific settings, assembles
the local application and runtime, and owns their lifecycle.

Adapters receive validated settings for their own contracts. They do not depend
on the public SDK configuration representation.

### `mcp`

Own one configured `ChatGPTUI` client during its lifespan. MCP tools call that
SDK client and map SDK contracts to MCP schemas. MCP does not call application
services directly and does not define a second orchestration workflow.

### Public types

Do not create a separate `contracts` package initially. Keep identifiers, states,
semantic exceptions, and other genuine orchestration concepts in
`orchestration`. Deliberately re-export accepted public types from the package
root.

Add SDK-specific data-transfer models and explicit mappers only when a public
representation must differ from the orchestration concept.

### Incremental package creation

The dependency diagram is a target architecture, not scaffolding to create
upfront. Add a package or module only with its first owned behavior.

The first implementation phase is:

```text
src/chatgpt_ui_mcp/
|-- __init__.py
|-- __main__.py
|-- py.typed
`-- orchestration/
    |-- __init__.py
    |-- identifiers.py
    |-- jobs.py
    |-- conversations.py
    `-- exceptions.py

tests/unit_tests/orchestration/
|-- test_identifiers.py
|-- test_jobs.py
`-- test_conversations.py
```

Do not add `application`, `sdk`, `adapters`, `runtime`, or `mcp` packages until
the implementation reaches behavior owned by each package.

### Consequences

- Good, because package names state concrete ownership.
- Good, because orchestration rules remain independent from I/O.
- Good, because the SDK and MCP adapter cannot drift into separate workflows.
- Good, because the public local lifecycle has one owner.
- Good, because atomic persistence operations make races and failure contracts
  explicit.
- Good, because incremental package creation avoids empty architecture.
- Bad, because the SDK depends on concrete local assembly for the first
  deployment.
- Bad, because a later remote SDK will require a new construction path.
- Bad, because use-case-shaped persistence ports require careful transaction and
  concurrency design.

### Confirmation

Confirm this decision through:

- Import-boundary tests or static dependency checks
- Unit tests for transitions and invariants without infrastructure
- Atomic persistence tests for idempotency, leases, completion, and conversation
  ownership
- SDK lifecycle tests that prove startup and shutdown ownership
- MCP tests that use one SDK client and no independent application assembly
- Basedpyright checks across the repository's supported Python versions

## Pros and cons of the options

### Specific packages with SDK-owned local assembly

- Good, because each package has one named responsibility.
- Good, because it matches the documented SDK context manager.
- Good, because MCP reuses the complete public integration.
- Bad, because the SDK becomes the local assembly owner.

### Domain, contracts, and an independent composition root

- Good, because it resembles a conventional layered architecture.
- Bad, because `domain` is vague for this project.
- Bad, because contracts duplicate concepts before representations diverge.
- Bad, because composition ownership conflicts with the SDK lifecycle.

### Flat package

- Good, because the earliest implementation has few files.
- Bad, because state policy, I/O, and lifecycle ownership become difficult to
  enforce as behavior grows.

### Separate SDK and MCP composition

- Good, because each entry point can assemble only what it uses.
- Bad, because lifecycle, exception mapping, and orchestration behavior can
  diverge.

## More information

This decision refines:

- [0001: Use an SDK-first application contract](0001-sdk-first-application-contract.md)
- [0003: Put browser automation behind a typed adapter](0003-browser-adapter-boundary.md)
- [0006: Start with a thin local MCP adapter](0006-thin-local-mcp-adapter.md)

See [Architecture](../design/architecture.md),
[System design](../design/system-design.md), and
[Interfaces](../design/interfaces.md).
