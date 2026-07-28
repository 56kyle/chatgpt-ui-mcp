# 0003: Put browser automation behind a typed adapter

## Status

Accepted

## Context and problem statement

The application needs a small set of ChatGPT UI operations. Browser automation
tools expose broader, unstable command surfaces and implementation-specific
output. The source design selected OpenCLI, but that selection has not been
validated in this repository.

## Decision drivers

- Stable application behavior over a changing UI integration
- Deterministic conversation-to-tab ownership
- Testable parsing and error classification
- Prevention of caller-controlled command construction
- Ability to replace the browser integration

## Considered options

- Typed adapter protocol with OpenCLI as the first candidate
- Direct OpenCLI calls throughout application services
- Direct browser-library integration

## Decision outcome

Choose a typed `ChatGPTConversationGateway` adapter protocol. Reserve
`PromptJobWorker` for the runtime component that executes one leased application
job. Evaluate OpenCLI as the initial gateway implementation. Do not accept
OpenCLI itself until a spike verifies its session, output, login-state,
visible-response, and cancellation contracts.

Each active independent conversation receives a distinct named browser work
context. The application serializes writes within one conversation.

### Consequences

- Good, because application code does not depend on command syntax.
- Good, because fixtures can pin adapter behavior.
- Good, because OpenCLI can be replaced if its contract is insufficient.
- Bad, because the adapter requires explicit translation and fixture maintenance.
- Bad, because UI changes still require live validation.

### Confirmation

A time-bounded spike must demonstrate all required operations and produce fixture
contracts before implementation accepts the concrete adapter.

The [2026-07-28 OpenCLI spike](../evidence/opencli-spike-2026-07-28.md)
confirmed fixed invocation but stopped because no Browser Bridge profile was
connected. That evidence does not accept OpenCLI as the concrete adapter.

## Pros and cons of the options

### Typed adapter with OpenCLI candidate

- Good, because it preserves replaceability.
- Bad, because it adds a port and translation layer.

### Direct OpenCLI use

- Good, because it reduces initial code.
- Bad, because commands and raw output leak into application behavior.

### Direct browser library

- Good, because the project controls selectors and browser calls.
- Bad, because it owns more low-level browser lifecycle work.

## More information

See [Architecture](../design/architecture.md) and open question OQ-002 in
[Risks and open questions](../design/risks-and-open-questions.md).

Package ownership and dependency direction are defined by
[ADR 0007](0007-package-boundaries-and-dependency-direction.md).
