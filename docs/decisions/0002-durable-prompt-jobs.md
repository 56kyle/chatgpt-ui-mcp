# 0002: Represent prompt work as durable jobs

## Status

Proposed

## Context and problem statement

Visible ChatGPT responses can take longer than one caller wait. Browser and
process failures can occur before or after submission, and the system must not
confuse a caller timeout with job failure.

## Decision drivers

- Long and unpredictable response time
- Explicit recovery after interruption
- Idempotency and duplicate prevention
- Polling and cancellation across SDK and MCP clients
- Observable state transitions

## Considered options

- Durable jobs with explicit states and leases
- In-memory asynchronous tasks
- One synchronous request per prompt

## Decision outcome

Choose durable jobs with validated state transitions, idempotency records, worker
leases, and separately stored results. A wait operation observes job state and
does not own the work.

Accept this ADR when transition, timeout, idempotency, and reconciliation tests
pin the model.

### Consequences

- Good, because caller disconnect and timeout do not lose work.
- Good, because uncertain submission can be represented and reconciled.
- Good, because SDK and MCP can share status and result operations.
- Bad, because persistence and migrations are required early.
- Bad, because cancellation is cooperative rather than immediate.

### Confirmation

Tests must prove valid transitions, rejected invalid transitions, restart-safe
idempotency, lease recovery, and no automatic retry from uncertain submission.

## Pros and cons of the options

### Durable jobs

- Good, because recovery state survives process failure.
- Bad, because it adds schema and lifecycle complexity.

### In-memory tasks

- Good, because the first prototype is smaller.
- Bad, because process failure loses ownership and idempotency evidence.

### Synchronous requests

- Good, because the caller contract is simple.
- Bad, because it cannot distinguish caller timeout from work failure reliably.

## More information

See [System design](../design/system-design.md) and
[Validation](../design/validation.md).
