# 0008: Use persistence-capable degraded startup

## Status

Accepted

## Context and problem statement

The local SDK can provide durable state before a conversation gateway exists.
If startup requires a healthy browser dependency, callers cannot inspect or
manage that state while live prompt execution is unavailable.

Startup success and prompt-submission readiness are different conditions. The
public health contract must show that difference without claiming live
readiness.

## Decision drivers

- Preserve access to local durable state when the gateway is unavailable.
- Reject unsupported prompt work before durable mutation.
- Report component health with stable, credential-free types.
- Do not create idle worker tasks that cannot execute work.
- Keep startup and shutdown ownership in `ChatGPTUI`.
- Make the prerelease limitation visible to SDK, CLI, and MCP callers.

## Considered options

- Persistence-capable startup with explicit degraded readiness
- Fail all SDK startup when the conversation gateway is unavailable
- Start prompt workers and let each job fail after it is durable

## Decision outcome

Use persistence-capable degraded startup when no conversation gateway is
configured.

On SDK entry, `ChatGPTUI`:

1. Opens the configured SQLite store.
2. Applies explicit migrations.
3. Recovers expired leases.
4. Starts a dormant prompt runtime.
5. Publishes the SDK service facades.

Startup maps primary failures to stable public errors:

- Incompatible migration history maps to `DEPENDENCY_UNAVAILABLE` with
  `AFTER_USER_ACTION`.
- Filesystem or SQLite open failure maps to `DEPENDENCY_UNAVAILABLE` with
  `RETRY`.
- Migration execution or lease-recovery failure maps to
  `DEPENDENCY_UNAVAILABLE` with `RETRY`.
- Runtime start failure maps to `WORKER_UNAVAILABLE` with `RETRY`.
- Unexpected assembly or invariant failure maps to `INTERNAL_ERROR` with
  `RETRY`.

Startup unwinds each resource that it opened before it maps the primary failure.
Public errors contain sanitized messages. A cleanup failure cannot replace the
primary startup failure. `CancelledError` remains primary and is re-raised
without public-error mapping.

The dormant runtime creates no prompt-worker tasks. SDK exit still applies the
normal runtime-shutdown and store-close lifecycle.

Prompt creation must pass a submission-readiness check before the application
creates a job or a new managed conversation for that prompt. In degraded mode,
that check raises the controlled `DEPENDENCY_UNAVAILABLE` error. A rejected
prompt does not change durable state.

Local operations that do not require the gateway remain available. They include
managed-conversation creation and lookup, existing-job lookup, queued-job
cancellation, capability inspection, login-status inspection, and health
inspection.

Health reports these components in declaration order:

1. `PERSISTENCE`
2. `RUNTIME`
3. `CONVERSATION_GATEWAY`
4. `AUTHENTICATION`

Each component reports `HEALTHY`, `DEGRADED`, or `UNAVAILABLE`. Aggregate health
is `HEALTHY` only when every component is healthy, `UNHEALTHY` when any component
is unavailable, and `DEGRADED` otherwise. The default offline assembly reports
healthy persistence, degraded runtime, and unavailable gateway and
authentication components. This result explicitly means that live prompt
execution is not ready.

### Consequences

- Good, because durable local state remains available without a browser
  dependency.
- Good, because unsupported submissions cannot leave unusable queued work.
- Good, because the runtime does not create tasks that cannot make progress.
- Good, because health describes each missing capability instead of reducing
  readiness to process liveness.
- Bad, because a running process can be healthy enough for offline operations
  while it is not ready for live prompt work.
- Bad, because callers must inspect the relevant component or handle
  `DEPENDENCY_UNAVAILABLE`.

### Confirmation

Tests must confirm:

- Store initialization, migration, and lease recovery on startup.
- Persistence across SDK close and reopen.
- No prompt-worker tasks in dormant mode.
- Readiness rejection before durable mutation.
- Local conversation and existing-job operations in degraded mode.
- Stable component order, component statuses, aggregate health, and
  credential-free errors.
- Cleanup after partial startup failure and normal SDK exit.
- Stable startup-error mapping after resource unwind.
- Preservation of the primary failure when cleanup also fails.
- Unchanged propagation of `CancelledError`.

## Pros and cons of the options

### Persistence-capable degraded startup

- Good, because it preserves useful offline behavior.
- Bad, because startup success no longer implies submission readiness.

### Fail all SDK startup

- Good, because process state and live readiness are equivalent.
- Bad, because callers lose access to valid durable state.

### Let durable jobs fail after creation

- Good, because submission uses one path.
- Bad, because known-unexecutable work mutates durable state.

## More information

See [Operations](../design/operations.md) and [System
design](../design/system-design.md).

This decision implements the local portion of [ADR
0005](0005-local-persistence-first.md). It does not accept a conversation
gateway or establish live readiness.
