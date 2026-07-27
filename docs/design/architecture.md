# Architecture

## Summary

The proposed architecture is SDK-first. The Python SDK and MCP adapter call the
same application services. Application services create durable jobs and schedule
browser work. A browser adapter controls independent ChatGPT tabs in an
authenticated browser profile.

```text
Python application --> Python SDK -------\
                                          > Application services --> Durable store
MCP client ---------> MCP adapter --------/          |
                                                     v
                                             Worker scheduler
                                                     |
                                                     v
Authentication provider --> Browser profile <-- Browser adapter --> ChatGPT UI
```

## Principles

### SDK-first contract

The asynchronous Python SDK is the primary application contract. MCP maps tools
to that contract and does not own orchestration behavior.

### Durable asynchronous work

Each prompt submission creates a durable application job. A blocking `ask`
operation is a convenience wrapper around job creation and waiting.

### Explicit browser boundary

Only a browser-adapter implementation performs browser operations. Public callers
work with prompt, job, conversation, login-state, capability, and result models.

### Conversation isolation

Each active independent conversation has one named browser work context and tab.
One conversation permits at most one active prompt submission.

### Submission uncertainty

An ambiguous submit result is not a failed attempt that can be retried
immediately. The system first reconciles the browser conversation.

### Replaceable infrastructure

Application protocols isolate domain and use-case code from the browser adapter,
database, MCP transport, clock, identifier generator, and process model.

## Layers

- **Interface:** Public SDK, MCP adapter, and optional operator commands.
- **Application:** Prompt, conversation, job, scheduling, cancellation, and
  reconciliation use cases.
- **Domain:** Identifiers, states, transitions, commands, results, and errors.
- **Infrastructure:** Persistence, browser adapter, subprocess execution,
  logging, clocks, identifiers, and process lifecycle.

The domain layer must not import MCP, database, browser, or process APIs.

## Components and boundaries

| Component | Responsibility | Boundary |
|---|---|---|
| Python SDK | Typed operations for Python callers | Does not expose infrastructure types |
| MCP adapter | Maps narrow MCP tools to application services | Does not implement a second workflow |
| Orchestrator | Creates jobs and coordinates state | Does not receive credential values |
| Scheduler | Applies account and conversation limits | Does not mix conversation ownership |
| Repositories | Store jobs, conversations, results, and leases | Do not store browser credentials |
| Worker manager | Leases and supervises browser work | Reconciles uncertain submissions |
| Browser worker | Maps typed work orders to visible UI actions | Does not return credential values |
| Authentication provider | Establishes and reports session state | Returns state, not credentials |

## Main flows

### Prompt flow

1. The caller starts a prompt with an idempotency key.
2. The orchestrator creates or returns the matching durable job.
3. The scheduler leases an eligible job after it acquires account and
   conversation capacity.
4. The worker opens or binds the conversation and submits the prompt.
5. The worker identifies the matching assistant turn and observes it.
6. After generation stops and text stabilizes, the worker stores the result.
7. The caller waits for or retrieves the result.

### Login-required flow

1. The worker reports `LOGIN_REQUIRED`.
2. The configured authentication provider establishes the browser session.
3. The provider returns login state.
4. The scheduler makes affected jobs eligible after authentication succeeds.

### Uncertain-submission flow

1. The worker records `SUBMISSION_UNCERTAIN`.
2. Reconciliation opens the managed conversation.
3. It searches for the expected user turn by position and normalized fingerprint.
4. If the turn exists, the worker resumes response observation.
5. If the turn is proven absent, the job can return to the queue.
6. If the result remains ambiguous, the job requires operator or caller input.

## Concurrency

The scheduler applies:

1. A configurable account-level semaphore for simultaneous generations.
2. A durable per-conversation write lock.

The original design suggested two account slots. This value remains an open
configuration decision until live validation establishes a suitable default.

## Deployment evolution

The first deployment is one local Python application with SQLite, asynchronous
worker tasks, a local browser adapter, and optionally an MCP `stdio` server.

Separate worker processes, PostgreSQL, and remote MCP transport are later
deployment choices. They require new use cases and accepted ADRs.
