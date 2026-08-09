# Architecture

## Summary

The accepted architecture is an SDK-first modular monolith. `ChatGPTUI(config)`
assembles and owns the local application, adapters, and asynchronous runtime. The
MCP server owns one SDK client during its lifespan and maps tools to that client.
It does not create another application path.

A narrow conversation gateway controls visible ChatGPT UI operations in an
authenticated browser profile. Application use cases create durable jobs and
coordinate state through atomic persistence ports.

```text
orchestration
      ^
 application <--- adapters
      ^
     sdk ------> runtime
      ^
     mcp
```

[ADR 0007](../decisions/0007-package-boundaries-and-dependency-direction.md)
defines package ownership and dependency direction.

## Principles

### SDK-owned local lifecycle

The asynchronous Python SDK is the primary application contract. Its
`ChatGPTUI(config)` context manager validates configuration, constructs
adapter-specific settings, assembles the local runtime, and owns startup and
shutdown.

MCP owns one configured SDK client. MCP tools do not call application services or
assemble infrastructure independently.

### Durable asynchronous work

Each prompt submission creates a durable application job. A blocking `ask`
operation is a convenience wrapper around job creation and waiting.

### Pure orchestration rules

The `orchestration` package owns identifiers, states, legal transitions,
invariants, completion policy, reconciliation policy, and semantic exceptions.
It has no browser, persistence, MCP, process, logging, configuration, or runtime
dependencies.

### Application-owned ports

The `application` package owns use cases and the ports they require. Adapters
implement those ports. Persistence ports describe atomic use-case operations
instead of exposing table-shaped repositories and transaction coordination.

### Explicit browser boundary

Only a `ChatGPTConversationGateway` implementation performs visible ChatGPT UI
operations. The gateway returns typed observations and operational outcomes. It
does not decide job transitions, persist state, schedule work, or construct SDK
exceptions.

The gateway returns a private handle for each opened browser session. Runtime
code performs later operations and cleanup through that exact handle, including
when an operation outlives its original worker call.

### Conversation isolation

Each active independent conversation has one named browser work context and tab.
One conversation permits at most one active prompt submission.

### Submission uncertainty

An ambiguous submit result is not a failed attempt that can be retried
immediately. The application first reconciles the browser conversation.

### Incremental structure

The package diagram is a target architecture, not scaffolding. Add a package or
module only when its first owned behavior is implemented.

## Package responsibilities

| Package         | Responsibility                                                                       | Must not own                                      |
| --------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------- |
| `orchestration` | Pure durable state, transitions, policies, and semantic exceptions                   | I/O, configuration, logging, or lifecycle         |
| `application`   | Use cases and required ports                                                         | Concrete dependencies or direct state assignment  |
| `adapters`      | Persistence, browser, authentication, and telemetry implementations                  | Scheduling policy or public SDK behavior          |
| `runtime`       | Task supervision, wake channels, semaphores, worker pools, and shutdown coordination | SDK or MCP imports                                |
| `sdk`           | Public facade, service groups, local assembly, and lifecycle                         | MCP protocol mapping                              |
| `mcp`           | MCP schemas and tool-to-SDK mapping                                                  | Independent application assembly or orchestration |

The package root deliberately re-exports only supported SDK and orchestration
types. Do not create a separate `contracts` package until a public representation
must differ from the underlying orchestration concept.

## Target package shape

```text
chatgpt_ui_mcp/
|-- __init__.py
|-- __main__.py
|-- py.typed
|-- orchestration/
|-- application/
|-- adapters/
|-- runtime/
|-- sdk/
`-- mcp/
```

The first implementation increment creates only `orchestration/`. Later roadmap
phases add the other packages with their first behavior.

## State and transaction ownership

The `orchestration` package validates every state transition. Application use
cases request a transition and persist its result. SDK methods, MCP tools,
runtime loops, gateways, and repositories never assign job states directly.

Application-facing persistence ports expose atomic operations for:

- Creating or returning an idempotent job
- Transitioning with optimistic version checking
- Claiming the next eligible job and its lease
- Renewing or releasing a lease
- Storing completion
- Acquiring or releasing conversation write ownership

Eligibility and ordering policy can remain pure. Job selection and lease claiming
must be one persistence operation so concurrent workers cannot claim the same
job.

## Main components

| Component                    | Responsibility                                       | Boundary                                          |
| ---------------------------- | ---------------------------------------------------- | ------------------------------------------------- |
| `ChatGPTUI`                  | Provides the public SDK and owns the local lifecycle | Does not expose adapter or persistence types      |
| MCP server                   | Maps narrow tools to one SDK client                  | Does not invoke application services directly     |
| Application services         | Coordinate use cases through ports                   | Do not assign states or import concrete adapters  |
| Scheduler policy             | Computes eligibility, ordering, and capacity inputs  | Does not own task supervision                     |
| `PromptJobWorker`            | Executes one leased application job                  | Does not implement raw browser control            |
| `ChatGPTConversationGateway` | Performs typed visible UI operations                 | Does not schedule, persist, or decide transitions |
| Persistence adapter          | Applies atomic durable operations                    | Does not invent legal transitions                 |
| Authentication provider      | Establishes and reports session state                | Returns state, not credentials                    |

## Main flows

### Prompt flow

1. The caller starts a prompt through the SDK with an idempotency key.
2. The application creates or returns the matching durable job atomically.
3. The scheduler asks persistence to claim the next eligible job and lease.
4. A `PromptJobWorker` invokes the conversation gateway.
5. The gateway opens or binds the conversation and submits the prompt.
6. The worker passes observations to orchestration completion policy.
7. The application persists each legal transition and the completed result.
8. The caller waits for or retrieves the result through the SDK.

### Login-required flow

1. The gateway reports a login-required observation.
2. The application records the corresponding legal job state.
3. The configured authentication provider establishes the browser session.
4. The provider returns login state.
5. The scheduler makes affected jobs eligible after authentication succeeds.

### Uncertain-submission flow

1. The gateway returns an ambiguous submission outcome.
2. The application records `SUBMISSION_UNCERTAIN` through orchestration policy.
3. Reconciliation opens the managed conversation through the gateway.
4. It searches for the expected user turn by position and normalized fingerprint.
5. If the turn exists, the worker resumes response observation.
6. If the turn is proven absent, the job can return to the queue.
7. If the result remains ambiguous, the job requires operator or caller input.

## Concurrency

The scheduler applies:

1. A configurable account-level capacity limit.
2. Durable per-conversation write ownership.
3. Atomic job and lease claiming at the persistence boundary.

The original design suggested two account slots. This value remains an open
configuration decision until live validation establishes a suitable default.

## Deployment evolution

The first deployment is one local Python application with SQLite, asynchronous
runtime tasks, a local conversation gateway, and optionally an MCP `stdio`
server.

Separate worker processes, PostgreSQL, and remote MCP transport are later
deployment choices. They require new use cases and accepted ADRs.
