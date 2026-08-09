# System design

## Implementation boundary

The current `0.0.0` prerelease implements persistence-capable degraded startup.
It opens and migrates SQLite state, recovers expired leases, publishes local SDK
services, reports component health, and can run the MCP `stdio` adapter.

No live conversation gateway is configured. The runtime starts in a dormant
state and creates no prompt-worker tasks. Prompt submission checks readiness
before it mutates durable state and returns `DEPENDENCY_UNAVAILABLE`. The
browser-facing operations in this document remain target behavior.

## Public operations

The planned public application operations are:

- `start_prompt`: Create or return an idempotent durable job.
- `ask`: Start a job and wait for completion or caller timeout.
- `get_job`: Read durable job state without inspecting the browser.
- `get_result`: Return a completed response or `RESULT_NOT_READY`.
- `cancel_job`: Record a cooperative cancellation request.
- `create_conversation`: Create a managed conversation identity.
- `continue_conversation`: Start a serialized write in that conversation.
- `login_status`: Return operational login state.
- `establish_session`: Invoke the configured authentication provider.
- `capabilities`: Report supported interface features and limits.

A caller wait timeout does not cancel the durable job.

## Job states

| State                  | Meaning                                                    | Terminal |
| ---------------------- | ---------------------------------------------------------- | -------- |
| `QUEUED`               | Durable and waiting for eligibility and capacity           | No       |
| `LEASED`               | Temporarily owned by a worker                              | No       |
| `SUBMITTING`           | Entering and submitting the prompt                         | No       |
| `SUBMISSION_UNCERTAIN` | Submission cannot yet be proved or disproved               | No       |
| `GENERATING`           | The matching assistant turn is generating                  | No       |
| `STABILIZING`          | Generation stopped and response stability is being checked | No       |
| `INPUT_REQUIRED`       | The UI requires an external user action                    | No       |
| `LOGIN_REQUIRED`       | The browser session is not authenticated                   | No       |
| `CANCEL_REQUESTED`     | Cooperative cancellation is pending                        | No       |
| `COMPLETED`            | A validated final response is available                    | Yes      |
| `FAILED`               | A confirmed failure ended the job                          | Yes      |
| `CANCELLED`            | Cancellation took effect before completion                 | Yes      |
| `EXPIRED`              | The maximum job lifetime elapsed                           | Yes      |

The transition service permits only documented transitions. Important recovery
rules include:

- An expired pre-submission lease can return to `QUEUED`.
- An interrupted submission enters `SUBMISSION_UNCERTAIN`.
- Reconciliation can move an uncertain job to `GENERATING` or back to `QUEUED`.
- A changing response returns from `STABILIZING` to `GENERATING`.
- Completion can win a race with a cancellation request.
- `INPUT_REQUIRED` and `LOGIN_REQUIRED` can return to `QUEUED` after resolution.

## Completion detection

The detector marks a response complete only when:

1. The expected assistant turn exists.
2. The visible generation control is inactive.
3. No visible error state is active.
4. No required-input control is active.
5. The response fingerprint remains unchanged for the stabilization interval.
6. The assistant turn remains associated with the expected user turn.

At least two matching observations, separated by the configured stabilization
interval, are expected. Any response change resets stabilization.

## Idempotency and reconciliation

An idempotency key is unique within one orchestrator namespace. Repeating a key
with matching command content returns the original job. Reusing it with different
content returns `IDEMPOTENCY_CONFLICT`.

Reconciliation begins after an ambiguous adapter result, a disconnect after the
submit action, a worker exit during submission, or recovery of a job left in
`SUBMITTING`.

Prompt matching uses both position and a normalized fingerprint. Normalization
can standardize line endings and insignificant UI whitespace, but it must not
change prompt words. Only a proven `PROMPT_NOT_FOUND` result permits resubmission.

## Orchestration and application types

Use distinct immutable identifier types for jobs, conversations, executions,
leases, and correlations. Do not pass interchangeable plain strings through
application services.

The `orchestration` package owns these identifiers, lifecycle states, legal
transitions, completion policy, reconciliation policy, and the semantic exception
hierarchy in `exceptions.py`. Application use cases ask orchestration code to
validate changes. No other package assigns job or conversation states directly.

The initial application ports are:

- `OrchestrationStore`
- `ChatGPTConversationGateway`
- `AuthenticationProvider`
- `Clock`
- `IdentifierFactory`

`OrchestrationStore` exposes atomic use-case operations rather than table-shaped
repositories. Concrete persistence code can use repositories and a unit of work
internally.

Public job models omit full prompt and response content by default. A result model
contains the response. Internal records can also hold content fingerprints,
turn ordinals, observation evidence, and the provider conversation URL.

## Scheduling and leases

Pure application policy determines eligibility, ordering, and capacity inputs.
Runtime code owns wake channels, semaphores, task supervision, and polling. The
durable store remains the source of truth, so a lost wake signal cannot lose a
job.

Selecting a job and claiming its lease is one atomic persistence operation. A
lease records its job, worker, acquisition, expiry, and heartbeat times.
`PromptJobWorker` renews the lease while observing generation.
Oldest-eligible-job ordering is the initial fairness policy. Any later priority
scheme must address starvation.

## Conversation gateway

The `PromptJobWorker` invokes a configured `ChatGPTConversationGateway` through
a typed process boundary. Caller input cannot select the executable or append
command arguments.

The conversation gateway operations cover:

- New conversation creation
- Prompt submission
- Visible conversation reading
- Opening a managed conversation
- Stopping active generation
- Closing an owned session

Opening a managed conversation returns a private session handle. The worker uses
that handle for prompt, observation, cancellation, and close operations. This
ownership prevents cleanup from an old lease from closing a replacement session.

The `AuthenticationProvider` owns login-state inspection and session
establishment. The conversation gateway does not own login or credential
handling.

OpenCLI remains one gateway candidate. The 2026-07-28 spike did not establish
its command, output, profile, or browser-lifecycle contracts. Do not treat
OpenCLI as the configured gateway until later evidence supports an accepted
decision.

Before live gateway implementation, an accepted contract must define typed
success observations and failure outcomes for each operation. It must also
define timeout, malformed-output, unavailable-dependency, and changed-UI
behavior.

Unexpected adapter output must map to a stable dependency or UI-contract error.
Public errors must not include raw process output by default. These typed
failure contracts remain prerequisite future scope.

## Persistence

The proposed local schema contains:

- **jobs:** state, command hash, prompt, deadline, active execution, result,
  public error, timestamps, and optimistic version.
- **conversations:** provider URL, lifecycle state, write-lock owner, timestamps,
  and optimistic version.
- **executions:** attempt, worker, browser-session alias, heartbeat, timing, and
  outcome.
- **results:** response, fingerprint, size, finish reason, and completion time.
- **idempotency records and leases:** durable duplicate-prevention and ownership.

The application persistence boundary performs create-or-return idempotency,
versioned transitions, lease claiming and renewal, completion storage, and
conversation ownership atomically where each use case requires it. Application
code does not coordinate database transactions across independent repositories.

SQLite is the proposed first store. PostgreSQL becomes relevant when multiple
processes share leases or when a remote service requires it. Schema migrations
must be explicit; Alembic is a candidate, not an adopted dependency.

## Configuration and logs

`ChatGPTUI(config)` validates public configuration before it assembles the local
application and runtime. It converts public values into adapter-specific settings
for persistence, the conversation gateway, browser profile, concurrency,
timeouts, leases, and logging. Adapters do not depend on the public SDK
configuration representation.

Structured events use stable names such as `job.created`, `job.leased`,
`job.state_changed`, `job.completed`, `worker.heartbeat`,
`browser.login_required`, and `browser.contract_changed`.

Events include correlation and opaque object identifiers. They do not include
credential values. Prompt and response logging is a separate product decision
and is not enabled by this design.

## Public error categories

The public contract includes:

`INVALID_REQUEST`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`, `RESULT_NOT_READY`,
`CONVERSATION_BUSY`, `LOGIN_REQUIRED`, `INPUT_REQUIRED`,
`SUBMISSION_UNCERTAIN`, `GENERATION_TIMEOUT`, `UI_CONTRACT_CHANGED`,
`WORKER_UNAVAILABLE`, `DEPENDENCY_UNAVAILABLE`, and `INTERNAL_ERROR`.

Each public error carries a stable code, controlled message, retry
classification, correlation identifier, and any relevant opaque object ID.
