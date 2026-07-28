# Validation plan

## Test levels

| Level                         | Scope                                                               | External dependencies           |
| ----------------------------- | ------------------------------------------------------------------- | ------------------------------- |
| Unit                          | Orchestration states, transitions, policies, and isolated use cases | None                            |
| Application                   | Orchestrator, scheduler, reconciliation                             | Fakes                           |
| Persistence                   | Repository, locking, and migrations                                 | Test database                   |
| SDK contract                  | Public methods, models, exceptions, assembly, and lifecycle         | Injected ports or local runtime |
| MCP contract                  | Tool catalog, schemas, and SDK mapping                              | Local MCP server and SDK client |
| Conversation-gateway contract | Gateway output and exception mapping                                | Recorded fixtures               |
| Integration                   | Complete flow with a fake gateway                                   | Local database                  |
| Live UI                       | Visible prompt and response flow                                    | Browser, adapter, ChatGPT       |

Use synthetic prompts, responses, identifiers, and credential markers. Tests must
not place a real credential in fixtures or assertions.

## Contract tests

SDK tests pin public imports, signatures, typed validation, error codes, wait
timeout behavior, and the absence of credential-bearing fields.

MCP tests pin the documented tool catalog, input and output schemas, declared
effects, public error mapping, durable-job behavior after disconnect, operation
without native MCP Tasks, and credential isolation.

Conversation-gateway fixtures cover authenticated idle, login required, new
conversation, submitted prompt, generating and completed response, interrupted
response, input required, dependency failure, and unknown UI structure.

Contract describes the behavior a test pins; it does not require a fourth test
directory. Place isolated SDK contracts under `unit_tests`, and place
persistence, runtime, MCP, and gateway contracts under `integration_tests` when
they use real boundaries. Preserve `acceptance_tests` for explicit end-to-end
acceptance work.

## Functional acceptance

| ID      | Scenario                              | Expected result                                          |
| ------- | ------------------------------------- | -------------------------------------------------------- |
| FAT-001 | Submit a prompt to a new conversation | A completed job contains the matching visible response   |
| FAT-002 | Use SDK `ask`                         | The call returns `PromptResult`                          |
| FAT-003 | Start and poll                        | Durable status remains available through completion      |
| FAT-004 | Continue a conversation               | The response follows the expected turn                   |
| FAT-005 | Inspect and establish login state     | State becomes authenticated without returned credentials |
| FAT-006 | Run two independent prompts           | Both complete without crossover                          |
| FAT-007 | Start two writes in one conversation  | Submission order is serialized                           |
| FAT-008 | Cancel queued and active jobs         | Each reaches a permitted terminal state                  |
| FAT-009 | Repeat a matching idempotency key     | The original job is returned                             |
| FAT-010 | Reuse a key with different content    | `IDEMPOTENCY_CONFLICT` is returned                       |
| FAT-011 | Interrupt after submit                | Reconciliation occurs before any retry                   |
| FAT-012 | Invoke each MCP tool                  | Each result matches its documented schema                |

## Reliability and concurrency

Verify:

- A pre-submission `PromptJobWorker` exit returns the job to the queue after lease expiry.
- A post-submit worker exit enters reconciliation.
- A browser disconnect preserves last known durable state.
- Changing response text resets stabilization.
- An invalid transition is rejected.
- Two concurrent workers cannot claim the same job and lease.
- One failed browser session does not corrupt another conversation.
- Reconciliation resumes observation when it finds the prompt.
- Only a proven missing prompt permits resubmission.
- A caller wait timeout does not cancel the job.

Use a deterministic clock for lease, deadline, stabilization, and timeout tests.

## Credential-isolation validation

Place a synthetic marker in each fake credential-bearing source. Assert that it
does not appear in SDK or MCP models, errors, progress, or normal logs. Assert that
MCP tool discovery contains no credential-reading operation and authentication
provider models have no credential fields.

## Performance targets

Before release, establish evidence for:

- Local job-status reads at a useful interactive latency.
- Two concurrent conversations without crossover or deadlock.
- Ordered writes within one conversation.
- Healthy lease renewal.

The source design suggested a 500 ms p95 local status-read target. Treat that
number as provisional until a measured product need confirms it. ChatGPT response
latency is outside local performance targets.

## Repository and live validation

Verify `uv sync --frozen`, the full supported Python matrix, project gates, locked
dependencies, startup and shutdown, login recovery, and worker recovery.

The live test record includes opaque job IDs, states, timestamps, and tested
dependency versions. It covers a new conversation, a follow-up, two parallel
conversations, cancellation, caller wait timeout, and interrupted-submission
reconciliation. It excludes credential values.

The first OpenCLI spike is recorded in
[OpenCLI spike record: 2026-07-28](../evidence/opencli-spike-2026-07-28.md).
It stopped at the missing Browser Bridge and dedicated-profile prerequisites.
No concrete gateway adapter is accepted from that evidence.

The first release is accepted when all applicable functional, reliability, SDK,
MCP, isolation, parallel-routing, reconciliation, live-UI, and repository gates
pass.
