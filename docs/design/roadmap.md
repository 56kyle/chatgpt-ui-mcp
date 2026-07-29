# Implementation roadmap

Build vertical increments through the Python SDK. Add each target package only
with its first owned behavior. Add the MCP adapter after the SDK job contract is
stable.

## Current prerelease position

The repository contains an implemented offline slice across the durable SDK,
system-status, and MCP phases. This slice is not a live vertical increment:

- SQLite startup, migrations, lease recovery, and local durable operations are
  implemented.
- Degraded submission readiness, a dormant runtime, and component health are
  implemented.
- A ten-tool local MCP adapter is implemented and contract-tested.
- The live conversation gateway, OpenCLI mapping, browser authentication, and
  visible response flow are deferred.
- ADR 0006 is accepted after its catalog, lifespan, `stdio`, and Codex
  interoperability evidence passed.

The local MCP transport decision is complete. The implementation does not make
Phase 5, Phase 7, or the first release complete.

## Phase 1: Orchestration core

Create only the first behavior-owning package:

```text
src/chatgpt_ui_mcp/orchestration/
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

Deliver distinct immutable identifiers, job and conversation lifecycle states,
legal transition rules, semantic exceptions, deliberate public re-exports, and
unit tests. Do not create later target packages as empty scaffolding.

Done when orchestration tests and repository static checks pass.

## Phase 2: Durable SDK orchestration

Add `application`, `adapters`, `runtime`, and `sdk` with their first owned
behavior. Deliver use-case-shaped persistence ports, local persistence,
migrations, prompt, job, and conversation services, pure scheduling policy,
conversation ownership, concurrency configuration, idempotency, atomic lease
claiming, a fake conversation gateway, `PromptJobWorker`, and SDK start, ask, get,
wait, and cancel operations.

Done when two fake conversations run concurrently, one conversation preserves
order, idempotency prevents duplicate jobs, atomic claiming prevents duplicate
leases, and caller timeout does not cancel the job.

## Phase 3: Authentication provider

Deliver the provider protocol, login-state models, an interactive browser
provider, SDK system operations, and synthetic credential-isolation tests.

Done when the provider establishes and reports a session without credential
values in results or exceptions.

## Phase 4: Conversation gateway

After the gateway ADR is accepted, deliver its typed runner, operation mapping,
named sessions, output parsing, exception mapping, completion detector,
reconciliation, and fixture tests.

Done when caller input cannot change executable arguments, all fixtures map to
stable outcomes, and reconciliation controls uncertain retries.

## Phase 5: Live SDK

Deliver new and existing conversation flows, visible response extraction,
parallel operation, cancellation, caller timeout, reconciliation, and recorded
live integration evidence.

Done when the SDK completes new and follow-up prompts, runs independent
conversations without crossover, and avoids duplicate uncertain submissions.

## Phase 6: MCP adapter

After the MCP transport ADR is accepted, add the `mcp` package and deliver the
local server, one-SDK-client lifespan, typed tool catalog, effect descriptions,
exception mapping, and contract tests.

Done when tool discovery matches the documented catalog, every tool uses the
lifespan-owned SDK client, durable jobs work without native MCP Tasks, and
results satisfy credential isolation.

## Phase 7: Operational completion

Deliver health reporting, graceful shutdown, worker and login recovery, tested
version recording, an executable runbook, and acceptance evidence.

Done when runbook procedures, recovery tests, project gates, and acceptance
criteria pass.

## Later phases

Add separate workers, PostgreSQL, distributed leases, remote MCP transport,
multiple accounts, or a transport-backed remote SDK only after a use case defines
their requirements.

## Definition of done

A phase is done when its behavior exists, tests pin the public contract,
documentation matches behavior, project gates pass, and completion evidence is
recorded. If a phase accepts a questionable temporary pattern, record it in
`docs/decisions/stepping-stones.md` with a named terminus and done condition.
