# Implementation roadmap

Build vertical increments through the Python SDK. Add the MCP adapter after the
job and SDK contracts are stable.

## Phase 1: Domain core

Deliver identifiers, job and conversation states, transition validation, public
errors, and unit tests within the existing `uv` package.

Done when domain tests and repository static checks pass.

## Phase 2: Durable SDK orchestration

Deliver local persistence, migrations, prompt, job, and conversation services,
scheduling, conversation locks, concurrency configuration, idempotency, leases, a
fake worker, and SDK start, ask, get, wait, and cancel operations.

Done when two fake conversations run concurrently, one conversation preserves
order, idempotency prevents duplicate jobs, and caller timeout does not cancel.

## Phase 3: Authentication provider

Deliver the provider protocol, login-state models, an interactive browser
provider, SDK system operations, and synthetic credential-isolation tests.

Done when the provider establishes and reports a session without credential
values in results or errors.

## Phase 4: Browser adapter

After the adapter ADR is accepted, deliver its typed runner, operation mapping,
named sessions, output parsing, error mapping, completion detector,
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

After the MCP transport ADR is accepted, deliver the local server, lifespan
integration, typed tool catalog, effect descriptions, error mapping, and contract
tests.

Done when tool discovery matches the documented catalog, tools use the same
application services, durable jobs work without native MCP Tasks, and results
satisfy credential isolation.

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
