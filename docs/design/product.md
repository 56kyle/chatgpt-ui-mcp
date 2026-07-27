# Product definition

## Purpose

`chatgpt-ui-mcp` provides a controlled programmatic interface to the visible
ChatGPT website. It submits prompts, waits for the matching assistant turn to
finish, and returns the visible response text.

The system supports independent conversations running concurrently under one
ChatGPT browser session. The Python SDK is the primary application interface. A
limited MCP server adapts selected SDK operations for MCP clients.

## Problem

Some testing, evaluation, and application workflows must interact with the
website instead of an API. Direct browser automation introduces uncertainty:

- Website structure and selectors can change.
- Response generation has no fixed duration.
- A process failure can leave prompt submission uncertain.
- Concurrent tabs can interfere with each other.
- Authentication values can leak through broad browser interfaces or logs.
- Applications need a stable contract that does not expose browser details.

The system must handle these problems without placing authentication credentials
in model-visible data.

## Objectives

- Provide an asynchronous Python SDK for prompt jobs.
- Provide a convenience operation that waits for a completed response.
- Support new and existing ChatGPT conversations.
- Run a configurable number of independent conversations concurrently.
- Isolate active conversations by browser work context.
- Keep authentication credential values outside model-visible interfaces.
- Recover explicitly from timeouts, process failures, and uncertain submissions.
- Expose a narrow MCP adapter over the same application services.
- Support local development first without blocking a later service deployment.

## First-release scope

The first release is expected to include:

- The existing `chatgpt_ui_mcp` Python package and `uv` project.
- A public asynchronous Python SDK.
- Durable prompt jobs and explicit state transitions.
- New-conversation and existing-conversation prompt submission.
- Visible response extraction and completion detection.
- Named browser automation sessions.
- A bounded worker pool with per-conversation serialization.
- Local SQLite persistence.
- An MCP server over `stdio`.
- An interactive browser login provider.
- Unit, integration, contract, live-UI, and credential-isolation tests.

Later releases can add PostgreSQL, separate worker processes, remote MCP
transport, multiple worker nodes, multiple accounts, or an operator interface
when a concrete use case requires them.

## Out of scope

The first release does not:

- Create ChatGPT accounts.
- Promise compatibility with an untested ChatGPT UI revision.
- Depend on private ChatGPT backend interfaces as its primary integration.
- Return authentication credentials through public SDK or MCP results.
- Expose arbitrary browser-automation commands through the MCP adapter.

These boundaries define this product. They are not a general browser-automation
policy and must not be expanded into unrelated restrictions without a product
requirement.

## Actors

- **Account owner:** Controls the ChatGPT account and login method.
- **SDK caller:** Starts jobs, reads state and results, and requests cancellation.
- **MCP client:** Invokes the documented MCP tools.
- **Operator:** Starts services, monitors workers, and performs recovery.
- **Reviewer:** Verifies behavior, isolation boundaries, and failure handling.

## Assumptions

- A supported Chromium-based browser is available.
- The selected browser adapter supports the required visible UI operations.
- A configured authentication provider can establish the browser session.
- The ChatGPT UI can change without notice.
- MCP hosts vary in their support for long-running tasks.
- Most initial integrations can use the Python SDK in the same process.

## Success criteria

The first release succeeds when:

- A caller can start a prompt job and retrieve the completed visible response.
- A caller can continue a managed conversation.
- Two independent conversations can run concurrently without message crossover.
- One conversation never has two active prompt submissions.
- A repeated idempotency key does not create a duplicate user turn.
- Recovery after an uncertain submission reconciles before any retry.
- The login provider reports state without returning credential values.
- MCP clients can use the documented narrow tool set.
- The acceptance tests in [Validation](validation.md) pass.
