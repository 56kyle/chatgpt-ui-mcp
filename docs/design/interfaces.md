# SDK and MCP interfaces

## Interface policy

The Python SDK is the primary interface. `ChatGPTUI(config)` assembles and owns
the local application, adapters, and runtime. The MCP server owns one configured
SDK client during its lifespan and maps a narrow tool set to that client.

The public import package is `chatgpt_ui_mcp`, matching the repository. Names and
signatures on this page are proposed and become stable only when tests pin them.
[ADR 0007](../decisions/0007-package-boundaries-and-dependency-direction.md)
defines the accepted package ownership and dependency direction.

## Proposed SDK shape

```python
from datetime import timedelta
from pathlib import Path

from chatgpt_ui_mcp import ChatGPTUI, ChatGPTUIConfig, PromptCommand

config = ChatGPTUIConfig.local(
    state_path=Path("orchestrator.db"),
    max_account_concurrency=1,
)

async with ChatGPTUI(config) as client:
    result = await client.prompts.ask(
        PromptCommand(
            prompt="Review this design.",
            idempotency_key="review-001",
        ),
        timeout=timedelta(minutes=5),
    )
```

The context manager validates public configuration, converts it to
adapter-specific settings, opens persistence, checks the schema, and starts
runtime supervision. On exit, it stops new leases, waits up to a shutdown
deadline, records remaining work, and closes owned resources.

Runtime and adapter modules do not import the SDK. A private component-injection
seam supports deterministic tests. It is not a supported public builder for
alternate deployments. A future assembly path can use the same boundary after
its public contract is designed and accepted.

## Service groups

### Prompts

- `prompts.start(command, *, conversation_id=None) -> PromptJob`
- `prompts.ask(command, *, timeout, conversation_id=None) -> PromptResult`

### Jobs

- `jobs.get(job_id) -> PromptJob`
- `jobs.get_result(job_id) -> PromptResult`
- `jobs.wait(job_id, *, timeout) -> PromptResult`
- `jobs.cancel(job_id) -> PromptJob`

Wait operations require an explicit timeout. `system.capabilities()` reports the
configured `default_wait_timeout` for capability negotiation. SDK methods do not
apply that value as an implicit argument default.

`jobs.wait` raises a wait-timeout exception with the job ID and last known state.
The durable job continues unless cancellation is requested separately.

### Conversations

- `conversations.create() -> Conversation`
- `conversations.get(conversation_id) -> Conversation`
- `conversations.ask(conversation_id, command, *, timeout) -> PromptResult`

An operator-only listing interface can be added later if a use case needs it.

### System

- `system.login_status() -> LoginStatus`
- `system.establish_session() -> LoginResult`
- `system.capabilities() -> Capabilities`
- `system.health() -> Health`

## Public models and exceptions

The public model set includes:

- `PromptCommand`
- `PromptJob`
- `PromptResult`
- `Conversation`
- `JobState`
- `LoginStatus`
- `Capabilities`
- `PublicError`

Identifiers, states, and semantic exceptions remain in `orchestration` and are
re-exported deliberately when they are part of the public contract. Do not create
a separate public model hierarchy until its representation must differ.

The semantic exception hierarchy lives in `exceptions.py`. All SDK exceptions
inherit from `ChatGPTUIError`. Specific exception classes map to stable public
error codes, including validation, not-found, idempotency, busy-conversation,
result-not-ready, wait-timeout, login-required, input-required,
uncertain-submission, generation-timeout, UI-contract, worker-unavailable,
dependency-unavailable, and internal errors.

## Implemented offline MCP tools

| Tool                            | Effect                                    |
| ------------------------------- | ----------------------------------------- |
| `chatgpt_start_prompt`          | Start an independent durable prompt job   |
| `chatgpt_ask`                   | Start a job and wait for a bounded period |
| `chatgpt_create_conversation`   | Create local managed-conversation state   |
| `chatgpt_continue_conversation` | Start a serialized conversation write     |
| `chatgpt_get_job`               | Read durable job state                    |
| `chatgpt_get_result`            | Read a completed result                   |
| `chatgpt_cancel_job`            | Request cooperative cancellation          |
| `chatgpt_login_status`          | Read operational login state              |
| `chatgpt_establish_session`     | Invoke the authentication provider        |
| `chatgpt_capabilities`          | Read supported features and limits        |

The implemented transport is local `stdio`. The MCP lifespan owns one configured
`ChatGPTUI` client, and each tool calls that client. Tool schemas map SDK results
to MCP schemas without assembling application services independently. Codex
0.139.0 interoperability is verified for this offline contract.

## Long-running work

Durable application jobs remain available regardless of MCP Tasks support. When
the client and negotiated protocol support compatible MCP Tasks, the adapter can
map an MCP task ID to an application job ID. The IDs remain distinct.

A blocking MCP call can report these progress stages:

1. Queued
2. Worker acquired
3. Prompt submitted
4. Response generating
5. Response stabilizing
6. Complete

A dropped MCP connection does not automatically cancel a durable job. Request
cancellation maps to job cancellation only when the tool contract says it does.

## Versioning

The Python package uses semantic versioning after its public contract is released.
Backward-compatible releases can add optional model fields. Required-field or
semantic changes require an appropriate breaking release.

MCP tool names remain stable after release. A breaking schema change requires a
new tool version or server major version. Capabilities report package, server,
tool, state, timeout, and optional MCP Tasks support.
