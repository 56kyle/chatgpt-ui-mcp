# SDK and MCP interfaces

## Interface policy

The Python SDK is the primary interface. The MCP server maps a narrow set of
tools to the same application services, repositories, models, and error codes.

The public import package is `chatgpt_ui_mcp`, matching the repository. Names and
signatures on this page are proposed and become stable only when tests pin them.

## Proposed SDK shape

```python
from chatgpt_ui_mcp import ChatGPTUI, ChatGPTUIConfig

config = ChatGPTUIConfig.local(
    database_url="sqlite+aiosqlite:///./orchestrator.db",
    max_account_concurrency=2,
)

async with ChatGPTUI(config) as client:
    result = await client.prompts.ask(
        prompt="Review this design.",
        idempotency_key="review-001",
        timeout=300,
    )
```

The context manager validates configuration, opens persistence, checks the
schema, and starts scheduler and worker supervision. On exit, it stops new
leases, waits up to a shutdown deadline, records remaining work, and closes owned
resources.

Tests and advanced deployments can construct the client from injected application
ports instead of concrete infrastructure.

## Service groups

### Prompts

- `prompts.start(...) -> PromptJob`
- `prompts.ask(...) -> PromptResult`

### Jobs

- `jobs.get(job_id) -> PromptJob`
- `jobs.get_result(job_id) -> PromptResult`
- `jobs.wait(job_id, timeout=...) -> PromptResult`
- `jobs.cancel(job_id) -> PromptJob`

`jobs.wait` raises a wait-timeout exception with the job ID and last known state.
The durable job continues unless cancellation is requested separately.

### Conversations

- `conversations.create(metadata=...) -> Conversation`
- `conversations.get(conversation_id) -> Conversation`
- `conversations.ask(conversation_id, ...) -> PromptResult`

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

All SDK exceptions inherit from `ChatGPTUIError`. Specific exception classes map
to stable public error codes, including validation, not-found, idempotency,
busy-conversation, result-not-ready, wait-timeout, login-required,
input-required, uncertain-submission, generation-timeout, UI-contract,
worker-unavailable, dependency-unavailable, and internal errors.

## Proposed MCP tools

| Tool | Effect |
|---|---|
| `chatgpt_start_prompt` | Start an independent durable prompt job |
| `chatgpt_ask` | Start a job and wait for a bounded period |
| `chatgpt_create_conversation` | Create local managed-conversation state |
| `chatgpt_continue_conversation` | Start a serialized conversation write |
| `chatgpt_get_job` | Read durable job state |
| `chatgpt_get_result` | Read a completed result |
| `chatgpt_cancel_job` | Request cooperative cancellation |
| `chatgpt_login_status` | Read operational login state |
| `chatgpt_establish_session` | Invoke the authentication provider |
| `chatgpt_capabilities` | Read supported features and limits |

The first proposed transport is local `stdio`. The MCP lifespan owns one SDK
client, and each tool calls that client. Tool schemas map to the same public
models as the SDK where practical.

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
