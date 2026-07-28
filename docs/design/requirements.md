# Requirements

## Requirement policy

This document distinguishes product requirements from requirements derived by the
design. It does not treat a proposed technology choice as accepted architecture.

- **Product** identifies behavior required by the product definition.
- **Derived** identifies behavior needed to satisfy a product requirement.
- **Proposed** identifies an implementation choice that still needs an ADR or
  implementation evidence.
- **Optional** identifies a possible extension, not a requirement.

Add a restriction only when a product need, accepted design decision, or verified
technical constraint requires it. Do not promote generic company policy or
unrelated hardening guidance into this specification.

## Product requirements

| ID     | Requirement                                                                                                    |
| ------ | -------------------------------------------------------------------------------------------------------------- |
| PR-001 | Submit prompts through the visible ChatGPT website UI.                                                         |
| PR-002 | Read the matching visible response from the ChatGPT website UI.                                                |
| PR-003 | Support both asynchronous job use and a wait-for-result convenience operation.                                 |
| PR-004 | Support an authenticated ChatGPT browser session.                                                              |
| PR-005 | Keep authentication credential values out of model-visible inputs, outputs, errors, progress, and normal logs. |
| PR-006 | Run multiple independent conversations concurrently under one configured account.                              |
| PR-007 | Implement the orchestration layer and public SDK in Python.                                                    |
| PR-008 | Use the repository's existing `uv` project and virtual environment workflow.                                   |
| PR-009 | Make the Python SDK the primary application integration.                                                       |
| PR-010 | Expose a limited MCP adapter for agent integrations.                                                           |

## Derived behavior

| ID     | Requirement                                                                                                      | Basis                 |
| ------ | ---------------------------------------------------------------------------------------------------------------- | --------------------- |
| DR-001 | Identify the assistant turn that corresponds to the submitted prompt.                                            | PR-002, PR-003        |
| DR-002 | Detect when that assistant turn is complete.                                                                     | PR-003                |
| DR-003 | Use durable state for work that can outlive one caller wait.                                                     | PR-003                |
| DR-004 | Isolate each active independent conversation in its own browser work context.                                    | PR-006                |
| DR-005 | Route each response to the job that submitted its prompt.                                                        | PR-003, PR-006        |
| DR-006 | Serialize prompt submissions within one conversation.                                                            | Conversation ordering |
| DR-007 | Report login state without returning credential values.                                                          | PR-004, PR-005        |
| DR-008 | Distinguish completion, failure, cancellation, expiry, login-required, input-required, and uncertain submission. | Reliable PR-003       |
| DR-009 | Reconcile an uncertain submission before allowing a retry.                                                       | Duplicate prevention  |
| DR-010 | Apply a configurable account-level concurrency limit.                                                            | PR-006                |
| DR-011 | Return stable public error categories through SDK and MCP interfaces.                                            | Integration stability |
| DR-012 | Use idempotency keys to prevent duplicate job creation for the same command.                                     | Duplicate prevention  |

## Credential-isolation requirements

Authentication credentials include passwords, passkeys, MFA and recovery codes,
authentication cookies, session tokens, authentication headers, and browser
storage values used for authentication.

| ID     | Requirement                                                                          |
| ------ | ------------------------------------------------------------------------------------ |
| CI-001 | Public SDK and MCP models have no credential-bearing fields.                         |
| CI-002 | Public errors, progress events, and normal logs do not contain credential values.    |
| CI-003 | MCP exposes no operation whose purpose is to return credential values.               |
| CI-004 | Authentication providers return login state and operational errors, not credentials. |
| CI-005 | Prompt and response data remain separate from authentication-provider data.          |

Account names, prompts, responses, and conversation identifiers are not
credentials under this definition. A use case can add separate handling for
those data types, but this design does not add it by default.

## SDK requirements

| ID      | Requirement                                                                                     |
| ------- | ----------------------------------------------------------------------------------------------- |
| SDK-001 | Provide asynchronous typed Python operations.                                                   |
| SDK-002 | Provide typed request, job, result, capability, login-state, and error models.                  |
| SDK-003 | Provide start, wait, status, result, and cancellation operations.                               |
| SDK-004 | Provide conversation creation and continuation operations.                                      |
| SDK-005 | Keep browser, persistence, subprocess, and MCP implementation types out of the public contract. |
| SDK-006 | Support injected ports for deterministic tests and alternate deployments.                       |
| SDK-007 | Document timeout, cancellation, and idempotency behavior.                                       |
| SDK-008 | Provide login-status and session-establishment operations.                                      |

## MCP requirements

| ID      | Requirement                                                                                                              |
| ------- | ------------------------------------------------------------------------------------------------------------------------ |
| MCP-001 | Own one configured SDK client and call it for every tool operation.                                                      |
| MCP-002 | Expose only documented prompt, conversation, job, result, cancellation, session, login-state, and capability operations. |
| MCP-003 | Use typed input and output schemas.                                                                                      |
| MCP-004 | Use `stdio` for the first local transport, subject to ADR acceptance.                                                    |
| MCP-005 | Back long-running MCP operations with application jobs.                                                                  |
| MCP-006 | Treat native MCP Tasks as optional compatibility.                                                                        |
| MCP-007 | Do not accept arbitrary conversation-gateway commands or argument arrays.                                                |

## Repository requirements

| ID       | Requirement                                                                                                           |
| -------- | --------------------------------------------------------------------------------------------------------------------- |
| REPO-001 | Preserve the supported Python range declared in `pyproject.toml` unless a separate compatibility decision changes it. |
| REPO-002 | Keep `pyproject.toml`, `uv.lock`, and `.python-version` under version control.                                        |
| REPO-003 | Do not commit `.venv` or browser profiles.                                                                            |
| REPO-004 | Record the browser, adapter, and MCP versions used for live validation.                                               |
| REPO-005 | Use the repository's Nox, Ruff, basedpyright, pytest, and pre-commit gates.                                           |

## Optional extensions

The following items are not first-release requirements:

- PostgreSQL and multi-process workers
- Remote MCP transport
- Native MCP Tasks mapping
- Multiple accounts
- A remote Python SDK transport
- Additional data-retention, authorization, or content controls
