# Credential isolation

## Purpose

This design implements one product requirement: authentication credential values
must not enter model-visible interfaces. It does not create unrelated content,
authorization, retention, or deployment policy.

Authentication credentials include:

- Passwords, passkeys, MFA codes, and recovery codes
- Authentication cookies, tokens, and headers
- Browser local-storage or session-storage values used for authentication

Account names, prompts, responses, and conversation identifiers are not
credentials under this definition.

## Model-visible surfaces

A model can receive data through MCP descriptions, inputs, and outputs; public SDK
results placed in context; public errors; progress events; or logs placed in
context. None of those surfaces can contain a credential value.

The browser and authentication provider can hold or use credentials. They return
only the operational state needed by the application:

```text
Python application --> SDK --> Application services --> PromptJobWorker
MCP client ---------> MCP ------^                       |
                                                      v
Authentication provider --> Browser profile <-- Conversation gateway
```

## Interface boundaries

The SDK and MCP adapter can return jobs, conversations, login state, responses,
capabilities, and stable errors. They do not define fields for cookies, password
values, authentication headers, or browser authentication storage.

The conversation gateway can return login state, response observations,
conversation references, and typed operational failures. `PromptJobWorker` turns
those observations into application outcomes. Raw gateway output does not become
a public error automatically.

The proposed provider protocol is:

```python
class AuthenticationProvider(Protocol):
    async def status(self) -> LoginStatus: ...
    async def establish_session(self) -> LoginResult: ...
```

`LoginStatus` can represent authenticated, login required, in progress, failed,
unknown, and unavailable states. `LoginResult` contains the final state and a
stable operational error when needed. Neither model has a credential field.

## Logs and verification

Normal logs can include correlation, job, conversation, state-transition,
dependency-exit, and response-size data. They do not include credential values.

Use synthetic credential markers to verify that SDK results, MCP results, public
errors, progress events, and normal logs do not contain the marker. Tool discovery
must expose no credential-reading operation, and each provider result schema must
contain state rather than credentials.

Tests use synthetic markers, never a real account credential.
