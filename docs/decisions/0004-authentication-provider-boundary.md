# 0004: Isolate session establishment behind an authentication provider

## Status

Proposed

## Context and problem statement

The browser must establish an authenticated ChatGPT session. The product also
requires credential values to remain outside model-visible SDK, MCP, error,
progress, and normal-log surfaces.

## Decision drivers

- Support browser login without returning credential values
- Keep the first provider simple and local
- Permit a later non-model credential broker
- Make login state testable as an application contract
- Avoid coupling orchestration to one login mechanism

## Considered options

- Authentication-provider protocol with interactive browser login first
- Login logic embedded in the browser worker
- Credentials accepted through SDK or MCP configuration

## Decision outcome

Choose an authentication-provider protocol that returns operational login state
and stable errors. Use interactive browser login for the first implementation.
Credential values remain inside the browser or provider.

### Consequences

- Good, because orchestration depends on state instead of credentials.
- Good, because login mechanisms can change independently.
- Good, because public schemas can be checked structurally.
- Bad, because first-release login requires user interaction.
- Bad, because provider and browser lifecycle coordination needs explicit tests.

### Confirmation

Synthetic-marker tests must cover all public surfaces. Provider models must have
no credential fields, and live validation must establish a session through the
interactive provider.

## Pros and cons of the options

### Authentication-provider protocol

- Good, because it isolates credential-bearing behavior.
- Bad, because it creates another lifecycle boundary.

### Login inside the worker

- Good, because there are fewer components.
- Bad, because login behavior and prompt execution become coupled.

### Credentials through public configuration

- Good, because automation can be noninteractive.
- Bad, because it conflicts with the product's model-visibility requirement.

## More information

See [Credential isolation](../design/credential-isolation.md).
