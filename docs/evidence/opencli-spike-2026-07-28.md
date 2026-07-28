# OpenCLI spike record: 2026-07-28

## Purpose

This spike evaluated OpenCLI as the first concrete implementation of the typed
`ChatGPTConversationGateway` port. ADR 0003 requires this evidence before the
project accepts an OpenCLI adapter.

## Environment

- Operating system: Windows
- Node.js: `v26.5.0`
- npm: `7.9.0`
- OpenCLI: `1.8.6`
- Invocation: `npx.cmd --yes @jackwener/opencli`

OpenCLI reported an npm engine warning because one transitive package requires
npm 9 or later. The OpenCLI version command still completed successfully.

## Commands and results

### Fixed invocation

Command:

```text
npx.cmd --yes @jackwener/opencli --version
```

Result: passed. OpenCLI returned `1.8.6`.

### Browser Bridge diagnostics

Command:

```text
npx.cmd --yes @jackwener/opencli doctor
```

Result: failed the browser-connectivity prerequisite. OpenCLI started its local
daemon on port 19825, but reported that the Browser Bridge extension was not
connected.

### Profile discovery

Command:

```text
npx.cmd --yes @jackwener/opencli profile list
```

Result: failed the dedicated-profile prerequisite. OpenCLI reported that no
Browser Bridge profiles were connected.

## Contract result

| Required contract | Result | Evidence |
|---|---|---|
| Fixed command construction | Passed | Version command returned structured version text |
| Dedicated-profile reuse | Blocked | No Browser Bridge profile was connected |
| Named work contexts | Blocked | Browser commands require a connected profile |
| Login-state detection | Blocked | ChatGPT UI was not reachable |
| Prompt submission | Blocked | ChatGPT UI was not reachable |
| Visible-turn extraction | Blocked | ChatGPT UI was not reachable |
| Generation completion | Blocked | ChatGPT UI was not reachable |
| Cancellation | Blocked | No live submission could start |
| Sanitized parseable output | Blocked | No ChatGPT operation produced output |

The spike did not satisfy the mandatory contract. The project must not generate
or accept a concrete OpenCLI gateway adapter from this evidence.

## ADR recommendation

Keep ADR 0003 accepted for the typed gateway boundary, but do not accept OpenCLI
as its concrete implementation. Keep OQ-002 open.

To resume the spike:

1. Install and enable the OpenCLI Browser Bridge extension in the dedicated
   Chromium profile.
2. Connect that profile and assign its project-specific alias.
3. Establish the ChatGPT session interactively in that profile.
4. Repeat every contract in this record.
5. Save sanitized fixtures and tested versions.
6. Accept the OpenCLI implementation choice only if every mandatory contract
   passes.

Do not substitute another browser dependency without a separate architecture
decision.
