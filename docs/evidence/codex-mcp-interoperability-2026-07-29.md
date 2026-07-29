# Codex MCP interoperability: 2026-07-29

## Scope

This record covers a local interoperability probe for the `chatgpt-ui-mcp`
`stdio` server through the Codex CLI. The probe used synthetic input and an
isolated SQLite file.

The probe did not use OpenCLI, browser automation,
`chatgpt_establish_session`, or the live ChatGPT UI. It does not establish live
prompt or response readiness.

## Result

**PASS for the offline Codex MCP contract.**

Codex discovered the exact ten-tool catalog. It called
`chatgpt_capabilities`, `chatgpt_login_status`, and
`chatgpt_start_prompt`. The write call reached the server exactly once and
returned the expected controlled degraded-mode error. The durable-job count was
zero immediately before and after that call.

The persistent Codex MCP registration list contained only the pre-existing
`node_repl` server before and after the probe. The `chatgpt` registration was
ephemeral.

## Versions and execution conditions

| Component | Observed value |
| --- | --- |
| Codex CLI | `codex-cli 0.139.0` |
| Selected model | `gpt-5.4` |
| Python | `3.10.17` |
| MCP SDK | `2.0.0` |
| `chatgpt-ui-mcp` | `0.0.0` |
| uv | `0.9.26` |

The initial default `gpt-5.6-sol` attempt failed before MCP startup because the
Codex CLI was too old for that model. The successful probes selected the locally
advertised `gpt-5.4` model.

The probe used an empty temporary working directory. Codex required
`--skip-git-repo-check` because that directory was not a Git repository.

## Ephemeral server configuration

The probe supplied the `chatgpt` server configuration per invocation. The
persistent configuration was not changed.

The sanitized server shape was:

```toml
[mcp_servers.chatgpt]
command = "uv"
args = [
  "run",
  "--frozen",
  "python",
  "-m",
  "chatgpt_ui_mcp",
  "mcp",
  "--state-path",
  "<OS_TEMP>/chatgpt-ui-mcp-codex-validation-20260729/state.db",
]
cwd = "<REPOSITORY_ROOT>"
default_tools_approval_mode = "approve"
```

The probe disabled the unrelated `node_repl` server for each execution. The
persistent `codex mcp list` output contained only `node_repl` before and after
the probe.

The registration checks identified:

- name: `chatgpt`
- status: `enabled`
- transport: `stdio`
- command: `uv`
- working directory: the repository root
- environment overrides: none
- authentication: `Unsupported`

## Attempts and approval behavior

### Initial model attempt

The default `gpt-5.6-sol` attempt failed before MCP initialization. It produced
no server evidence.

### Combined read and write probe

After model and working-directory correction, Codex initialized the ephemeral
server and discovered all ten tools. It completed the capability and login calls.

The Codex host cancelled the noninteractive write tool twice before the server
received it. These cancellations were host approval behavior, not MCP server
failures. They created no prompt job.

The official Codex manual identified the per-server
`default_tools_approval_mode = "approve"` setting. The final probe used that
setting and allowlisted only `chatgpt_start_prompt`.

### Final start-only probe

The final probe called `chatgpt_start_prompt` exactly once. The call reached the
server and returned the expected controlled error. Codex did not retry the
server call.

## Discovered tool catalog

Codex discovered these exact tool names:

1. `chatgpt_start_prompt`
2. `chatgpt_ask`
3. `chatgpt_create_conversation`
4. `chatgpt_continue_conversation`
5. `chatgpt_get_job`
6. `chatgpt_get_result`
7. `chatgpt_cancel_job`
8. `chatgpt_login_status`
9. `chatgpt_establish_session`
10. `chatgpt_capabilities`

No MCP resources, prompts, or native Tasks were present.

## Capability result

`chatgpt_capabilities` returned:

- package version: `0.0.0`
- maximum account concurrency: `1`
- managed conversations: supported
- cancellation: supported
- MCP Tasks: not supported
- default wait timeout: `PT5M`

It returned all 13 job states in declaration order:

1. `QUEUED`
2. `LEASED`
3. `SUBMITTING`
4. `SUBMISSION_UNCERTAIN`
5. `GENERATING`
6. `STABILIZING`
7. `INPUT_REQUIRED`
8. `LOGIN_REQUIRED`
9. `CANCEL_REQUESTED`
10. `COMPLETED`
11. `FAILED`
12. `CANCELLED`
13. `EXPIRED`

## Login result

`chatgpt_login_status` returned state `UNAVAILABLE`. Its controlled error used:

- code: `DEPENDENCY_UNAVAILABLE`
- retry disposition: `AFTER_USER_ACTION`

The result contained no credential value.

## Start-prompt result

The final allowlisted call returned this controlled error envelope:

```json
{
  "error": {
    "code": "DEPENDENCY_UNAVAILABLE",
    "message": "The configured ChatGPT conversation gateway is unavailable.",
    "retry": "AFTER_USER_ACTION",
    "job_id": null,
    "conversation_id": null
  }
}
```

The MCP adapter removed the internal correlation identifier from the public wire
envelope.

## Durable-state verification

The isolated SQLite database contained zero jobs immediately before the executed
start-prompt call. It contained zero jobs after the call.

This result confirms that degraded submission readiness rejected the request
before durable job creation.

## Decision boundary

This evidence completes the named-client confirmation for [ADR
0006](../decisions/0006-thin-local-mcp-adapter.md). It confirms the exact
catalog, ephemeral Codex registration, local `stdio` transport, offline reads,
and controlled degraded-mode write behavior.

It does not accept OpenCLI, configure a conversation gateway, automate a
browser, authenticate to ChatGPT, submit a live prompt, or read a live response.
The package remains version `0.0.0` with the planning classifier and no live
readiness claim.