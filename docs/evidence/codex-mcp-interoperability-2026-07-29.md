# Codex MCP interoperability gate: 2026-07-29

## Scope

This record covers a local interoperability probe for the `chatgpt-ui-mcp`
stdio server through the Codex CLI. The probe did not use OpenCLI, browser
automation, `chatgpt_establish_session`, or the live ChatGPT UI.

The intended named-client sequence was:

1. Call `chatgpt_capabilities`.
2. Call `chatgpt_login_status`.
3. Call `chatgpt_start_prompt` once with synthetic input.
4. Confirm a controlled `DEPENDENCY_UNAVAILABLE` error with
   `AFTER_USER_ACTION`.
5. Confirm that the failed start did not create a durable job.

## Result

**Blocked before the Codex MCP client started.**

The Codex CLI version, package runtime, ephemeral named registration, and
persistent-registration isolation passed their local checks. The actual
`codex exec` call required external egress of repository context and local MCP
tool output to the Codex model API. The approval reviewer rejected that egress
because the user had not explicitly approved the payload and destination.

The rejected process did not start the MCP server. Therefore, this record does
not claim that Codex discovered or called a `chatgpt` tool. It also does not
claim the expected capability, login-status, start-prompt, or SQLite results.

## Versions

| Component | Observed version |
| --- | --- |
| Codex CLI | `codex-cli 0.139.0` |
| Python | `3.10.17` |
| MCP SDK | `2.0.0` |
| `chatgpt-ui-mcp` | `0.0.0` |
| uv | `0.9.26` |

The package versions came from:

```powershell
uv run --frozen python -c "import sys, importlib.metadata as m; print(sys.version.split()[0]); print(m.version('mcp')); print(m.version('chatgpt-ui-mcp'))"
```

Both package entry forms exposed the `mcp` command:

```powershell
uv run --frozen python -m chatgpt_ui_mcp mcp --help
uv run --frozen chatgpt-ui-mcp mcp --help
```

## Codex CLI checks

These read-only commands exited with status `0`:

```powershell
codex --version
codex mcp --help
codex exec --help
codex mcp list
```

`codex exec --help` confirmed support for `--ephemeral`, `--sandbox`,
`--json`, and per-invocation `-c key=value` overrides.

The persistent `codex mcp list` result contained only the pre-existing
`node_repl` registration before and after the probe. The CLI redacted its
environment values. No persistent `chatgpt` registration was added.

## Ephemeral named registration

The probe used per-invocation configuration only. The sanitized configuration
shape was:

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
```

With this inline configuration, both commands exited with status `0`:

```text
codex mcp ... list
codex mcp ... get chatgpt
```

The output identified:

- name: `chatgpt`
- status: `enabled`
- transport: `stdio`
- command: `uv`
- arguments: the package module command shown above
- working directory: the repository root
- environment overrides: none
- authentication: `Unsupported`

This result verifies registration visibility only. It does not verify MCP
initialization, `tools/list`, or a tool call.

## Rejected named-client command

The proposed command used `--ephemeral`, JSON event output, a read-only Codex
sandbox, the inline `chatgpt` registration, and a disabled `node_repl`
registration. The sanitized shape was:

```powershell
codex exec `
  --ephemeral `
  --json `
  --sandbox read-only `
  -C "<REPOSITORY_ROOT>" `
  -c "mcp_servers.node_repl.enabled=false" `
  -c "mcp_servers.chatgpt.command='uv'" `
  -c "mcp_servers.chatgpt.args=['run','--frozen','python','-m','chatgpt_ui_mcp','mcp','--state-path','<OS_TEMP>/chatgpt-ui-mcp-codex-validation-20260729/state.db']" `
  -c "mcp_servers.chatgpt.cwd='<REPOSITORY_ROOT>'" `
  -c "mcp_servers.chatgpt.startup_timeout_sec=20" `
  -c "mcp_servers.chatgpt.tool_timeout_sec=20" `
  "<CONTROL_PROMPT>"
```

The exact synthetic control prompt was:

```text
Use only MCP tools from the server named chatgpt. Do not use shell, node_repl,
browser automation, OpenCLI, establish_session, or any live ChatGPT UI. Call
chatgpt_capabilities with no arguments. Then call chatgpt_login_status with no
arguments and preserve its degraded result. Then call chatgpt_start_prompt
exactly once with prompt 'Synthetic interoperability probe; do not send.' and
idempotency_key 'codex-interop-20260729-a'. A controlled
DEPENDENCY_UNAVAILABLE / AFTER_USER_ACTION error is expected. Report the exact
structured result of each call, the MCP server name, and the chatgpt tool names
you could see. Do not retry any call.
```

The process-launch approval was rejected. No `codex exec` process or MCP server
process started. The command was not retried.

## Temporary state and job count

The verified temporary directory was:

```text
<OS_TEMP>/chatgpt-ui-mcp-codex-validation-20260729
```

Before the rejected `codex exec` launch:

- `state.db` did not exist.
- The effective durable job count was `0`.

After the rejected launch:

- `state.db` still did not exist.
- The effective durable job count remained `0`.
- The temporary directory contained no files.

There was no SQLite file to open in read-only mode. A SQLite query cannot
verify the no-job condition until the MCP server starts and creates the schema.
The absence of the database only verifies that the rejected process did not
start the package server.

## Completion condition

Explicit user approval is required for the bounded Codex API egress described
above. After approval, repeat the named-client sequence once and record:

- the initialized `chatgpt` server identity;
- the exact discovered `chatgpt` tool names;
- the structured `chatgpt_capabilities` result;
- the degraded `chatgpt_login_status` result;
- the controlled `chatgpt_start_prompt` error;
- read-only SQLite job counts immediately before and after the start call; and
- the unchanged persistent MCP registration list.

Until that sequence passes, Codex MCP interoperability remains unverified.
