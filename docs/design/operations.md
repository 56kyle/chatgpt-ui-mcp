# Operations

This runbook separates the executable offline prerelease from gated live
procedures. The offline commands do not submit prompts or control a browser.

## Offline prerequisites

- Use a Python version supported by `pyproject.toml`.
- Install `uv`.
- Select a writable path for the SQLite state file.

The examples use `./state.db`. This file contains durable local test state.

## Install the locked environment

1. Run the frozen install.

   ```bash
   uv sync --frozen
   ```

2. List the available Nox sessions.

   ```bash
   uvx nox -l
   ```

Expected result: `uv` creates `.venv`, and Nox lists the repository sessions.

Stop if the frozen install fails. Do not continue with an unlocked environment.

## Verify offline startup

1. Request component health.

   ```bash
   uv run chatgpt-ui-mcp health --state-path ./state.db
   ```

2. Confirm that the JSON contains all four component names.

   - `PERSISTENCE`
   - `RUNTIME`
   - `CONVERSATION_GATEWAY`
   - `AUTHENTICATION`

3. Confirm that `PERSISTENCE` is `HEALTHY`.

4. Confirm that `RUNTIME` is `DEGRADED`.

5. Confirm that `CONVERSATION_GATEWAY` is `UNAVAILABLE`.

6. Confirm that `AUTHENTICATION` is `UNAVAILABLE`.

Expected result: startup creates or opens the SQLite file and applies migrations.
The aggregate health is `UNHEALTHY` because live components are unavailable.

Stop if persistence is not healthy. The offline state is not ready for use.

## Inspect the offline contract

1. Request package capabilities.

   ```bash
   uv run chatgpt-ui-mcp capabilities --state-path ./state.db
   ```

2. Confirm that `package_version` is `0.0.0`.

3. Confirm that `supports_mcp_tasks` is `false`.

4. Request login status.

   ```bash
   uv run chatgpt-ui-mcp login-status --state-path ./state.db
   ```

5. Confirm that the login state is `UNAVAILABLE`.

Expected result: each command returns credential-free JSON. These results do not
show live readiness.

## Run the offline MCP server

Use this procedure only with an MCP client that can start a local `stdio`
process.

1. Configure the client command.

   ```bash
   uv run chatgpt-ui-mcp mcp --state-path ./state.db
   ```

2. Let the MCP client own the process input and output streams.

3. Stop the process through the MCP client.

Expected result: the server exposes its offline tool catalog through `stdio`.
Prompt tools return `DEPENDENCY_UNAVAILABLE` because no gateway is configured.

Do not type diagnostic text into the protocol stream. The server reserves
standard output for MCP traffic.

Codex 0.139.0 interoperability is verified for the offline `stdio` server. The
passing probe used an ephemeral server registration and did not change the
persistent MCP configuration. See the [Codex interoperability
evidence](../evidence/codex-mcp-interoperability-2026-07-29.md) for the required
model, Git-repository, and tool-approval settings.

This result does not show live gateway or ChatGPT readiness.

## Run repository checks

Run project checks only through the documented Nox sessions.

1. Run the configured repository checks.

   ```bash
   uvx nox -s pre-commit
   ```

2. Run the Python test matrix.

   ```bash
   uvx nox -s tests-python
   ```

3. Build the documentation.

   ```bash
   uvx nox -s build-docs
   ```

Expected result: each selected session completes successfully.

## Gated live prerequisites

- A Python version supported by `pyproject.toml`
- `uv`
- A supported Chromium-based browser
- The selected conversation gateway and any required browser bridge
- A dedicated browser profile that can access ChatGPT

## Prepare the repository

1. Run `uv sync --frozen`.
2. Confirm that `uv` created `.venv`.
3. Run the repository checks and unit tests through the documented Nox sessions.

Expected result: locked dependencies install and the current project gates pass.

## Prepare the conversation gateway

Gate: an accepted gateway decision must define the command, output, profile,
and browser-lifecycle contracts. The `0.0.0` prerelease does not satisfy this
gate.

1. Start the browser with the selected profile.
2. Confirm that any required browser bridge is active.
3. Run the gateway health check.
4. Confirm that the gateway can find the selected profile.
5. Record the tested gateway and browser versions.

The concrete health-check command depends on the gateway contract selected during
implementation.

## Establish the ChatGPT session

Gate: the authentication provider and live credential-isolation tests must pass.
The offline `establish-session` command only returns an unavailable result.

1. Open `https://chatgpt.com/` in the selected profile.
2. Complete login in the browser.
3. Return to a normal ChatGPT conversation page.
4. Run the SDK login-state check after that operation exists.
5. Confirm an authenticated state.

SDK and MCP results must not contain values entered during login.

## Target live start and stop

These procedures remain gated. They describe the target live runtime, not the
implemented dormant runtime.

Startup order:

1. Validate configuration.
2. Open and verify the database.
3. Start runtime supervision and `PromptJobWorker` instances.
4. Check conversation-gateway health.
5. Check login state.
6. Review recovered nonterminal jobs.
7. Start the MCP `stdio` server when configured.

Graceful shutdown order:

1. Stop new leases.
2. Wait for active jobs until the shutdown deadline.
3. Preserve unfinished jobs in durable state for recovery.
4. Persist final worker and lease state.
5. Close owned browser sessions.
6. Stop workers and close database resources.
7. Stop the MCP server.

Shutdown does not request durable-job cancellation automatically. Every
incomplete job must remain identifiable after shutdown.

## Target live monitoring

After the live gate passes, monitor queue depth, active workers and
conversations, heartbeat age, state counts, failure counts, login state, and
reconciliation count.

## Target live recovery

### Login required

Keep affected jobs in `LOGIN_REQUIRED`, run the authentication provider, confirm
authentication, and then make the jobs eligible again.

### Conversation gateway unavailable

Stop new leases, restore the gateway or bridge, run its health check, reconcile
interrupted jobs, and resume leasing.

### Prompt job worker crash

Keep durable state, wait for lease expiry, reconcile submission-stage jobs,
return proven pre-submission jobs to the queue, and start a replacement
`PromptJobWorker`.

### Unknown UI contract

Stop affected submissions, reproduce the state in a development profile, update
the gateway contract, run fixture and live contract tests, and then resume work.

### Submission uncertain

Keep the job in `SUBMISSION_UNCERTAIN`. Reconcile the expected conversation.
Continue observation when the user turn exists. Requeue only when it is proven
absent. Leave the job unresolved when neither result can be established.

### Database unavailable

Stop new leases, restore connectivity, verify integrity, find nonterminal jobs,
reconcile active submission states, and resume the scheduler.

## Target live upgrade

1. Stop new leases.
2. Record current dependency and conversation-gateway versions.
3. Update dependencies through `uv`.
4. Review the lockfile change.
5. Run repository checks, tests, gateway contracts, and one live integration.
6. Start the updated service and review recovered jobs.
