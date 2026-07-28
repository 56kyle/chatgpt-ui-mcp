# Operations

This runbook describes the intended local deployment. Commands and entry-point
names that do not exist yet are marked as implementation placeholders.

## Prerequisites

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

1. Start the browser with the selected profile.
2. Confirm that any required browser bridge is active.
3. Run the gateway health check.
4. Confirm that the gateway can find the selected profile.
5. Record the tested gateway and browser versions.

The concrete health-check command depends on the gateway contract selected during
implementation.

## Establish the ChatGPT session

1. Open `https://chatgpt.com/` in the selected profile.
2. Complete login in the browser.
3. Return to a normal ChatGPT conversation page.
4. Run the SDK login-state check after that operation exists.
5. Confirm an authenticated state.

SDK and MCP results must not contain values entered during login.

## Start and stop

The implementation must provide entry points before these procedures become
executable.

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
3. Request cancellation for remaining active work if configured.
4. Persist final worker and lease state.
5. Close owned browser sessions.
6. Stop workers and close database resources.
7. Stop the MCP server.

Every incomplete job must remain identifiable after shutdown.

## Monitoring

Monitor queue depth, active workers and conversations, heartbeat age, state
counts, failure counts, login state, and reconciliation count.

## Recovery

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

## Upgrade

1. Stop new leases.
2. Record current dependency and conversation-gateway versions.
3. Update dependencies through `uv`.
4. Review the lockfile change.
5. Run repository checks, tests, gateway contracts, and one live integration.
6. Start the updated service and review recovered jobs.
