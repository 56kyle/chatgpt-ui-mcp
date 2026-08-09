# Risks and open questions

## Technical risks

| ID    | Risk                                 | Effect                                 | Planned treatment                                     |
| ----- | ------------------------------------ | -------------------------------------- | ----------------------------------------------------- |
| R-001 | ChatGPT UI changes                   | Required elements cannot be classified | Stable errors, fixtures, and live gateway contracts   |
| R-002 | `PromptJobWorker` fails after submit | Retry can duplicate the prompt         | Durable state and reconciliation                      |
| R-003 | Parallel work uses the wrong tab     | Response maps to the wrong job         | Named sessions and explicit ownership                 |
| R-004 | Completion is detected too early     | Caller receives partial text           | Turn matching and stabilization                       |
| R-005 | Caller wait times out                | Caller mistakes timeout for failure    | Preserve job ID and durable state                     |
| R-006 | Gateway output changes               | Parser returns a wrong outcome         | Validate output and fail with a stable contract error |
| R-007 | Credential enters a public surface   | A model can read it                    | Narrow models and synthetic marker tests              |
| R-008 | MCP client lacks Tasks support       | Long calls exceed host limits          | Keep start, status, result, and wait operations       |
| R-009 | Dependency behavior changes          | Environments diverge                   | Lock dependencies and record live-tested versions     |

## Open questions

| ID     | Question                                                                                                                                        | Resolve before                      |
| ------ | ----------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| OQ-001 | Which browser profile and account are used for the first live integration?                                                                      | Live UI testing                     |
| OQ-002 | Does OpenCLI provide a stable enough typed or parseable contract? The 2026-07-28 spike stopped because no Browser Bridge profile was connected. | Conversation-gateway implementation |

## Resolved questions

| ID     | Resolution                                                                                                                                                                             |
| ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OQ-003 | The implemented defaults are a 5-minute generation timeout, 1-second stabilization interval, 30-second lease, and 15-minute job lifetime. Capabilities report a 5-minute wait timeout. |
| OQ-004 | The default account concurrency is `1`. A higher value requires live parallel-routing evidence.                                                                                        |
| OQ-005 | Codex is the verified initial MCP client. Native MCP Tasks are unsupported, so durable application jobs provide long-running work.                                                     |
| OQ-008 | ADR 0008 confirms the implemented persistence stack. ADR 0009 and its audit evidence accept MCP SDK v2.                                                                                |

OQ-003 records implemented configuration values. The reported wait capability
does not create an implicit SDK timeout argument.

See [ADR 0008](../decisions/0008-persistence-capable-degraded-startup.md), [ADR
0009](../decisions/0009-adopt-mcp-python-sdk-v2.md), and the [MCP SDK evidence
record](../evidence/mcp-sdk-prerelease-2026-07-29.md).

## Optional future decisions

| ID     | Question                                                          | Trigger                                 |
| ------ | ----------------------------------------------------------------- | --------------------------------------- |
| OQ-006 | What measured condition justifies PostgreSQL or separate workers? | A service or multi-process deployment   |
| OQ-007 | Does a remote Python use case require a transport-backed SDK?     | A remote Python integration requirement |

OQ-006 and OQ-007 do not block the local prerelease.

## Glossary

| Term                    | Definition                                              |
| ----------------------- | ------------------------------------------------------- |
| Application job         | Durable record for one prompt submission and response   |
| Authentication provider | Establishes a browser session and returns login state   |
| Conversation gateway    | Maps typed operations to visible ChatGPT UI actions     |
| Completion detector     | Confirms that the expected assistant turn is complete   |
| Credential value        | A secret value that authenticates an account or session |
| Idempotency key         | Caller value that prevents duplicate job creation       |
| Lease                   | Temporary durable assignment of a job to a worker       |
| Managed conversation    | ChatGPT conversation tracked by an internal ID          |
| Reconciliation          | Determines whether an uncertain submission occurred     |
| Stabilization interval  | Required unchanged-response period before completion    |
| Prompt job worker       | Executes one leased application job through the gateway |

## Reference starting points

Verify these references when the related implementation begins:

- [MCP specification](https://modelcontextprotocol.io/specification/)
- [Official MCP Python SDK](https://github.com/modelcontextprotocol/python-sdk)
- [OpenCLI](https://github.com/jackwener/OpenCLI)
- [`uv` project guide](https://docs.astral.sh/uv/guides/projects/)

Version-specific claims belong in the dependency audit or accepted ADR, not in
this stable design overview.
