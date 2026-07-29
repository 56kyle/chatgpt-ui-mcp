# chatgpt-ui-mcp

`chatgpt-ui-mcp` is a `0.0.0` planning-stage prerelease for local durable
orchestration through a typed Python SDK and a narrow MCP adapter.

**[View documentation](https://chatgpt-ui-mcp.readthedocs.io/)** |
**[Design baseline](https://github.com/56kyle/chatgpt-ui-mcp/tree/main/docs/design)** |
**[Report an issue](https://github.com/56kyle/chatgpt-ui-mcp/issues)**

## Status

The package has a tested offline runtime, but it is not ready for live ChatGPT
use.

Implemented offline behavior includes:

- SDK startup that opens and migrates local SQLite state and recovers expired
  leases.
- Durable local conversation creation and lookup.
- Lookup and cancellation of jobs that already exist in durable state.
- Credential-free login, capability, and component-health observations.
- A dormant prompt runtime that creates no worker tasks when no conversation
  gateway is configured.
- A local MCP `stdio` adapter with a tested ten-tool catalog, one
  lifespan-owned SDK client, and verified offline Codex interoperability.

Prompt submission fails with the controlled `DEPENDENCY_UNAVAILABLE` error
before it creates a job when no conversation gateway is configured.

The prerelease does not include a live conversation gateway, an accepted
OpenCLI integration, browser login automation, or visible response extraction.
It also does not expose MCP resources, prompts, or native MCP Tasks. Verified
Codex interoperability covers the offline `stdio` contract only. The
`Development Status :: 1 - Planning` classifier and version `0.0.0` remain
intentional.

Start with:

- [Product definition](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/product.md)
- [Requirements](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/requirements.md)
- [Architecture](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/architecture.md)
- [Implementation roadmap](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/roadmap.md)
- [Offline runbook](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/operations.md)
- [Architecture decisions](https://github.com/56kyle/chatgpt-ui-mcp/tree/main/docs/decisions)

## Development setup

1. Clone the repository.

   ```bash
   git clone https://github.com/56kyle/chatgpt-ui-mcp.git
   cd chatgpt-ui-mcp
   ```

2. Install locked dependencies.

   ```bash
   uv sync --frozen
   ```

3. Install the pre-commit hooks.

   ```bash
   uvx nox -s pre-commit -- install
   ```

`uv` creates the local `.venv` and installs the repository's development
dependencies.

## Development workflow

Use the Nox sessions defined in `noxfile.py`:

- `uvx nox -l` lists available sessions.
- `uvx nox -s pre-commit` runs the configured repository checks.
- `uvx nox -s tests-python` runs the Python test matrix.
- `uvx nox -s build-docs` builds documentation with warnings as errors.
- `uvx nox -s build-python` builds the Python distributions.

## Contributing

Report bugs or suggest features through the
[issue tracker](https://github.com/56kyle/chatgpt-ui-mcp/issues).

See the
[contributor guide](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/CONTRIBUTING.md)
for contribution guidelines.

## License

Distributed under the MIT license. See the
[license](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/LICENSE).
