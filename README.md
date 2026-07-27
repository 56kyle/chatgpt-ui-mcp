# chatgpt-ui-mcp

`chatgpt-ui-mcp` is a planning-stage Python project for orchestrating visible
ChatGPT website conversations through a typed SDK and a narrow MCP adapter.

**[View documentation](https://chatgpt-ui-mcp.readthedocs.io/)** |
**[Design baseline](https://github.com/56kyle/chatgpt-ui-mcp/tree/main/docs/design)** |
**[Report an issue](https://github.com/56kyle/chatgpt-ui-mcp/issues)**

## Status

The package is not yet an operational ChatGPT client. The repository currently
contains the project scaffold and an adapted design baseline. Proposed
architecture remains in proposed ADRs until implementation evidence supports
acceptance.

Start with:

- [Product definition](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/product.md)
- [Requirements](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/requirements.md)
- [Architecture](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/architecture.md)
- [Implementation roadmap](https://github.com/56kyle/chatgpt-ui-mcp/blob/main/docs/design/roadmap.md)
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
