"""Command-line interface."""

import typer


app: typer.Typer = typer.Typer()


@app.command(name="chatgpt-ui-mcp")
def main() -> None:
    """ChatGPT UI MCP."""


if __name__ == "__main__":
    app()  # pragma: no cover
