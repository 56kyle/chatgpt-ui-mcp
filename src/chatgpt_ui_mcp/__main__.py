"""Command-line interface for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from typing import TypeVar

import typer
from platformdirs import PlatformDirs
from pydantic import BaseModel
from typing_extensions import Annotated

from chatgpt_ui_mcp import ChatGPTUI
from chatgpt_ui_mcp import ChatGPTUIConfig
from chatgpt_ui_mcp.mcp import run_stdio
from chatgpt_ui_mcp.sdk import Capabilities
from chatgpt_ui_mcp.sdk import ChatGPTUIError
from chatgpt_ui_mcp.sdk import Health
from chatgpt_ui_mcp.sdk import LoginResult
from chatgpt_ui_mcp.sdk import LoginStatus


_APP_NAME = "chatgpt-ui-mcp"
_DEFAULT_STATE_NAME = "state.db"
_DEFAULT_NAMESPACE = "default"
_DEFAULT_MAX_ACCOUNT_CONCURRENCY = 1
_ModelT = TypeVar("_ModelT", bound=BaseModel)


class _System(Protocol):
    async def login_status(self) -> LoginStatus: ...
    async def establish_session(self) -> LoginResult: ...
    async def health(self) -> Health: ...
    async def capabilities(self) -> Capabilities: ...


class _Client(Protocol):
    @property
    def system(self) -> _System: ...


_ClientFactory = Callable[[ChatGPTUIConfig], AbstractAsyncContextManager[_Client]]
_MCPRunner = Callable[[ChatGPTUIConfig], Awaitable[None]]
_StatusReader = Callable[[_System], Awaitable[_ModelT]]


@dataclass(frozen=True)
class CLIApplicationDependencies:
    """Runtime dependencies for a command-line application."""

    client_factory: _ClientFactory
    mcp_runner: _MCPRunner


def default_state_path() -> Path:
    """Return the default durable state database path."""
    directories: PlatformDirs = PlatformDirs(appname=_APP_NAME, appauthor=False)

    return (directories.user_data_path / _DEFAULT_STATE_NAME).resolve()


_DEFAULT_STATE_PATH = default_state_path()


def build_config(
    *,
    state_path: Path,
    browser_profile_path: Path | None,
    namespace: str,
    max_account_concurrency: int,
) -> ChatGPTUIConfig:
    """Build complete validated SDK configuration from CLI values."""
    return ChatGPTUIConfig.local(
        state_path=state_path,
        browser_profile_path=browser_profile_path,
        namespace=namespace,
        max_account_concurrency=max_account_concurrency,
    )


async def _read_status(
    config: ChatGPTUIConfig,
    reader: _StatusReader[_ModelT],
    *,
    client_factory: _ClientFactory,
) -> _ModelT:
    async with client_factory(config) as client:
        return await reader(client.system)


def _emit_controlled_error(error: ChatGPTUIError) -> None:
    typer.echo(error.error.model_dump_json(), err=True)


def _run_status(
    config: ChatGPTUIConfig,
    reader: _StatusReader[_ModelT],
    *,
    client_factory: _ClientFactory,
) -> None:
    try:
        result: _ModelT = asyncio.run(_read_status(config, reader, client_factory=client_factory))
    except ChatGPTUIError as error:
        _emit_controlled_error(error)
        raise typer.Exit(code=1) from error
    typer.echo(result.model_dump_json())


async def _invoke_mcp(config: ChatGPTUIConfig, runner: _MCPRunner) -> None:
    await runner(config)


def _run_mcp(config: ChatGPTUIConfig, *, mcp_runner: _MCPRunner) -> None:
    try:
        asyncio.run(_invoke_mcp(config, mcp_runner))
    except ChatGPTUIError as error:
        _emit_controlled_error(error)
        raise typer.Exit(code=1) from error


def _validated_namespace(value: str) -> str:
    if not value.strip():
        raise typer.BadParameter("must not be blank")
    return value


_StatePath = Annotated[Path, typer.Option("--state-path", help="Durable SQLite state database.")]
_BrowserProfilePath = Annotated[
    Path | None,
    typer.Option("--browser-profile-path", help="Persistent browser profile directory."),
]
_Namespace = Annotated[
    str,
    typer.Option("--namespace", callback=_validated_namespace, help="Durable state namespace."),
]
_MaxAccountConcurrency = Annotated[
    int,
    typer.Option("--max-account-concurrency", min=1, help="Maximum concurrent work for one account."),
]


def create_app(dependencies: CLIApplicationDependencies | None = None) -> typer.Typer:
    """Create the command catalog with lazy runtime dependencies."""
    selected: CLIApplicationDependencies = dependencies or CLIApplicationDependencies(
        client_factory=ChatGPTUI,
        mcp_runner=run_stdio,
    )
    command_app: typer.Typer = typer.Typer(add_completion=False, no_args_is_help=True)

    def command_config(
        state_path: Path,
        browser_profile_path: Path | None,
        namespace: str,
        max_account_concurrency: int,
    ) -> ChatGPTUIConfig:
        return build_config(
            state_path=state_path,
            browser_profile_path=browser_profile_path,
            namespace=namespace,
            max_account_concurrency=max_account_concurrency,
        )

    @command_app.command("mcp")
    def mcp_command(  # pyright: ignore[reportUnusedFunction]
        state_path: _StatePath = _DEFAULT_STATE_PATH,
        browser_profile_path: _BrowserProfilePath = None,
        namespace: _Namespace = _DEFAULT_NAMESPACE,
        max_account_concurrency: _MaxAccountConcurrency = _DEFAULT_MAX_ACCOUNT_CONCURRENCY,
    ) -> None:
        """Run the MCP server over standard input and output."""
        _run_mcp(
            command_config(state_path, browser_profile_path, namespace, max_account_concurrency),
            mcp_runner=selected.mcp_runner,
        )

    @command_app.command("login-status")
    def login_status_command(  # pyright: ignore[reportUnusedFunction]
        state_path: _StatePath = _DEFAULT_STATE_PATH,
        browser_profile_path: _BrowserProfilePath = None,
        namespace: _Namespace = _DEFAULT_NAMESPACE,
        max_account_concurrency: _MaxAccountConcurrency = _DEFAULT_MAX_ACCOUNT_CONCURRENCY,
    ) -> None:
        """Report the current login status."""
        _run_status(
            command_config(state_path, browser_profile_path, namespace, max_account_concurrency),
            lambda system: system.login_status(),
            client_factory=selected.client_factory,
        )

    @command_app.command("establish-session")
    def establish_session_command(  # pyright: ignore[reportUnusedFunction]
        state_path: _StatePath = _DEFAULT_STATE_PATH,
        browser_profile_path: _BrowserProfilePath = None,
        namespace: _Namespace = _DEFAULT_NAMESPACE,
        max_account_concurrency: _MaxAccountConcurrency = _DEFAULT_MAX_ACCOUNT_CONCURRENCY,
    ) -> None:
        """Attempt to establish an authenticated session."""
        _run_status(
            command_config(state_path, browser_profile_path, namespace, max_account_concurrency),
            lambda system: system.establish_session(),
            client_factory=selected.client_factory,
        )

    @command_app.command("health")
    def health_command(  # pyright: ignore[reportUnusedFunction]
        state_path: _StatePath = _DEFAULT_STATE_PATH,
        browser_profile_path: _BrowserProfilePath = None,
        namespace: _Namespace = _DEFAULT_NAMESPACE,
        max_account_concurrency: _MaxAccountConcurrency = _DEFAULT_MAX_ACCOUNT_CONCURRENCY,
    ) -> None:
        """Report component and authentication health."""
        _run_status(
            command_config(state_path, browser_profile_path, namespace, max_account_concurrency),
            lambda system: system.health(),
            client_factory=selected.client_factory,
        )

    @command_app.command("capabilities")
    def capabilities_command(  # pyright: ignore[reportUnusedFunction]
        state_path: _StatePath = _DEFAULT_STATE_PATH,
        browser_profile_path: _BrowserProfilePath = None,
        namespace: _Namespace = _DEFAULT_NAMESPACE,
        max_account_concurrency: _MaxAccountConcurrency = _DEFAULT_MAX_ACCOUNT_CONCURRENCY,
    ) -> None:
        """Report the configured feature contract."""
        _run_status(
            command_config(state_path, browser_profile_path, namespace, max_account_concurrency),
            lambda system: system.capabilities(),
            client_factory=selected.client_factory,
        )

    return command_app


app: typer.Typer = create_app()


if __name__ == "__main__":
    app()  # pragma: no cover
