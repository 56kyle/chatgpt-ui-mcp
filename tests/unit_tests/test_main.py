"""CLI contract tests."""

from __future__ import annotations

import json
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import cast
from typing import final
from uuid import UUID

import pytest
from platformdirs import PlatformDirs
from typer.main import get_command
from typer.testing import CliRunner
from typing_extensions import override

from chatgpt_ui_mcp import __main__
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.sdk import Capabilities
from chatgpt_ui_mcp.sdk import ChatGPTUIConfig
from chatgpt_ui_mcp.sdk import ChatGPTUIError
from chatgpt_ui_mcp.sdk import ComponentHealth
from chatgpt_ui_mcp.sdk import ComponentName
from chatgpt_ui_mcp.sdk import ComponentStatus
from chatgpt_ui_mcp.sdk import Health
from chatgpt_ui_mcp.sdk import HealthStatus
from chatgpt_ui_mcp.sdk import LoginResult
from chatgpt_ui_mcp.sdk import LoginState
from chatgpt_ui_mcp.sdk import LoginStatus
from chatgpt_ui_mcp.sdk import PublicError
from chatgpt_ui_mcp.sdk import PublicErrorCode
from chatgpt_ui_mcp.sdk import RetryDisposition


if TYPE_CHECKING:
    from pathlib import Path
    from types import TracebackType

    import click
    import typer
    from pydantic import BaseModel


_NOW = datetime(2026, 7, 29, 12, tzinfo=timezone.utc)
_CORRELATION_ID = CorrelationId(UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"))
_COMMANDS = ("mcp", "login-status", "establish-session", "health", "capabilities")
_OPTIONS = ("--state-path", "--browser-profile-path", "--namespace", "--max-account-concurrency")


def _error() -> PublicError:
    return PublicError(
        code=PublicErrorCode.DEPENDENCY_UNAVAILABLE,
        message="Browser support is unavailable.",
        retry=RetryDisposition.RETRY,
        correlation_id=_CORRELATION_ID,
    )


def _login_status() -> LoginStatus:
    return LoginStatus(state=LoginState.UNAVAILABLE, checked_at=_NOW, error=_error())


def _health() -> Health:
    components = tuple(
        ComponentHealth(
            component=component,
            status=ComponentStatus.UNAVAILABLE
            if component is ComponentName.AUTHENTICATION
            else ComponentStatus.HEALTHY,
            message="Browser support is unavailable." if component is ComponentName.AUTHENTICATION else None,
        )
        for component in ComponentName
    )
    return Health(
        overall=HealthStatus.UNHEALTHY,
        components=components,
        login=_login_status(),
        checked_at=_NOW,
    )


def _capabilities() -> Capabilities:
    return Capabilities(
        package_version="0.0.0",
        max_account_concurrency=3,
        supports_managed_conversations=True,
        supports_cancellation=True,
        supports_mcp_tasks=False,
        job_states=tuple(JobState),
        default_wait_timeout=timedelta(minutes=5),
    )


@final
class _FakeSystem:
    def __init__(self, failure: ChatGPTUIError | None = None) -> None:
        self.failure = failure
        self.calls: list[str] = []

    def _raise_failure(self) -> None:
        if self.failure is not None:
            raise self.failure

    async def login_status(self) -> LoginStatus:
        self.calls.append("login-status")
        self._raise_failure()
        return _login_status()

    async def establish_session(self) -> LoginResult:
        self.calls.append("establish-session")
        self._raise_failure()
        return LoginResult(status=_login_status())

    async def health(self) -> Health:
        self.calls.append("health")
        self._raise_failure()
        return _health()

    async def capabilities(self) -> Capabilities:
        self.calls.append("capabilities")
        self._raise_failure()
        return _capabilities()


@final
class _FakeClient:
    def __init__(self, system: _FakeSystem) -> None:
        self.system = system


@final
class _FakeClientContext(AbstractAsyncContextManager[_FakeClient]):
    def __init__(self, owner: _RecordingClientFactory) -> None:
        self._owner = owner

    @override
    async def __aenter__(self) -> _FakeClient:
        self._owner.entries += 1
        return _FakeClient(self._owner.system)

    @override
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc_type, exc_value, traceback
        self._owner.exits += 1


@final
class _RecordingClientFactory:
    def __init__(self, system: _FakeSystem) -> None:
        self.system = system
        self.configs: list[ChatGPTUIConfig] = []
        self.entries = 0
        self.exits = 0

    def __call__(self, config: ChatGPTUIConfig) -> AbstractAsyncContextManager[_FakeClient]:
        self.configs.append(config)
        return _FakeClientContext(self)


@final
class _RecordingMCPRunner:
    def __init__(self, failure: ChatGPTUIError | None = None) -> None:
        self.failure = failure
        self.configs: list[ChatGPTUIConfig] = []

    async def __call__(self, config: ChatGPTUIConfig) -> None:
        self.configs.append(config)
        if self.failure is not None:
            raise self.failure


def _app(
    *,
    system: _FakeSystem | None = None,
    mcp_runner: _RecordingMCPRunner | None = None,
) -> tuple[typer.Typer, _RecordingClientFactory, _RecordingMCPRunner]:
    selected_system = system or _FakeSystem()
    client_factory = _RecordingClientFactory(selected_system)

    selected_mcp = mcp_runner or _RecordingMCPRunner()
    app = __main__.create_app(
        __main__.CLIApplicationDependencies(client_factory=client_factory, mcp_runner=selected_mcp),
    )
    return app, client_factory, selected_mcp


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


def test_create_app_registers_exact_command_catalog() -> None:
    app, _, _ = _app()
    assert tuple(command.name for command in app.registered_commands) == _COMMANDS


@pytest.mark.parametrize("command", _COMMANDS)
def test_commands_expose_common_options(command: str, runner: CliRunner) -> None:
    app, client_factory, mcp_runner = _app()
    result = runner.invoke(app, [command, "--help"])
    command_group = cast("click.Group", cast("object", get_command(app)))
    parameter_names = {parameter.name for parameter in command_group.commands[command].params}
    assert result.exit_code == 0
    assert parameter_names == {option.removeprefix("--").replace("-", "_") for option in _OPTIONS}
    assert client_factory.configs == []
    assert mcp_runner.configs == []


def test_default_state_path_uses_application_data_directory() -> None:
    expected_parent = PlatformDirs(appname="chatgpt-ui-mcp", appauthor=False).user_data_path.resolve()
    assert __main__.default_state_path() == expected_parent / "state.db"


def test_build_config_preserves_values_and_sdk_browser_default(tmp_path: Path) -> None:
    state_path = tmp_path / "state.db"
    expected_browser_path = ChatGPTUIConfig.local(state_path=state_path).browser_profile_path
    config = __main__.build_config(
        state_path=state_path,
        browser_profile_path=None,
        namespace="custom",
        max_account_concurrency=4,
    )
    assert config.state_path == state_path.resolve()
    assert config.browser_profile_path == expected_browser_path
    assert config.namespace == "custom"
    assert config.max_account_concurrency == 4


def test_mcp_uses_default_config_without_stdout(runner: CliRunner) -> None:
    app, client_factory, mcp_runner = _app()
    result = runner.invoke(app, ["mcp"])
    assert result.exit_code == 0
    assert result.stdout == ""
    assert result.stderr == ""
    assert client_factory.configs == []
    assert len(mcp_runner.configs) == 1
    assert mcp_runner.configs[0].state_path == __main__.default_state_path()
    assert mcp_runner.configs[0].namespace == "default"
    assert mcp_runner.configs[0].max_account_concurrency == 1


def test_mcp_converts_explicit_options(runner: CliRunner, tmp_path: Path) -> None:
    app, _, mcp_runner = _app()
    state_path = tmp_path / "custom.db"
    browser_path = tmp_path / "browser"
    result = runner.invoke(
        app,
        [
            "mcp",
            "--state-path",
            str(state_path),
            "--browser-profile-path",
            str(browser_path),
            "--namespace",
            "tenant",
            "--max-account-concurrency",
            "3",
        ],
    )
    assert result.exit_code == 0
    assert mcp_runner.configs == [
        __main__.build_config(
            state_path=state_path,
            browser_profile_path=browser_path,
            namespace="tenant",
            max_account_concurrency=3,
        ),
    ]


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        ("login-status", _login_status()),
        ("establish-session", LoginResult(status=_login_status())),
        ("health", _health()),
        ("capabilities", _capabilities()),
    ],
)
def test_status_commands_emit_model_json(
    command: str,
    expected: BaseModel,
    runner: CliRunner,
) -> None:
    app, _, _ = _app()
    result = runner.invoke(app, [command])
    assert result.exit_code == 0
    assert json.loads(result.stdout) == json.loads(expected.model_dump_json())
    assert result.stderr == ""


@pytest.mark.parametrize("command", ["login-status", "establish-session", "health", "capabilities"])
def test_status_commands_dispatch(command: str, runner: CliRunner) -> None:
    system = _FakeSystem()
    app, _, _ = _app(system=system)
    result = runner.invoke(app, [command])
    assert result.exit_code == 0
    assert system.calls == [command]


@pytest.mark.parametrize("command", ["login-status", "establish-session", "health", "capabilities"])
def test_status_commands_own_lifespan(command: str, runner: CliRunner) -> None:
    app, client_factory, _ = _app()
    result = runner.invoke(app, [command])
    assert result.exit_code == 0
    assert client_factory.entries == 1
    assert client_factory.exits == 1


@pytest.mark.parametrize("command", ["login-status", "establish-session", "health", "capabilities"])
def test_status_commands_emit_controlled_errors(
    command: str,
    runner: CliRunner,
) -> None:
    failure = ChatGPTUIError(_error())
    app, client_factory, _ = _app(system=_FakeSystem(failure))
    result = runner.invoke(app, [command])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert json.loads(result.stderr) == json.loads(failure.error.model_dump_json())
    assert client_factory.entries == 1
    assert client_factory.exits == 1


def test_mcp_emits_controlled_error_without_stdout(runner: CliRunner) -> None:
    failure = ChatGPTUIError(_error())
    mcp_runner = _RecordingMCPRunner(failure)
    app, client_factory, _ = _app(mcp_runner=mcp_runner)
    result = runner.invoke(app, ["mcp"])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert json.loads(result.stderr) == json.loads(failure.error.model_dump_json())
    assert client_factory.configs == []
    assert len(mcp_runner.configs) == 1


@pytest.mark.parametrize(
    "arguments",
    [
        ["mcp", "--max-account-concurrency", "0"],
        ["mcp", "--namespace", " "],
    ],
)
def test_validation_exits_two_without_runtime(
    arguments: list[str],
    runner: CliRunner,
) -> None:
    app, client_factory, mcp_runner = _app()
    result = runner.invoke(app, arguments)
    assert result.exit_code == 2
    assert result.stdout == ""
    assert client_factory.configs == []
    assert mcp_runner.configs == []


def test_help_does_not_construct_runtime(runner: CliRunner) -> None:
    app, client_factory, mcp_runner = _app()
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert client_factory.configs == []
    assert mcp_runner.configs == []
