# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import final
from uuid import uuid4

import pytest

from chatgpt_ui_mcp import ChatGPTUI as RootChatGPTUI
from chatgpt_ui_mcp import ChatGPTUIConfig as RootChatGPTUIConfig
from chatgpt_ui_mcp.adapters.degraded import UnavailableAuthenticationProvider
from chatgpt_ui_mcp.adapters.degraded import degraded_component_status_providers
from chatgpt_ui_mcp.application.authentication import AuthenticationService
from chatgpt_ui_mcp.application.services import ConversationService
from chatgpt_ui_mcp.application.services import JobService
from chatgpt_ui_mcp.application.services import PromptService
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.sdk import ChatGPTUI as SDKChatGPTUI
from chatgpt_ui_mcp.sdk import ClientLifecycleError as ExportedClientLifecycleError
from chatgpt_ui_mcp.sdk.client import ChatGPTUI
from chatgpt_ui_mcp.sdk.client import ClientComponents
from chatgpt_ui_mcp.sdk.config import ChatGPTUIConfig
from chatgpt_ui_mcp.sdk.exceptions import ChatGPTUIError
from chatgpt_ui_mcp.sdk.exceptions import ClientAlreadyStartedError
from chatgpt_ui_mcp.sdk.exceptions import ClientClosedError
from chatgpt_ui_mcp.sdk.exceptions import ClientNotStartedError
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.models import ComponentName
from chatgpt_ui_mcp.sdk.models import HealthStatus
from chatgpt_ui_mcp.sdk.models import LoginState
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition
from chatgpt_ui_mcp.sdk.services import Conversations
from chatgpt_ui_mcp.sdk.services import Jobs
from chatgpt_ui_mcp.sdk.services import Prompts
from chatgpt_ui_mcp.sdk.system import System


if TYPE_CHECKING:
    from pathlib import Path

    from chatgpt_ui_mcp.application.models import Conversation
    from chatgpt_ui_mcp.application.models import CreateJobResult
    from chatgpt_ui_mcp.application.models import JobSnapshot
    from chatgpt_ui_mcp.application.models import PromptCommand
    from chatgpt_ui_mcp.application.models import PromptResult


_NOW = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)
_POLL_INTERVAL = timedelta(milliseconds=250)
_JOB_LIFETIME = timedelta(minutes=15)
_SHUTDOWN_GRACE = timedelta(seconds=30)
_AWARE_CLOCK_ERROR = "component clock must return timezone-aware time"
_CORRELATION_ID = CorrelationId(uuid4())


def test_client_public_exports() -> None:
    assert RootChatGPTUI is ChatGPTUI
    assert SDKChatGPTUI is ChatGPTUI
    assert RootChatGPTUIConfig is ChatGPTUIConfig
    assert issubclass(ExportedClientLifecycleError, ChatGPTUIError)


@final
class FixedClock:
    def __init__(self, now: datetime = _NOW) -> None:
        """Create a clock fixed at one test instant."""
        self.current: datetime = now

    def now(self) -> datetime:
        return self.current

    async def sleep(self, duration: timedelta) -> None:
        self.current += duration


@final
class DeterministicIdentifiers:
    def new_job_id(self) -> JobId:
        return JobId(uuid4())

    def new_conversation_id(self) -> ConversationId:
        return ConversationId(uuid4())

    def new_execution_id(self) -> ExecutionId:
        return ExecutionId(uuid4())

    def new_lease_id(self) -> LeaseId:
        return LeaseId(uuid4())

    def new_correlation_id(self) -> CorrelationId:
        return CorrelationId(uuid4())


@final
class RecordingStore:
    def __init__(
        self,
        events: list[str],
        *,
        fail_at: str | None = None,
        migration_gate: tuple[asyncio.Event, asyncio.Event] | None = None,
    ) -> None:
        """Create a lifecycle store with selectable startup failure."""
        self.events: list[str] = events
        self.fail_at: str | None = fail_at
        self.migration_gate: tuple[asyncio.Event, asyncio.Event] | None = migration_gate
        self.recovered_at: datetime | None = None

    async def open(self) -> None:
        self._record("open")

    async def migrate(self) -> None:
        self._record("migrate")
        if self.migration_gate is not None:
            started, release = self.migration_gate
            started.set()
            _ = await release.wait()

    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        self.recovered_at = at
        self._record("recover")
        return ()

    async def close(self) -> None:
        self._record("close")

    async def resume_login_required_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        del at
        return ()

    async def create_conversation(
        self,
        conversation_id: ConversationId,
        *,
        at: datetime,
    ) -> Conversation:
        raise AssertionError((conversation_id, at))

    async def get_conversation(
        self,
        conversation_id: ConversationId,
    ) -> Conversation | None:
        raise AssertionError(conversation_id)

    async def create_or_get_job(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None,
        new_conversation_id: ConversationId | None,
        job_id: JobId,
        correlation_id: CorrelationId,
        created_at: datetime,
        expires_at: datetime,
    ) -> CreateJobResult:
        raise AssertionError(
            (
                command,
                conversation_id,
                new_conversation_id,
                job_id,
                correlation_id,
                created_at,
                expires_at,
            ),
        )

    async def get_job(self, job_id: JobId) -> JobSnapshot | None:
        raise AssertionError(job_id)

    async def get_result(self, job_id: JobId) -> PromptResult | None:
        raise AssertionError(job_id)

    async def request_cancellation(
        self,
        job_id: JobId,
        *,
        at: datetime,
    ) -> JobSnapshot:
        raise AssertionError((job_id, at))

    def _record(self, event: str) -> None:
        self.events.append(event)
        if self.fail_at == event:
            raise RuntimeError(f"{event} failed")


@final
class RecordingRuntime:
    def __init__(
        self,
        events: list[str],
        *,
        fail_start: bool = False,
        fail_shutdown: bool = False,
    ) -> None:
        """Create a runtime with selectable lifecycle failures."""
        self.events: list[str] = events
        self.fail_start: bool = fail_start
        self.fail_shutdown: bool = fail_shutdown
        self.shutdown_timeout: timedelta | None = None
        self.notifications: int = 0

    async def start(self) -> None:
        self.events.append("start")
        if self.fail_start:
            raise RuntimeError("start failed")

    def notify_work(self) -> None:
        self.notifications += 1

    async def shutdown(self, timeout: timedelta) -> None:
        self.shutdown_timeout = timeout
        self.events.append("shutdown")
        if self.fail_shutdown:
            raise RuntimeError("shutdown failed")


@final
class ReadySubmission:
    async def ensure_ready(self) -> None:
        """Confirm submission readiness."""


def _config(tmp_path: Path) -> ChatGPTUIConfig:
    return ChatGPTUIConfig.local(
        state_path=tmp_path / "state.db",
        shutdown_grace=_SHUTDOWN_GRACE,
    )


def _components(
    events: list[str],
    *,
    store_failure: str | None = None,
    runtime_start_failure: bool = False,
    runtime_shutdown_failure: bool = False,
    clock: FixedClock | None = None,
    migration_gate: tuple[asyncio.Event, asyncio.Event] | None = None,
) -> tuple[ClientComponents, RecordingStore, RecordingRuntime]:
    resolved_clock = clock or FixedClock()
    ids = DeterministicIdentifiers()
    store = RecordingStore(
        events,
        fail_at=store_failure,
        migration_gate=migration_gate,
    )
    runtime = RecordingRuntime(
        events,
        fail_start=runtime_start_failure,
        fail_shutdown=runtime_shutdown_failure,
    )
    components = ClientComponents(
        store=store,
        runtime=runtime,
        prompts=PromptService(
            store,
            resolved_clock,
            ids,
            _JOB_LIFETIME,
            runtime.notify_work,
            ReadySubmission(),
        ),
        jobs=JobService(store, resolved_clock, _POLL_INTERVAL),
        conversations=ConversationService(store, resolved_clock, ids),
        ids=ids,
        clock=resolved_clock,
        authentication=AuthenticationService(
            UnavailableAuthenticationProvider(resolved_clock),
            store,
            resolved_clock,
            runtime.notify_work,
        ),
        component_status_providers=degraded_component_status_providers(),
    )
    return components, store, runtime


def test_context_manager_starts_recovers_publishes_and_closes_in_order(
    tmp_path: Path,
) -> None:
    async def scenario() -> tuple[list[str], datetime | None, timedelta | None]:
        events: list[str] = []
        components, store, runtime = _components(events)
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        async with client as entered:
            assert entered is client
            assert isinstance(client.jobs, Jobs)
            assert isinstance(client.prompts, Prompts)
            assert isinstance(client.conversations, Conversations)
            assert isinstance(client.system, System)
            assert events == ["open", "migrate", "recover", "start"]
        return events, store.recovered_at, runtime.shutdown_timeout

    events, recovered_at, shutdown_timeout = asyncio.run(scenario())

    assert events == ["open", "migrate", "recover", "start", "shutdown", "close"]
    assert recovered_at == _NOW
    assert shutdown_timeout == _SHUTDOWN_GRACE


def test_service_access_requires_active_client(tmp_path: Path) -> None:
    async def scenario() -> None:
        components, _store, _runtime = _components([])
        client = ChatGPTUI._from_components(
            _config(tmp_path),
            components,
            _correlation_id_supplier=lambda: _CORRELATION_ID,
        )
        with pytest.raises(ClientNotStartedError) as captured:
            _ = client.prompts
        assert isinstance(captured.value, ChatGPTUIError)
        assert captured.value.error.code is PublicErrorCode.INVALID_REQUEST
        assert captured.value.error.retry is RetryDisposition.NEVER
        assert captured.value.error.correlation_id == _CORRELATION_ID
        with pytest.raises(ClientNotStartedError):
            _ = client.jobs
        with pytest.raises(ClientNotStartedError):
            _ = client.conversations
        with pytest.raises(ClientNotStartedError):
            _ = client.system
        _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        with pytest.raises(ClientClosedError):
            _ = client.prompts
        with pytest.raises(ClientClosedError):
            _ = client.jobs
        with pytest.raises(ClientClosedError):
            _ = client.conversations
        with pytest.raises(ClientClosedError):
            _ = client.system

    asyncio.run(scenario())


def test_double_entry_and_reentry_raise_explicit_lifecycle_errors(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        components, _store, _runtime = _components([])
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        _ = await client.__aenter__()
        with pytest.raises(ClientAlreadyStartedError):
            _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        with pytest.raises(ClientClosedError):
            _ = await client.__aenter__()

    asyncio.run(scenario())


def test_repeated_exit_is_harmless(tmp_path: Path) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        components, _store, _runtime = _components(events)
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        await client.__aexit__(None, None, None)
        return events

    assert asyncio.run(scenario()) == [
        "open",
        "migrate",
        "recover",
        "start",
        "shutdown",
        "close",
    ]


@pytest.mark.parametrize(
    ("failure", "runtime_failure", "expected_events"),
    [
        ("open", False, ["open"]),
        ("migrate", False, ["open", "migrate", "close"]),
        ("recover", False, ["open", "migrate", "recover", "close"]),
        (None, True, ["open", "migrate", "recover", "start", "close"]),
    ],
)
def test_startup_failure_unwinds_only_started_resources(
    tmp_path: Path,
    failure: str | None,
    runtime_failure: bool,
    expected_events: list[str],
) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        components, _store, _runtime = _components(
            events,
            store_failure=failure,
            runtime_start_failure=runtime_failure,
        )
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        with pytest.raises(RuntimeError):
            _ = await client.__aenter__()
        with pytest.raises(ClientClosedError):
            _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        return events

    assert asyncio.run(scenario()) == expected_events


def test_async_component_factory_is_deferred_until_entry(tmp_path: Path) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        components, _store, _runtime = _components(events)

        async def factory(config: ChatGPTUIConfig) -> ClientComponents:
            assert config == _config(tmp_path)
            events.append("assemble")
            return components

        client = ChatGPTUI(_config(tmp_path), _component_factory=factory)
        assert events == []
        _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        return events

    assert asyncio.run(scenario()) == [
        "assemble",
        "open",
        "migrate",
        "recover",
        "start",
        "shutdown",
        "close",
    ]


def test_concurrent_entry_while_starting_fails_immediately(tmp_path: Path) -> None:
    async def scenario() -> tuple[list[str], PublicErrorCode]:
        events: list[str] = []
        components, _store, _runtime = _components(events)
        factory_started = asyncio.Event()
        release_factory = asyncio.Event()

        async def factory(_config: ChatGPTUIConfig) -> ClientComponents:
            events.append("assemble")
            factory_started.set()
            _ = await release_factory.wait()
            return components

        client = ChatGPTUI(
            _config(tmp_path),
            _component_factory=factory,
            _correlation_id_supplier=lambda: _CORRELATION_ID,
        )
        first_entry = asyncio.create_task(client.__aenter__())
        _ = await factory_started.wait()
        with pytest.raises(ClientAlreadyStartedError) as captured:
            _ = await client.__aenter__()
        with pytest.raises(ClientNotStartedError):
            _ = client.jobs
        release_factory.set()
        _ = await first_entry
        await client.__aexit__(None, None, None)
        return events, captured.value.error.code

    events, code = asyncio.run(scenario())

    assert events == [
        "assemble",
        "open",
        "migrate",
        "recover",
        "start",
        "shutdown",
        "close",
    ]
    assert code is PublicErrorCode.INVALID_REQUEST


def test_default_factory_starts_degraded_sqlite_client(tmp_path: Path) -> None:
    async def scenario() -> tuple[LoginState, HealthStatus, tuple[ComponentName, ...]]:
        client = ChatGPTUI(
            _config(tmp_path),
            _correlation_id_supplier=lambda: _CORRELATION_ID,
        )
        async with client:
            login = await client.system.login_status()
            health = await client.system.health()
            return (
                login.state,
                health.overall,
                tuple(component.component for component in health.components),
            )

    login_state, overall, components = asyncio.run(scenario())

    assert login_state is LoginState.UNAVAILABLE
    assert overall is HealthStatus.UNHEALTHY
    assert components == tuple(ComponentName)
    assert _config(tmp_path).state_path.is_file()


def test_component_factory_failure_closes_one_shot_client(tmp_path: Path) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []

        def factory(_config: ChatGPTUIConfig) -> ClientComponents:
            events.append("assemble")
            raise RuntimeError("assembly failed")

        client = ChatGPTUI(_config(tmp_path), _component_factory=factory)
        with pytest.raises(RuntimeError):
            _ = await client.__aenter__()
        with pytest.raises(ClientClosedError):
            _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        return events

    assert asyncio.run(scenario()) == ["assemble"]


def test_startup_cancellation_unwinds_once_and_closes(tmp_path: Path) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        migration_started = asyncio.Event()
        release_migration = asyncio.Event()
        components, _store, _runtime = _components(
            events,
            migration_gate=(migration_started, release_migration),
        )
        client = ChatGPTUI._from_components(
            _config(tmp_path),
            components,
            _correlation_id_supplier=lambda: _CORRELATION_ID,
        )
        startup = asyncio.create_task(client.__aenter__())
        _ = await migration_started.wait()
        _ = startup.cancel()
        with pytest.raises(asyncio.CancelledError):
            _ = await startup
        with pytest.raises(ClientClosedError):
            _ = await client.__aenter__()
        await client.__aexit__(None, None, None)
        return events

    assert asyncio.run(scenario()) == ["open", "migrate", "close"]


def test_naive_component_clock_fails_before_recovery_and_closes_store(
    tmp_path: Path,
) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        components, _store, _runtime = _components(
            events,
            clock=FixedClock(_NOW.replace(tzinfo=None)),
        )
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        with pytest.raises(ValueError, match=_AWARE_CLOCK_ERROR):
            _ = await client.__aenter__()
        return events

    assert asyncio.run(scenario()) == ["open", "migrate", "close"]


def test_shutdown_failure_still_closes_store_and_marks_client_closed(
    tmp_path: Path,
) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []
        components, _store, _runtime = _components(
            events,
            runtime_shutdown_failure=True,
        )
        client = ChatGPTUI._from_components(_config(tmp_path), components)
        _ = await client.__aenter__()
        with pytest.raises(RuntimeError):
            await client.__aexit__(None, None, None)
        await client.__aexit__(None, None, None)
        with pytest.raises(ClientClosedError):
            _ = client.jobs
        return events

    assert asyncio.run(scenario()) == [
        "open",
        "migrate",
        "recover",
        "start",
        "shutdown",
        "close",
    ]


def test_missing_active_facade_raises_structured_internal_error(
    tmp_path: Path,
) -> None:
    async def scenario() -> InternalError:
        components, _store, _runtime = _components([])
        client = ChatGPTUI._from_components(
            _config(tmp_path),
            components,
            _correlation_id_supplier=lambda: _CORRELATION_ID,
        )
        _ = await client.__aenter__()
        client._jobs = None
        with pytest.raises(InternalError) as captured:
            _ = client.jobs
        await client.__aexit__(None, None, None)
        return captured.value

    error = asyncio.run(scenario()).error

    assert error.code is PublicErrorCode.INTERNAL_ERROR
    assert error.retry is RetryDisposition.NEVER
    assert error.correlation_id == _CORRELATION_ID


def test_exit_before_entry_closes_without_assembling(tmp_path: Path) -> None:
    async def scenario() -> list[str]:
        events: list[str] = []

        def factory(_config: ChatGPTUIConfig) -> ClientComponents:
            events.append("assemble")
            return _components(events)[0]

        client = ChatGPTUI(_config(tmp_path), _component_factory=factory)
        await client.__aexit__(None, None, None)
        with pytest.raises(ClientClosedError):
            _ = await client.__aenter__()
        return events

    assert asyncio.run(scenario()) == []
