"""Module containing the lifecycle-owning client for the chatgpt_ui_mcp package."""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import final
from uuid import uuid4

from chatgpt_ui_mcp.adapters.degraded import UnavailableAuthenticationProvider
from chatgpt_ui_mcp.adapters.degraded import UnavailableSubmissionReadiness
from chatgpt_ui_mcp.adapters.degraded import degraded_component_status_providers
from chatgpt_ui_mcp.adapters.persistence.exceptions import IncompatibleMigrationHistoryError
from chatgpt_ui_mcp.adapters.persistence.exceptions import MigrationExecutionError
from chatgpt_ui_mcp.adapters.persistence.exceptions import StorageUnavailableError
from chatgpt_ui_mcp.adapters.persistence.sqlite import SQLiteOrchestrationStore
from chatgpt_ui_mcp.adapters.system import SystemClock
from chatgpt_ui_mcp.adapters.system import UUIDIdentifierFactory
from chatgpt_ui_mcp.application.authentication import AuthenticationService
from chatgpt_ui_mcp.application.services import ConversationService
from chatgpt_ui_mcp.application.services import JobService
from chatgpt_ui_mcp.application.services import PromptService
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.runtime.supervisor import DormantPromptRuntime
from chatgpt_ui_mcp.sdk.exceptions import ClientAlreadyStartedError
from chatgpt_ui_mcp.sdk.exceptions import ClientClosedError
from chatgpt_ui_mcp.sdk.exceptions import ClientNotStartedError
from chatgpt_ui_mcp.sdk.exceptions import DependencyUnavailableError
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.exceptions import WorkerUnavailableError
from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition
from chatgpt_ui_mcp.sdk.services import Conversations
from chatgpt_ui_mcp.sdk.services import Jobs
from chatgpt_ui_mcp.sdk.services import Prompts
from chatgpt_ui_mcp.sdk.system import System


_LOGGER = logging.getLogger(__name__)
_LOCAL_SCHEMA_INCOMPATIBLE_MESSAGE = "The local state schema is incompatible."
_LOCAL_STORAGE_UNAVAILABLE_MESSAGE = "Local state storage is unavailable."
_RUNTIME_UNAVAILABLE_MESSAGE = "The prompt runtime could not start."
_STARTUP_INTERNAL_MESSAGE = "The SDK could not start."


if TYPE_CHECKING:
    from collections.abc import Awaitable
    from collections.abc import Callable
    from datetime import datetime
    from datetime import timedelta
    from types import TracebackType

    from chatgpt_ui_mcp.application.ports import Clock
    from chatgpt_ui_mcp.application.ports import IdentifierFactory
    from chatgpt_ui_mcp.application.status import ComponentStatusProvider
    from chatgpt_ui_mcp.orchestration.identifiers import JobId
    from chatgpt_ui_mcp.sdk.config import ChatGPTUIConfig


class _StoreLifecycle(Protocol):
    async def open(self) -> None: ...

    async def migrate(self) -> None: ...

    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]: ...

    async def close(self) -> None: ...


class _RuntimeLifecycle(Protocol):
    async def start(self) -> None: ...

    def notify_work(self) -> None: ...

    async def shutdown(self, timeout: timedelta) -> None: ...


@dataclass(frozen=True)
class ClientComponents:
    """SDK-owned components assembled for one client lifecycle."""

    store: _StoreLifecycle
    runtime: _RuntimeLifecycle
    prompts: PromptService
    jobs: JobService
    conversations: ConversationService
    ids: IdentifierFactory
    clock: Clock
    authentication: AuthenticationService
    component_status_providers: tuple[ComponentStatusProvider, ...]


class _ComponentFactory(Protocol):
    def __call__(
        self,
        config: ChatGPTUIConfig,
        /,
    ) -> ClientComponents | Awaitable[ClientComponents]: ...


class _ClientState(str, Enum):
    CREATED = "CREATED"
    STARTING = "STARTING"
    STARTED = "STARTED"
    CLOSED = "CLOSED"


class _StartupPhase(str, Enum):
    ASSEMBLING = "ASSEMBLING"
    OPENING_STORE = "OPENING_STORE"
    MIGRATING_STORE = "MIGRATING_STORE"
    VALIDATING_COMPONENTS = "VALIDATING_COMPONENTS"
    RECOVERING_STORE = "RECOVERING_STORE"
    STARTING_RUNTIME = "STARTING_RUNTIME"
    PUBLISHING_SERVICES = "PUBLISHING_SERVICES"


def _new_correlation_id() -> CorrelationId:
    return CorrelationId(uuid4())


@final
class ChatGPTUI:
    """Own one configured local SDK runtime and its public service facades."""

    def __init__(
        self,
        config: ChatGPTUIConfig,
        *,
        _component_factory: _ComponentFactory | None = None,
        _correlation_id_supplier: Callable[[], CorrelationId] | None = None,
    ) -> None:
        """Create a client whose local resources are assembled on entry."""
        self._config: ChatGPTUIConfig = config
        self._component_factory: _ComponentFactory | None = _component_factory
        self._correlation_id_supplier: Callable[[], CorrelationId] = _correlation_id_supplier or _new_correlation_id
        self._state: _ClientState = _ClientState.CREATED
        self._components: ClientComponents | None = None
        self._jobs: Jobs | None = None
        self._prompts: Prompts | None = None
        self._conversations: Conversations | None = None
        self._system: System | None = None

    @classmethod
    def _from_components(  # pyright: ignore[reportUnusedFunction]
        cls,
        config: ChatGPTUIConfig,
        components: ClientComponents,
        *,
        _correlation_id_supplier: Callable[[], CorrelationId] | None = None,
    ) -> ChatGPTUI:
        """Create a client that owns deterministic preassembled components."""
        return cls(
            config,
            _component_factory=lambda _config: components,
            _correlation_id_supplier=_correlation_id_supplier,
        )

    async def __aenter__(self) -> ChatGPTUI:
        """Start owned resources and publish the SDK service facades."""
        self._require_enterable()
        self._state = _ClientState.STARTING
        components: ClientComponents | None = None
        store_opened: bool = False
        runtime_cleanup_required: bool = False
        phase: _StartupPhase = _StartupPhase.ASSEMBLING
        try:
            components = await self._assemble_components()
            phase = _StartupPhase.OPENING_STORE
            await components.store.open()
            store_opened = True
            phase = _StartupPhase.MIGRATING_STORE
            await components.store.migrate()
            phase = _StartupPhase.VALIDATING_COMPONENTS
            now: datetime = components.clock.now()
            if now.tzinfo is None or now.utcoffset() is None:
                raise ValueError("component clock must return timezone-aware time")
            phase = _StartupPhase.RECOVERING_STORE
            _ = await components.store.recover_expired_leases(at=now)
            phase = _StartupPhase.STARTING_RUNTIME
            runtime_cleanup_required = True
            await components.runtime.start()
            phase = _StartupPhase.PUBLISHING_SERVICES
            jobs: Jobs = Jobs(components.jobs, components.ids)
            prompts: Prompts = Prompts(components.prompts, jobs, components.ids)
            conversations: Conversations = Conversations(
                components.conversations,
                prompts,
                components.ids,
            )
            system: System = System(
                components.authentication,
                components.component_status_providers,
                components.ids,
                components.clock,
                max_account_concurrency=self._config.max_account_concurrency,
                default_wait_timeout=self._config.default_wait_timeout,
            )
        except BaseException as error:
            if components is not None:
                await self._unwind_startup(
                    components,
                    store_opened=store_opened,
                    runtime_cleanup_required=runtime_cleanup_required,
                )
            self._state = _ClientState.CLOSED
            if not isinstance(error, Exception):
                raise
            mapped_error: DependencyUnavailableError | WorkerUnavailableError | InternalError = (
                self._map_startup_failure(error, phase)
            )
            raise mapped_error from error

        self._components = components
        self._jobs = jobs
        self._prompts = prompts
        self._conversations = conversations
        self._system = system
        self._state = _ClientState.STARTED
        return self

    async def __aexit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Shut down and close owned resources in dependency order."""
        del exception_type, exception, traceback
        if self._state is _ClientState.CLOSED:
            return
        if self._state is _ClientState.CREATED:
            self._state = _ClientState.CLOSED
            return

        components: ClientComponents = self._active_components()
        try:
            await components.runtime.shutdown(self._config.shutdown_grace)
        finally:
            try:
                await components.store.close()
            finally:
                self._state = _ClientState.CLOSED
                self._components = None
                self._jobs = None
                self._prompts = None
                self._conversations = None
                self._system = None

    @property
    def prompts(self) -> Prompts:
        """Return the active prompt facade."""
        self._require_service_access()
        prompts: Prompts | None = self._prompts
        if prompts is None:
            raise self._internal_error("Prompt services were not initialized.")
        return prompts

    @property
    def jobs(self) -> Jobs:
        """Return the active job facade."""
        self._require_service_access()
        jobs: Jobs | None = self._jobs
        if jobs is None:
            raise self._internal_error("Job services were not initialized.")
        return jobs

    @property
    def conversations(self) -> Conversations:
        """Return the active conversation facade."""
        self._require_service_access()
        conversations: Conversations | None = self._conversations
        if conversations is None:
            raise self._internal_error("Conversation services were not initialized.")
        return conversations

    @property
    def system(self) -> System:
        """Return the active system facade."""
        self._require_service_access()
        system: System | None = self._system
        if system is None:
            raise self._internal_error("System services were not initialized.")
        return system

    async def _assemble_components(self) -> ClientComponents:
        factory: _ComponentFactory | None = self._component_factory
        if factory is None:
            return _assemble_degraded_components(self._config)
        assembled: ClientComponents | Awaitable[ClientComponents] = factory(self._config)
        if inspect.isawaitable(assembled):
            return await assembled
        return assembled

    async def _unwind_startup(
        self,
        components: ClientComponents,
        *,
        store_opened: bool,
        runtime_cleanup_required: bool,
    ) -> None:
        if runtime_cleanup_required:
            try:
                await components.runtime.shutdown(self._config.shutdown_grace)
            except BaseException:  # noqa: BLE001 - cleanup cannot replace the primary failure
                _LOGGER.error("Runtime cleanup failed during SDK startup unwind")
        if store_opened:
            try:
                await components.store.close()
            except BaseException:  # noqa: BLE001 - cleanup cannot replace the primary failure
                _LOGGER.error("Store cleanup failed during SDK startup unwind")

    def _map_startup_failure(
        self,
        error: Exception,
        phase: _StartupPhase,
    ) -> DependencyUnavailableError | WorkerUnavailableError | InternalError:
        if phase is _StartupPhase.MIGRATING_STORE:
            if isinstance(error, IncompatibleMigrationHistoryError):
                return DependencyUnavailableError(
                    self._public_error(
                        code=PublicErrorCode.DEPENDENCY_UNAVAILABLE,
                        message=_LOCAL_SCHEMA_INCOMPATIBLE_MESSAGE,
                        retry=RetryDisposition.AFTER_USER_ACTION,
                    ),
                )
            if isinstance(error, MigrationExecutionError):
                return DependencyUnavailableError(
                    self._public_error(
                        code=PublicErrorCode.DEPENDENCY_UNAVAILABLE,
                        message=_LOCAL_STORAGE_UNAVAILABLE_MESSAGE,
                        retry=RetryDisposition.RETRY,
                    ),
                )
        if phase in {_StartupPhase.OPENING_STORE, _StartupPhase.RECOVERING_STORE} and isinstance(
            error,
            StorageUnavailableError,
        ):
            return DependencyUnavailableError(
                self._public_error(
                    code=PublicErrorCode.DEPENDENCY_UNAVAILABLE,
                    message=_LOCAL_STORAGE_UNAVAILABLE_MESSAGE,
                    retry=RetryDisposition.RETRY,
                ),
            )
        if phase is _StartupPhase.STARTING_RUNTIME:
            return WorkerUnavailableError(
                self._public_error(
                    code=PublicErrorCode.WORKER_UNAVAILABLE,
                    message=_RUNTIME_UNAVAILABLE_MESSAGE,
                    retry=RetryDisposition.RETRY,
                ),
            )
        return InternalError(
            self._public_error(
                code=PublicErrorCode.INTERNAL_ERROR,
                message=_STARTUP_INTERNAL_MESSAGE,
                retry=RetryDisposition.RETRY,
            ),
        )

    def _require_enterable(self) -> None:
        if self._state in {_ClientState.STARTING, _ClientState.STARTED}:
            raise ClientAlreadyStartedError(
                self._public_error(
                    code=PublicErrorCode.INVALID_REQUEST,
                    message="The SDK client is already starting or started.",
                    retry=RetryDisposition.NEVER,
                ),
            )
        if self._state is _ClientState.CLOSED:
            raise ClientClosedError(
                self._public_error(
                    code=PublicErrorCode.INVALID_REQUEST,
                    message="The SDK client is closed.",
                    retry=RetryDisposition.NEVER,
                ),
            )

    def _require_service_access(self) -> None:
        if self._state in {_ClientState.CREATED, _ClientState.STARTING}:
            raise ClientNotStartedError(
                self._public_error(
                    code=PublicErrorCode.INVALID_REQUEST,
                    message="The SDK client has not finished starting.",
                    retry=RetryDisposition.NEVER,
                ),
            )
        if self._state is _ClientState.CLOSED:
            raise ClientClosedError(
                self._public_error(
                    code=PublicErrorCode.INVALID_REQUEST,
                    message="The SDK client is closed.",
                    retry=RetryDisposition.NEVER,
                ),
            )

    def _active_components(self) -> ClientComponents:
        components: ClientComponents | None = self._components
        if components is None:
            raise self._internal_error("Active client components are unavailable.")
        return components

    def _internal_error(self, message: str) -> InternalError:
        return InternalError(
            self._public_error(
                code=PublicErrorCode.INTERNAL_ERROR,
                message=message,
                retry=RetryDisposition.NEVER,
            ),
        )

    def _public_error(
        self,
        *,
        code: PublicErrorCode,
        message: str,
        retry: RetryDisposition,
    ) -> PublicError:
        return PublicError(
            code=code,
            message=message,
            retry=retry,
            correlation_id=self._correlation_id_supplier(),
        )


def _assemble_degraded_components(config: ChatGPTUIConfig) -> ClientComponents:
    """Assemble a persistence-capable client with no prompt execution dependency."""
    clock: SystemClock = SystemClock()
    ids: UUIDIdentifierFactory = UUIDIdentifierFactory()
    runtime: DormantPromptRuntime = DormantPromptRuntime()
    store: SQLiteOrchestrationStore = SQLiteOrchestrationStore(
        config.state_path,
        namespace=config.namespace,
        busy_timeout=config.sqlite_busy_timeout,
    )
    prompts: PromptService = PromptService(
        store,
        clock,
        ids,
        config.job_lifetime,
        runtime.notify_work,
        UnavailableSubmissionReadiness(),
    )
    authentication: AuthenticationService = AuthenticationService(
        UnavailableAuthenticationProvider(clock),
        store,
        clock,
        runtime.notify_work,
    )
    return ClientComponents(
        store=store,
        runtime=runtime,
        prompts=prompts,
        jobs=JobService(store, clock, config.poll_interval),
        conversations=ConversationService(store, clock, ids),
        ids=ids,
        clock=clock,
        authentication=authentication,
        component_status_providers=degraded_component_status_providers(),
    )
