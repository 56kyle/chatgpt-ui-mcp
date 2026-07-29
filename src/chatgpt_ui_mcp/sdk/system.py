"""Module containing the public SDK system facade for the chatgpt_ui_mcp package."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Protocol
from typing import final

from chatgpt_ui_mcp.application.authentication import AuthenticationFailureCode
from chatgpt_ui_mcp.application.authentication import AuthenticationState
from chatgpt_ui_mcp.application.status import ApplicationComponent
from chatgpt_ui_mcp.application.status import ApplicationComponentStatus
from chatgpt_ui_mcp.application.status import ComponentStatusObservation
from chatgpt_ui_mcp.constants import PACKAGE_VERSION
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.models import Capabilities
from chatgpt_ui_mcp.sdk.models import ComponentHealth
from chatgpt_ui_mcp.sdk.models import ComponentName
from chatgpt_ui_mcp.sdk.models import ComponentStatus
from chatgpt_ui_mcp.sdk.models import Health
from chatgpt_ui_mcp.sdk.models import HealthStatus
from chatgpt_ui_mcp.sdk.models import LoginResult
from chatgpt_ui_mcp.sdk.models import LoginState
from chatgpt_ui_mcp.sdk.models import LoginStatus
from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition


if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import timedelta

    from chatgpt_ui_mcp.application.authentication import AuthenticationStatus
    from chatgpt_ui_mcp.application.authentication import SessionEstablishmentResult
    from chatgpt_ui_mcp.application.ports import Clock
    from chatgpt_ui_mcp.application.ports import IdentifierFactory
    from chatgpt_ui_mcp.application.status import ComponentStatusProvider


class _AuthenticationService(Protocol):
    async def status(self) -> AuthenticationStatus: ...

    async def establish_session(self) -> SessionEstablishmentResult: ...


_LOGIN_STATES: dict[AuthenticationState, LoginState] = {state: LoginState(state.value) for state in AuthenticationState}
_COMPONENT_NAMES: dict[ApplicationComponent, ComponentName] = {
    component: ComponentName(component.value) for component in ApplicationComponent
}
_COMPONENT_STATUSES: dict[ApplicationComponentStatus, ComponentStatus] = {
    status: ComponentStatus(status.value) for status in ApplicationComponentStatus
}
_AUTHENTICATION_COMPONENT_STATUSES: dict[AuthenticationState, ApplicationComponentStatus] = {
    AuthenticationState.UNKNOWN: ApplicationComponentStatus.DEGRADED,
    AuthenticationState.ESTABLISHING: ApplicationComponentStatus.DEGRADED,
    AuthenticationState.AUTHENTICATED: ApplicationComponentStatus.HEALTHY,
    AuthenticationState.LOGIN_REQUIRED: ApplicationComponentStatus.DEGRADED,
    AuthenticationState.FAILED: ApplicationComponentStatus.UNAVAILABLE,
    AuthenticationState.UNAVAILABLE: ApplicationComponentStatus.UNAVAILABLE,
}


@final
class System:
    """Observe authentication, capabilities, and component health."""

    def __init__(
        self,
        authentication: _AuthenticationService,
        component_status_providers: Sequence[ComponentStatusProvider],
        ids: IdentifierFactory,
        clock: Clock,
        *,
        max_account_concurrency: int,
        default_wait_timeout: timedelta,
    ) -> None:
        """Create a system facade over application-owned observations."""
        self._authentication: _AuthenticationService = authentication
        self._component_status_providers: tuple[ComponentStatusProvider, ...] = tuple(component_status_providers)
        self._ids: IdentifierFactory = ids
        self._clock: Clock = clock
        self._max_account_concurrency: int = max_account_concurrency
        self._default_wait_timeout: timedelta = default_wait_timeout

    async def login_status(self) -> LoginStatus:
        """Return credential-free authentication state."""
        try:
            status: AuthenticationStatus = await self._authentication.status()
            return self._to_login_status(status)
        except Exception as error:
            raise self._internal_error() from error

    async def establish_session(self) -> LoginResult:
        """Attempt session establishment and return its terminal observation."""
        try:
            result: SessionEstablishmentResult = await self._authentication.establish_session()
            return LoginResult(status=self._to_login_status(result.status))
        except Exception as error:
            raise self._internal_error() from error

    async def capabilities(self) -> Capabilities:
        """Return stable features and configured limits."""
        return Capabilities(
            package_version=PACKAGE_VERSION,
            max_account_concurrency=self._max_account_concurrency,
            supports_managed_conversations=True,
            supports_cancellation=True,
            supports_mcp_tasks=False,
            job_states=tuple(JobState),
            default_wait_timeout=self._default_wait_timeout,
        )

    async def health(self) -> Health:
        """Return ordered component and authentication health."""
        try:
            authentication_status: AuthenticationStatus = await self._authentication.status()
            login: LoginStatus = self._to_login_status(authentication_status)
            observed: tuple[ComponentStatusObservation, ...] = tuple(
                [await provider.status() for provider in self._component_status_providers]
            )
            authentication_observation: ComponentStatusObservation = self._authentication_component_observation(
                authentication_status,
                login,
            )
            components: tuple[ComponentHealth, ...] = self._ordered_component_health(
                (*observed, authentication_observation),
            )
            return Health(
                overall=self._aggregate_health(components),
                components=components,
                login=login,
                checked_at=self._clock.now(),
            )
        except Exception as error:
            if isinstance(error, InternalError):
                raise
            raise self._internal_error() from error

    @staticmethod
    def _authentication_component_observation(
        status: AuthenticationStatus,
        login: LoginStatus,
    ) -> ComponentStatusObservation:
        error: PublicError | None = login.error
        return ComponentStatusObservation(
            component=ApplicationComponent.AUTHENTICATION,
            status=_AUTHENTICATION_COMPONENT_STATUSES[status.state],
            message=None if error is None else error.message,
        )

    def _to_login_status(self, status: AuthenticationStatus) -> LoginStatus:
        error: PublicError | None = None
        if status.state is AuthenticationState.LOGIN_REQUIRED:
            error = self._public_error(
                PublicErrorCode.LOGIN_REQUIRED,
                "Browser authentication is required.",
                RetryDisposition.AFTER_USER_ACTION,
            )
        elif status.failure is not None:
            error = self._authentication_failure_error(status.failure.code)
        return LoginStatus(
            state=_LOGIN_STATES[status.state],
            checked_at=status.checked_at,
            error=error,
        )

    def _authentication_failure_error(
        self,
        failure_code: AuthenticationFailureCode,
    ) -> PublicError:
        if failure_code is AuthenticationFailureCode.UI_CONTRACT_CHANGED:
            return self._public_error(
                PublicErrorCode.UI_CONTRACT_CHANGED,
                "The visible authentication UI no longer satisfies its contract.",
                RetryDisposition.NEVER,
            )
        if failure_code is AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE:
            return self._public_error(
                PublicErrorCode.DEPENDENCY_UNAVAILABLE,
                "Authentication is unavailable because a required dependency is missing.",
                RetryDisposition.AFTER_USER_ACTION,
            )
        return self._public_error(
            PublicErrorCode.INTERNAL_ERROR,
            "Authentication failed because of an internal error.",
            RetryDisposition.NEVER,
        )

    def _ordered_component_health(
        self,
        observations: tuple[ComponentStatusObservation, ...],
    ) -> tuple[ComponentHealth, ...]:
        by_component: dict[ApplicationComponent, ComponentStatusObservation] = {}
        for observation in observations:
            if observation.component in by_component:
                raise ValueError("component status providers returned a duplicate component")
            by_component[observation.component] = observation
        if set(by_component) != set(ApplicationComponent):
            raise ValueError("component status providers must cover every application component")
        return tuple(
            ComponentHealth(
                component=_COMPONENT_NAMES[component],
                status=_COMPONENT_STATUSES[by_component[component].status],
                message=by_component[component].message,
            )
            for component in ApplicationComponent
        )

    @staticmethod
    def _aggregate_health(components: tuple[ComponentHealth, ...]) -> HealthStatus:
        statuses: tuple[ComponentStatus, ...] = tuple(component.status for component in components)
        if all(status is ComponentStatus.HEALTHY for status in statuses):
            return HealthStatus.HEALTHY
        if any(status is ComponentStatus.UNAVAILABLE for status in statuses):
            return HealthStatus.UNHEALTHY
        return HealthStatus.DEGRADED

    def _public_error(
        self,
        code: PublicErrorCode,
        message: str,
        retry: RetryDisposition,
    ) -> PublicError:
        return PublicError(
            code=code,
            message=message,
            retry=retry,
            correlation_id=self._ids.new_correlation_id(),
        )

    def _internal_error(self) -> InternalError:
        return InternalError(
            self._public_error(
                PublicErrorCode.INTERNAL_ERROR,
                "The system operation could not be completed.",
                RetryDisposition.NEVER,
            )
        )
