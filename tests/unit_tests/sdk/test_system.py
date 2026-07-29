from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from uuid import uuid4

import pytest

from chatgpt_ui_mcp.application.authentication import AuthenticationFailure
from chatgpt_ui_mcp.application.authentication import AuthenticationFailureCode
from chatgpt_ui_mcp.application.authentication import AuthenticationState
from chatgpt_ui_mcp.application.authentication import AuthenticationStatus
from chatgpt_ui_mcp.application.authentication import SessionEstablishmentResult
from chatgpt_ui_mcp.application.status import ApplicationComponent
from chatgpt_ui_mcp.application.status import ApplicationComponentStatus
from chatgpt_ui_mcp.application.status import ComponentStatusObservation
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.models import ComponentName
from chatgpt_ui_mcp.sdk.models import ComponentStatus
from chatgpt_ui_mcp.sdk.models import HealthStatus
from chatgpt_ui_mcp.sdk.models import LoginState
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition
from chatgpt_ui_mcp.sdk.system import System


_NOW = datetime(2026, 7, 29, 12, tzinfo=timezone.utc)
_WAIT_TIMEOUT = timedelta(minutes=5)


class FixedClock:
    def now(self) -> datetime:
        return _NOW

    async def sleep(self, duration: timedelta) -> None:
        del duration


class Identifiers:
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


class Authentication:
    def __init__(self, status: AuthenticationStatus) -> None:
        """Create authentication operations with one configured observation."""
        self.observation: AuthenticationStatus = status
        self.failure: Exception | None = None
        self.status_calls: int = 0

    async def status(self) -> AuthenticationStatus:
        self.status_calls += 1
        if self.failure is not None:
            raise self.failure
        return self.observation

    async def establish_session(self) -> SessionEstablishmentResult:
        if self.failure is not None:
            raise self.failure
        return SessionEstablishmentResult(status=self.observation)


class StatusProvider:
    def __init__(
        self,
        observation: ComponentStatusObservation,
        failure: Exception | None = None,
    ) -> None:
        """Create a provider with one observation."""
        self.observation: ComponentStatusObservation = observation
        self.failure: Exception | None = failure
        self.calls: int = 0

    async def status(self) -> ComponentStatusObservation:
        self.calls += 1
        if self.failure is not None:
            raise self.failure
        return self.observation


def _authentication_status(
    state: AuthenticationState = AuthenticationState.AUTHENTICATED,
    failure_code: AuthenticationFailureCode | None = None,
) -> AuthenticationStatus:
    failure: AuthenticationFailure | None = None
    if failure_code is not None:
        failure = AuthenticationFailure(code=failure_code)
    elif state is AuthenticationState.FAILED:
        failure = AuthenticationFailure(code=AuthenticationFailureCode.INTERNAL_ERROR)
    elif state is AuthenticationState.UNAVAILABLE:
        failure = AuthenticationFailure(code=AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE)
    return AuthenticationStatus(state=state, checked_at=_NOW, failure=failure)


def _providers(
    statuses: dict[ApplicationComponent, ApplicationComponentStatus] | None = None,
) -> tuple[StatusProvider, ...]:
    configured = statuses or {
        ApplicationComponent.PERSISTENCE: ApplicationComponentStatus.HEALTHY,
        ApplicationComponent.RUNTIME: ApplicationComponentStatus.DEGRADED,
        ApplicationComponent.CONVERSATION_GATEWAY: ApplicationComponentStatus.UNAVAILABLE,
    }
    return tuple(
        StatusProvider(
            ComponentStatusObservation(component=component, status=configured[component]),
        )
        for component in reversed(tuple(configured))
    )


def _system(
    authentication: Authentication,
    providers: tuple[StatusProvider, ...] | None = None,
) -> System:
    return System(
        authentication,
        _providers() if providers is None else providers,
        Identifiers(),
        FixedClock(),
        max_account_concurrency=3,
        default_wait_timeout=_WAIT_TIMEOUT,
    )


def test_login_status_maps_unavailable_authentication() -> None:
    status = asyncio.run(
        _system(Authentication(_authentication_status(AuthenticationState.UNAVAILABLE))).login_status()
    )

    assert status.state is LoginState.UNAVAILABLE
    assert status.checked_at == _NOW
    assert status.error is not None
    assert status.error.code is PublicErrorCode.DEPENDENCY_UNAVAILABLE
    assert status.error.retry is RetryDisposition.AFTER_USER_ACTION


def test_establish_session_returns_terminal_login_result() -> None:
    result = asyncio.run(
        _system(Authentication(_authentication_status(AuthenticationState.LOGIN_REQUIRED))).establish_session()
    )

    assert result.status.state is LoginState.LOGIN_REQUIRED
    assert result.status.error is not None
    assert result.status.error.code is PublicErrorCode.LOGIN_REQUIRED


def test_capabilities_reports_configured_offline_contract() -> None:
    capabilities = asyncio.run(_system(Authentication(_authentication_status())).capabilities())

    assert capabilities.package_version == "0.0.0"
    assert capabilities.max_account_concurrency == 3
    assert capabilities.supports_managed_conversations
    assert capabilities.supports_cancellation
    assert not capabilities.supports_mcp_tasks
    assert capabilities.job_states == tuple(JobState)
    assert capabilities.default_wait_timeout == _WAIT_TIMEOUT


def test_health_orders_components() -> None:
    health = asyncio.run(_system(Authentication(_authentication_status(AuthenticationState.UNAVAILABLE))).health())

    assert tuple(component.component for component in health.components) == tuple(ComponentName)
    assert tuple(component.status for component in health.components) == (
        ComponentStatus.HEALTHY,
        ComponentStatus.DEGRADED,
        ComponentStatus.UNAVAILABLE,
        ComponentStatus.UNAVAILABLE,
    )


def test_health_computes_unhealthy_aggregate() -> None:
    health = asyncio.run(_system(Authentication(_authentication_status(AuthenticationState.UNAVAILABLE))).health())

    assert health.overall is HealthStatus.UNHEALTHY


def test_health_uses_observation_clock() -> None:
    health = asyncio.run(_system(Authentication(_authentication_status())).health())

    assert health.checked_at == _NOW


@pytest.mark.parametrize(
    ("state", "failure_code", "expected_status"),
    [
        (AuthenticationState.AUTHENTICATED, None, ComponentStatus.HEALTHY),
        (AuthenticationState.UNKNOWN, None, ComponentStatus.DEGRADED),
        (AuthenticationState.ESTABLISHING, None, ComponentStatus.DEGRADED),
        (AuthenticationState.LOGIN_REQUIRED, None, ComponentStatus.DEGRADED),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
            ComponentStatus.UNAVAILABLE,
        ),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.INTERNAL_ERROR,
            ComponentStatus.UNAVAILABLE,
        ),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
            ComponentStatus.UNAVAILABLE,
        ),
    ],
)
def test_health_derives_authentication_component_from_single_observation(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
    expected_status: ComponentStatus,
) -> None:
    authentication = Authentication(_authentication_status(state, failure_code))

    health = asyncio.run(_system(authentication).health())

    authentication_component = next(
        component for component in health.components if component.component is ComponentName.AUTHENTICATION
    )
    assert authentication.status_calls == 1
    assert authentication_component.status is expected_status
    assert authentication_component.message == (None if health.login.error is None else health.login.error.message)


@pytest.mark.parametrize(
    ("authentication_state", "expected_overall"),
    [
        (AuthenticationState.AUTHENTICATED, HealthStatus.HEALTHY),
        (AuthenticationState.UNKNOWN, HealthStatus.DEGRADED),
    ],
)
def test_health_aggregates_nonfailing_component_states(
    authentication_state: AuthenticationState,
    expected_overall: HealthStatus,
) -> None:
    healthy_providers = _providers(
        {
            ApplicationComponent.PERSISTENCE: ApplicationComponentStatus.HEALTHY,
            ApplicationComponent.RUNTIME: ApplicationComponentStatus.HEALTHY,
            ApplicationComponent.CONVERSATION_GATEWAY: ApplicationComponentStatus.HEALTHY,
        }
    )

    health = asyncio.run(
        _system(
            Authentication(_authentication_status(authentication_state)),
            healthy_providers,
        ).health()
    )

    assert health.overall is expected_overall


@pytest.mark.parametrize("invalid_providers", ["duplicate", "missing"])
def test_health_maps_invalid_component_observations_to_internal_error(
    invalid_providers: str,
) -> None:
    providers = _providers()
    if invalid_providers == "duplicate":
        providers = (
            *providers,
            StatusProvider(
                ComponentStatusObservation(
                    component=ApplicationComponent.AUTHENTICATION,
                    status=ApplicationComponentStatus.HEALTHY,
                )
            ),
        )
    else:
        providers = providers[:-1]

    with pytest.raises(InternalError) as captured:
        _ = asyncio.run(_system(Authentication(_authentication_status()), providers).health())

    assert isinstance(captured.value.__cause__, ValueError)


def test_health_maps_component_provider_failure_to_internal_error() -> None:
    failure = RuntimeError("component provider failed")
    providers = _providers()
    failed_provider = StatusProvider(providers[0].observation, failure)

    with pytest.raises(InternalError) as captured:
        _ = asyncio.run(
            _system(
                Authentication(_authentication_status()),
                (failed_provider, *providers[1:]),
            ).health()
        )

    assert captured.value.__cause__ is failure
    assert failed_provider.calls == 1


def test_health_maps_authentication_provider_failure_to_internal_error() -> None:
    failure = RuntimeError("authentication provider failed")
    authentication = Authentication(_authentication_status())
    authentication.failure = failure

    with pytest.raises(InternalError) as captured:
        _ = asyncio.run(_system(authentication).health())

    assert captured.value.__cause__ is failure
    assert authentication.status_calls == 1


def test_login_status_maps_unexpected_exception_to_internal_error() -> None:
    authentication = Authentication(_authentication_status())
    authentication.failure = RuntimeError("provider failed")

    with pytest.raises(InternalError) as captured:
        _ = asyncio.run(_system(authentication).login_status())

    assert captured.value.error.code is PublicErrorCode.INTERNAL_ERROR
    assert captured.value.error.retry is RetryDisposition.NEVER
