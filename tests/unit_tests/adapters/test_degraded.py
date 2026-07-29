from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone

import pytest

from chatgpt_ui_mcp.adapters.degraded import FixedComponentStatusProvider
from chatgpt_ui_mcp.adapters.degraded import UnavailableAuthenticationProvider
from chatgpt_ui_mcp.adapters.degraded import UnavailableSubmissionReadiness
from chatgpt_ui_mcp.adapters.degraded import degraded_component_status_providers
from chatgpt_ui_mcp.application.authentication import AuthenticationFailureCode
from chatgpt_ui_mcp.application.authentication import AuthenticationState
from chatgpt_ui_mcp.application.authentication import AuthenticationStatus
from chatgpt_ui_mcp.application.authentication import SessionEstablishmentResult
from chatgpt_ui_mcp.application.exceptions import ApplicationDependencyUnavailableError
from chatgpt_ui_mcp.application.status import ApplicationComponent
from chatgpt_ui_mcp.application.status import ApplicationComponentStatus
from chatgpt_ui_mcp.application.status import ComponentStatusObservation


_NOW = datetime(2026, 7, 29, 12, tzinfo=timezone.utc)


class FixedClock:
    def now(self) -> datetime:
        return _NOW

    async def sleep(self, duration: timedelta) -> None:
        del duration


def test_unavailable_submission_readiness_raises_controlled_error() -> None:
    with pytest.raises(ApplicationDependencyUnavailableError):
        asyncio.run(UnavailableSubmissionReadiness().ensure_ready())


def test_unavailable_authentication_provider_reports_injected_time() -> None:
    async def exercise() -> tuple[AuthenticationStatus, SessionEstablishmentResult]:
        provider = UnavailableAuthenticationProvider(FixedClock())
        return await provider.status(), await provider.establish_session()

    status, result = asyncio.run(exercise())

    assert status.state is AuthenticationState.UNAVAILABLE
    assert status.checked_at == _NOW
    assert status.failure is not None
    assert status.failure.code is AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE
    assert result.status == status


def test_fixed_component_status_provider_returns_observation() -> None:
    observation = ComponentStatusObservation(
        component=ApplicationComponent.RUNTIME,
        status=ApplicationComponentStatus.DEGRADED,
    )

    returned = asyncio.run(FixedComponentStatusProvider(observation).status())

    assert returned is observation


def test_degraded_component_status_providers_follow_declaration_order() -> None:
    async def exercise() -> tuple[ComponentStatusObservation, ...]:
        return tuple([await provider.status() for provider in degraded_component_status_providers()])

    observations = asyncio.run(exercise())

    assert tuple(observation.component for observation in observations) == (
        ApplicationComponent.PERSISTENCE,
        ApplicationComponent.RUNTIME,
        ApplicationComponent.CONVERSATION_GATEWAY,
    )
    assert tuple(observation.status for observation in observations) == (
        ApplicationComponentStatus.HEALTHY,
        ApplicationComponentStatus.DEGRADED,
        ApplicationComponentStatus.UNAVAILABLE,
    )
