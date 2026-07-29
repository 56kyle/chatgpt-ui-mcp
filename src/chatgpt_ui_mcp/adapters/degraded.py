"""Module containing explicit degraded-mode adapters for the chatgpt_ui_mcp package."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import final

from chatgpt_ui_mcp.application.authentication import AuthenticationFailure
from chatgpt_ui_mcp.application.authentication import AuthenticationFailureCode
from chatgpt_ui_mcp.application.authentication import AuthenticationState
from chatgpt_ui_mcp.application.authentication import AuthenticationStatus
from chatgpt_ui_mcp.application.authentication import SessionEstablishmentResult
from chatgpt_ui_mcp.application.exceptions import ApplicationDependencyUnavailableError
from chatgpt_ui_mcp.application.status import ApplicationComponent
from chatgpt_ui_mcp.application.status import ApplicationComponentStatus
from chatgpt_ui_mcp.application.status import ComponentStatusObservation


if TYPE_CHECKING:
    from chatgpt_ui_mcp.application.ports import Clock


_SUBMISSION_UNAVAILABLE_MESSAGE = "the configured conversation gateway is unavailable"


@final
class UnavailableSubmissionReadiness:
    """Reject new prompt work while no conversation gateway is configured."""

    async def ensure_ready(self) -> None:
        """Raise the controlled degraded-mode dependency failure."""
        raise ApplicationDependencyUnavailableError(_SUBMISSION_UNAVAILABLE_MESSAGE)


@final
class UnavailableAuthenticationProvider:
    """Report authentication as unavailable without handling credentials."""

    def __init__(self, clock: Clock) -> None:
        """Create the provider with an injected observation clock."""
        self._clock: Clock = clock

    async def status(self) -> AuthenticationStatus:
        """Return the current unavailable authentication observation."""
        return self._unavailable_status()

    async def establish_session(self) -> SessionEstablishmentResult:
        """Return an unavailable terminal result without external interaction."""
        return SessionEstablishmentResult(status=self._unavailable_status())

    def _unavailable_status(self) -> AuthenticationStatus:
        return AuthenticationStatus(
            state=AuthenticationState.UNAVAILABLE,
            checked_at=self._clock.now(),
            failure=AuthenticationFailure(
                code=AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
            ),
        )


@final
class FixedComponentStatusProvider:
    """Return one immutable application component observation."""

    def __init__(self, observation: ComponentStatusObservation) -> None:
        """Create a provider for an already validated observation."""
        self._observation: ComponentStatusObservation = observation

    async def status(self) -> ComponentStatusObservation:
        """Return the configured observation."""
        return self._observation


def degraded_component_status_providers() -> tuple[FixedComponentStatusProvider, ...]:
    """Return degraded-mode providers in application component declaration order."""
    observations: tuple[ComponentStatusObservation, ...] = (
        ComponentStatusObservation(
            component=ApplicationComponent.PERSISTENCE,
            status=ApplicationComponentStatus.HEALTHY,
        ),
        ComponentStatusObservation(
            component=ApplicationComponent.RUNTIME,
            status=ApplicationComponentStatus.DEGRADED,
            message="Prompt execution is dormant because no gateway is configured.",
        ),
        ComponentStatusObservation(
            component=ApplicationComponent.CONVERSATION_GATEWAY,
            status=ApplicationComponentStatus.UNAVAILABLE,
            message="No conversation gateway is configured.",
        ),
    )
    return tuple(FixedComponentStatusProvider(observation) for observation in observations)
