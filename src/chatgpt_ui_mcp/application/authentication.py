"""Module containing authentication application behavior for the chatgpt_ui_mcp package."""

from __future__ import annotations

import logging
from datetime import datetime
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING
from typing import Callable
from typing import ClassVar
from typing import Protocol

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import field_validator
from pydantic import model_validator


if TYPE_CHECKING:
    from chatgpt_ui_mcp.application.ports import Clock
    from chatgpt_ui_mcp.orchestration.identifiers import JobId


_MODEL_CONFIG = ConfigDict(extra="forbid", frozen=True, strict=True)
_LOGGER = logging.getLogger(__name__)


class AuthenticationState(str, Enum):
    """Operational state of the configured authentication session."""

    UNKNOWN = "UNKNOWN"
    ESTABLISHING = "ESTABLISHING"
    AUTHENTICATED = "AUTHENTICATED"
    LOGIN_REQUIRED = "LOGIN_REQUIRED"
    FAILED = "FAILED"
    UNAVAILABLE = "UNAVAILABLE"


class AuthenticationFailureCode(str, Enum):
    """Controlled authentication failure category."""

    UI_CONTRACT_CHANGED = "UI_CONTRACT_CHANGED"
    DEPENDENCY_UNAVAILABLE = "DEPENDENCY_UNAVAILABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class AuthenticationFailure(BaseModel):
    """Controlled authentication failure."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    code: AuthenticationFailureCode


class AuthenticationStatus(BaseModel):
    """Immutable operational authentication status."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    state: AuthenticationState
    checked_at: datetime
    failure: AuthenticationFailure | None = None

    @field_validator("checked_at")
    @classmethod
    def _require_utc_checked_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("checked_at must be timezone-aware UTC")
        if value.utcoffset() != timedelta(0):
            raise ValueError("checked_at must use UTC")
        return value

    @model_validator(mode="after")
    def _require_matching_failure(self) -> AuthenticationStatus:
        failure: AuthenticationFailure | None = self.failure
        if self.state is AuthenticationState.FAILED:
            if failure is None or failure.code not in {
                AuthenticationFailureCode.UI_CONTRACT_CHANGED,
                AuthenticationFailureCode.INTERNAL_ERROR,
            }:
                raise ValueError("failed authentication requires an operational failure")
            return self
        if self.state is AuthenticationState.UNAVAILABLE:
            if failure is None or failure.code is not AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE:
                raise ValueError("unavailable authentication requires a dependency failure")
            return self
        if failure is not None:
            raise ValueError("the authentication state does not permit a failure")
        return self


class SessionEstablishmentResult(BaseModel):
    """Terminal result of an interactive session-establishment attempt."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    status: AuthenticationStatus

    @model_validator(mode="after")
    def _require_terminal_status(self) -> SessionEstablishmentResult:
        if self.status.state not in {
            AuthenticationState.AUTHENTICATED,
            AuthenticationState.LOGIN_REQUIRED,
            AuthenticationState.FAILED,
            AuthenticationState.UNAVAILABLE,
        }:
            raise ValueError("session establishment requires a terminal status")
        return self


class AuthenticationProvider(Protocol):
    """Report and establish credential-free authentication state."""

    async def status(self) -> AuthenticationStatus:
        """Return current operational authentication state."""
        ...

    async def establish_session(self) -> SessionEstablishmentResult:
        """Perform interactive session establishment."""
        ...


class LoginBlockedJobStore(Protocol):
    """Resume durable jobs blocked only by login state."""

    async def resume_login_required_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Resume login-blocked jobs and return affected identifiers."""
        ...


class AuthenticationService:
    """Coordinate authentication and wake work unblocked by a session.

    Unexpected provider, store, and clock exceptions propagate unchanged so
    the SDK can map dependencies at its public choke point. Once job resumption
    commits, wake notification is best-effort because durable polling remains
    authoritative.
    """

    def __init__(
        self,
        provider: AuthenticationProvider,
        store: LoginBlockedJobStore,
        clock: Clock,
        notify_work: Callable[[], None],
    ) -> None:
        """Initialize authentication dependencies."""
        self._provider: AuthenticationProvider = provider
        self._store: LoginBlockedJobStore = store
        self._clock: Clock = clock
        self._notify_work: Callable[[], None] = notify_work

    async def status(self) -> AuthenticationStatus:
        """Return provider state or propagate an unexpected provider exception."""
        return await self._provider.status()

    async def establish_session(self) -> SessionEstablishmentResult:
        """Establish a session and best-effort wake durably resumed work."""
        result: SessionEstablishmentResult = await self._provider.establish_session()
        if result.status.state is not AuthenticationState.AUTHENTICATED:
            return result
        resumed: tuple[JobId, ...] = await self._store.resume_login_required_jobs(at=self._clock.now())
        if resumed:
            try:
                self._notify_work()
            except Exception:
                _LOGGER.exception("Work notification failed after login-blocked jobs resumed")
        return result
