"""Module containing public SDK models for the chatgpt_ui_mcp package."""

from __future__ import annotations

from datetime import datetime
from datetime import timedelta
from datetime import timezone
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import ClassVar

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import ValidationInfo
from pydantic import field_validator
from pydantic import model_validator

from chatgpt_ui_mcp.application.models import Conversation as Conversation
from chatgpt_ui_mcp.application.models import PromptCommand as PromptCommand
from chatgpt_ui_mcp.application.models import PromptResult as PromptResult
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import JobId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.jobs import JobState


if TYPE_CHECKING:
    from collections.abc import Mapping


_MODEL_CONFIG = ConfigDict(extra="forbid", frozen=True, strict=True)


def _require_utc(value: datetime, *, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{field_name} must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


def _require_nonblank(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ValueError(f"{field_name} cannot be blank")
    return value


class PublicErrorCode(str, Enum):
    """Stable error categories exposed by the SDK."""

    INVALID_REQUEST = "INVALID_REQUEST"
    NOT_FOUND = "NOT_FOUND"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    RESULT_NOT_READY = "RESULT_NOT_READY"
    WAIT_TIMEOUT = "WAIT_TIMEOUT"
    JOB_FAILED = "JOB_FAILED"
    JOB_CANCELLED = "JOB_CANCELLED"
    JOB_EXPIRED = "JOB_EXPIRED"
    CONVERSATION_BUSY = "CONVERSATION_BUSY"
    LOGIN_REQUIRED = "LOGIN_REQUIRED"
    INPUT_REQUIRED = "INPUT_REQUIRED"
    SUBMISSION_UNCERTAIN = "SUBMISSION_UNCERTAIN"
    GENERATION_TIMEOUT = "GENERATION_TIMEOUT"
    UI_CONTRACT_CHANGED = "UI_CONTRACT_CHANGED"
    WORKER_UNAVAILABLE = "WORKER_UNAVAILABLE"
    DEPENDENCY_UNAVAILABLE = "DEPENDENCY_UNAVAILABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class RetryDisposition(str, Enum):
    """Caller action permitted after a public failure."""

    NEVER = "NEVER"
    RETRY = "RETRY"
    AFTER_USER_ACTION = "AFTER_USER_ACTION"
    RECONCILE = "RECONCILE"


_FAILED_JOB_ERROR_CODES = frozenset(
    {
        PublicErrorCode.JOB_FAILED,
        PublicErrorCode.GENERATION_TIMEOUT,
        PublicErrorCode.UI_CONTRACT_CHANGED,
        PublicErrorCode.WORKER_UNAVAILABLE,
        PublicErrorCode.DEPENDENCY_UNAVAILABLE,
        PublicErrorCode.INTERNAL_ERROR,
    }
)
_JOB_STATE_ERROR_CODES = {
    JobState.FAILED: _FAILED_JOB_ERROR_CODES,
    JobState.CANCELLED: frozenset({PublicErrorCode.JOB_CANCELLED}),
    JobState.EXPIRED: frozenset({PublicErrorCode.JOB_EXPIRED}),
    JobState.LOGIN_REQUIRED: frozenset({PublicErrorCode.LOGIN_REQUIRED}),
    JobState.INPUT_REQUIRED: frozenset({PublicErrorCode.INPUT_REQUIRED}),
    JobState.SUBMISSION_UNCERTAIN: frozenset({PublicErrorCode.SUBMISSION_UNCERTAIN}),
}
_LOGIN_OPERATIONAL_ERROR_CODES = frozenset(
    {
        PublicErrorCode.UI_CONTRACT_CHANGED,
        PublicErrorCode.WORKER_UNAVAILABLE,
        PublicErrorCode.DEPENDENCY_UNAVAILABLE,
        PublicErrorCode.INTERNAL_ERROR,
    }
)


class PublicError(BaseModel):
    """Controlled public details for one SDK failure."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    code: PublicErrorCode
    message: str
    retry: RetryDisposition
    correlation_id: CorrelationId
    job_id: JobId | None = None
    conversation_id: ConversationId | None = None

    @field_validator("message")
    @classmethod
    def _reject_blank_message(cls, value: str) -> str:
        return _require_nonblank(value, field_name="message")


class PromptJob(BaseModel):
    """Immutable SDK view of a durable prompt job."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    id: JobId
    conversation_id: ConversationId
    state: JobState
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    error: PublicError | None = None

    @field_validator("created_at", "updated_at", "expires_at")
    @classmethod
    def _require_utc_timestamp(cls, value: datetime, info: ValidationInfo) -> datetime:
        return _require_utc(value, field_name=info.field_name or "timestamp")

    @model_validator(mode="after")
    def _require_consistent_timeline(self) -> PromptJob:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        if self.expires_at <= self.created_at:
            raise ValueError("expires_at must follow created_at")
        if self.error is not None and self.error.job_id is not None and self.error.job_id != self.id:
            raise ValueError("error job_id must identify this job")
        if (
            self.error is not None
            and self.error.conversation_id is not None
            and self.error.conversation_id != self.conversation_id
        ):
            raise ValueError("error conversation_id must identify this conversation")
        allowed_error_codes: frozenset[PublicErrorCode] | None = _JOB_STATE_ERROR_CODES.get(self.state)
        if allowed_error_codes is None and self.error is not None:
            raise ValueError(f"{self.state.value} jobs cannot carry an error")
        if allowed_error_codes is not None and self.error is None:
            raise ValueError(f"{self.state.value} jobs require an error")
        if allowed_error_codes is not None and self.error is not None and self.error.code not in allowed_error_codes:
            raise ValueError(f"{self.error.code.value} is not valid for {self.state.value}")
        return self


class LoginState(str, Enum):
    """Operational authentication states visible to callers."""

    UNKNOWN = "UNKNOWN"
    ESTABLISHING = "ESTABLISHING"
    AUTHENTICATED = "AUTHENTICATED"
    LOGIN_REQUIRED = "LOGIN_REQUIRED"
    FAILED = "FAILED"
    UNAVAILABLE = "UNAVAILABLE"


class LoginStatus(BaseModel):
    """Credential-free observation of browser authentication state."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    state: LoginState
    checked_at: datetime
    error: PublicError | None = None

    @field_validator("checked_at")
    @classmethod
    def _require_utc_checked_at(cls, value: datetime) -> datetime:
        return _require_utc(value, field_name="checked_at")

    @model_validator(mode="after")
    def _require_state_error_contract(self) -> LoginStatus:
        if self.state in {LoginState.AUTHENTICATED, LoginState.ESTABLISHING}:
            if self.error is not None:
                raise ValueError(f"{self.state.value} login status cannot carry an error")
            return self
        if self.state is LoginState.LOGIN_REQUIRED:
            if self.error is None or self.error.code is not PublicErrorCode.LOGIN_REQUIRED:
                raise ValueError("LOGIN_REQUIRED login status requires LOGIN_REQUIRED error")
            return self
        if self.state in {LoginState.FAILED, LoginState.UNAVAILABLE} and self.error is None:
            raise ValueError(f"{self.state.value} login status requires an operational error")
        if self.error is not None and self.error.code not in _LOGIN_OPERATIONAL_ERROR_CODES:
            raise ValueError(f"{self.error.code.value} is not an operational login error")
        return self


class LoginResult(BaseModel):
    """Credential-free result of a session-establishment attempt."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    status: LoginStatus


class Capabilities(BaseModel):
    """Stable SDK features and configured limits."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    package_version: str
    max_account_concurrency: int
    supports_managed_conversations: bool
    supports_cancellation: bool
    supports_mcp_tasks: bool
    job_states: tuple[JobState, ...]
    default_wait_timeout: timedelta

    @field_validator("package_version")
    @classmethod
    def _reject_blank_version(cls, value: str) -> str:
        return _require_nonblank(value, field_name="package_version")

    @field_validator("max_account_concurrency")
    @classmethod
    def _require_positive_concurrency(cls, value: int) -> int:
        if value < 1:
            raise ValueError("max_account_concurrency must be positive")
        return value

    @field_validator("job_states")
    @classmethod
    def _require_all_job_states(cls, value: tuple[JobState, ...]) -> tuple[JobState, ...]:
        if value != tuple(JobState):
            raise ValueError("job_states must contain every job state in declaration order")
        return value

    @field_validator("default_wait_timeout")
    @classmethod
    def _require_positive_wait_timeout(cls, value: timedelta) -> timedelta:
        if value <= timedelta(0):
            raise ValueError("default_wait_timeout must be positive")
        return value


class ComponentName(str, Enum):
    """SDK-owned components reported by health observations."""

    PERSISTENCE = "PERSISTENCE"
    RUNTIME = "RUNTIME"
    CONVERSATION_GATEWAY = "CONVERSATION_GATEWAY"
    AUTHENTICATION = "AUTHENTICATION"


class ComponentStatus(str, Enum):
    """Controlled status for one SDK-owned component."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNAVAILABLE = "UNAVAILABLE"


class ComponentHealth(BaseModel):
    """Controlled health observation for one SDK-owned component."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    component: ComponentName
    status: ComponentStatus
    message: str | None = None

    @field_validator("message")
    @classmethod
    def _reject_blank_message(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _require_nonblank(value, field_name="message")


class HealthStatus(str, Enum):
    """Aggregate SDK health states."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"


_LOGIN_COMPONENT_STATUSES: Mapping[LoginState, ComponentStatus] = MappingProxyType(
    {
        LoginState.AUTHENTICATED: ComponentStatus.HEALTHY,
        LoginState.UNKNOWN: ComponentStatus.DEGRADED,
        LoginState.ESTABLISHING: ComponentStatus.DEGRADED,
        LoginState.LOGIN_REQUIRED: ComponentStatus.DEGRADED,
        LoginState.FAILED: ComponentStatus.UNAVAILABLE,
        LoginState.UNAVAILABLE: ComponentStatus.UNAVAILABLE,
    }
)


def _require_complete_component_set(components: tuple[ComponentHealth, ...]) -> None:
    names: tuple[ComponentName, ...] = tuple(component.component for component in components)
    if len(names) != len(ComponentName) or set(names) != set(ComponentName):
        raise ValueError("health requires exactly one observation for every component")


def _require_authentication_consistency(
    components: tuple[ComponentHealth, ...],
    login: LoginStatus,
) -> None:
    authentication: ComponentHealth = next(
        component for component in components if component.component is ComponentName.AUTHENTICATION
    )
    expected_status: ComponentStatus = _LOGIN_COMPONENT_STATUSES[login.state]
    if authentication.status is not expected_status:
        raise ValueError("authentication component status must match the operational login state")


def _expected_aggregate_status(components: tuple[ComponentHealth, ...]) -> HealthStatus:
    statuses: tuple[ComponentStatus, ...] = tuple(component.status for component in components)
    if all(status is ComponentStatus.HEALTHY for status in statuses):
        return HealthStatus.HEALTHY
    if any(status is ComponentStatus.UNAVAILABLE for status in statuses):
        return HealthStatus.UNHEALTHY
    return HealthStatus.DEGRADED


def _require_aggregate_status(
    overall: HealthStatus,
    components: tuple[ComponentHealth, ...],
) -> None:
    expected_overall: HealthStatus = _expected_aggregate_status(components)
    if overall is not expected_overall:
        raise ValueError(f"overall health must be {expected_overall.value} for component statuses")


class Health(BaseModel):
    """Credential-free health observation for SDK-owned components."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    overall: HealthStatus
    components: tuple[ComponentHealth, ...]
    login: LoginStatus
    checked_at: datetime

    @field_validator("checked_at")
    @classmethod
    def _require_utc_checked_at(cls, value: datetime) -> datetime:
        return _require_utc(value, field_name="checked_at")

    @model_validator(mode="after")
    def _require_complete_consistent_health(self) -> Health:
        _require_complete_component_set(self.components)
        _require_authentication_consistency(self.components, self.login)
        _require_aggregate_status(self.overall, self.components)
        return self
