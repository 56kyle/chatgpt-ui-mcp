from datetime import datetime
from datetime import timedelta
from datetime import timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from chatgpt_ui_mcp.application.models import Conversation as ApplicationConversation
from chatgpt_ui_mcp.application.models import PromptCommand as ApplicationPromptCommand
from chatgpt_ui_mcp.application.models import PromptResult as ApplicationPromptResult
from chatgpt_ui_mcp.orchestration import ConversationId
from chatgpt_ui_mcp.orchestration import CorrelationId
from chatgpt_ui_mcp.orchestration import JobId
from chatgpt_ui_mcp.orchestration import JobState
from chatgpt_ui_mcp.sdk.models import Capabilities
from chatgpt_ui_mcp.sdk.models import ComponentHealth
from chatgpt_ui_mcp.sdk.models import ComponentName
from chatgpt_ui_mcp.sdk.models import ComponentStatus
from chatgpt_ui_mcp.sdk.models import Conversation
from chatgpt_ui_mcp.sdk.models import Health
from chatgpt_ui_mcp.sdk.models import HealthStatus
from chatgpt_ui_mcp.sdk.models import LoginResult
from chatgpt_ui_mcp.sdk.models import LoginState
from chatgpt_ui_mcp.sdk.models import LoginStatus
from chatgpt_ui_mcp.sdk.models import PromptCommand
from chatgpt_ui_mcp.sdk.models import PromptJob
from chatgpt_ui_mcp.sdk.models import PromptResult
from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition
from chatgpt_ui_mcp.sdk.models import (
    _expected_aggregate_status,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.models import (
    _require_aggregate_status,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.models import (
    _require_authentication_consistency,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.models import (
    _require_complete_component_set,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)


_UTC_NOW = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)
_FAILED_JOB_ERROR_CODES = (
    PublicErrorCode.JOB_FAILED,
    PublicErrorCode.GENERATION_TIMEOUT,
    PublicErrorCode.UI_CONTRACT_CHANGED,
    PublicErrorCode.WORKER_UNAVAILABLE,
    PublicErrorCode.DEPENDENCY_UNAVAILABLE,
    PublicErrorCode.INTERNAL_ERROR,
)
_STATE_ERROR_CASES = (
    *((JobState.FAILED, code) for code in _FAILED_JOB_ERROR_CODES),
    (JobState.CANCELLED, PublicErrorCode.JOB_CANCELLED),
    (JobState.EXPIRED, PublicErrorCode.JOB_EXPIRED),
    (JobState.LOGIN_REQUIRED, PublicErrorCode.LOGIN_REQUIRED),
    (JobState.INPUT_REQUIRED, PublicErrorCode.INPUT_REQUIRED),
    (JobState.SUBMISSION_UNCERTAIN, PublicErrorCode.SUBMISSION_UNCERTAIN),
)
_ERROR_STATES: tuple[JobState, ...] = (
    JobState.FAILED,
    JobState.CANCELLED,
    JobState.EXPIRED,
    JobState.LOGIN_REQUIRED,
    JobState.INPUT_REQUIRED,
    JobState.SUBMISSION_UNCERTAIN,
)
_COMPLETE_COMPONENT_SET_ERROR = "health requires exactly one observation for every component"
_AUTHENTICATION_CONSISTENCY_ERROR = "authentication component status must match the operational login state"
_AGGREGATE_STATUS_ERROR = "overall health must be UNHEALTHY for component statuses"


def _public_error(
    *,
    code: PublicErrorCode = PublicErrorCode.INTERNAL_ERROR,
    job_id: JobId | None = None,
    conversation_id: ConversationId | None = None,
) -> PublicError:
    return PublicError(
        code=code,
        message="Controlled failure.",
        retry=RetryDisposition.NEVER,
        correlation_id=CorrelationId(uuid4()),
        job_id=job_id,
        conversation_id=conversation_id,
    )


def _prompt_job(
    *,
    state: JobState,
    error_code: PublicErrorCode | None = None,
) -> PromptJob:
    job_id = JobId(uuid4())
    conversation_id = ConversationId(uuid4())
    error = (
        None
        if error_code is None
        else _public_error(
            code=error_code,
            job_id=job_id,
            conversation_id=conversation_id,
        )
    )
    return PromptJob(
        id=job_id,
        conversation_id=conversation_id,
        state=state,
        created_at=_UTC_NOW,
        updated_at=_UTC_NOW,
        expires_at=_UTC_NOW + timedelta(minutes=15),
        error=error,
    )


def _component_health_catalog(
    *,
    persistence: ComponentStatus = ComponentStatus.HEALTHY,
    runtime: ComponentStatus = ComponentStatus.HEALTHY,
    conversation_gateway: ComponentStatus = ComponentStatus.HEALTHY,
    authentication: ComponentStatus = ComponentStatus.HEALTHY,
) -> tuple[ComponentHealth, ...]:
    return (
        ComponentHealth(
            component=ComponentName.PERSISTENCE,
            status=persistence,
        ),
        ComponentHealth(
            component=ComponentName.RUNTIME,
            status=runtime,
        ),
        ComponentHealth(
            component=ComponentName.CONVERSATION_GATEWAY,
            status=conversation_gateway,
        ),
        ComponentHealth(
            component=ComponentName.AUTHENTICATION,
            status=authentication,
        ),
    )


def _login_status(state: LoginState) -> LoginStatus:
    error: PublicError | None = {
        LoginState.LOGIN_REQUIRED: _public_error(code=PublicErrorCode.LOGIN_REQUIRED),
        LoginState.FAILED: _public_error(code=PublicErrorCode.INTERNAL_ERROR),
        LoginState.UNAVAILABLE: _public_error(code=PublicErrorCode.DEPENDENCY_UNAVAILABLE),
    }.get(state)
    return LoginStatus(state=state, checked_at=_UTC_NOW, error=error)


def test_shared_models_reuse_application_representations() -> None:
    assert PromptCommand is ApplicationPromptCommand
    assert PromptResult is ApplicationPromptResult
    assert Conversation is ApplicationConversation


def test_public_error_with_valid() -> None:
    public_error = _public_error()

    assert public_error.code is PublicErrorCode.INTERNAL_ERROR
    assert public_error.message == "Controlled failure."


def test_public_error_with_extra_field() -> None:
    with pytest.raises(ValidationError):
        _ = PublicError.model_validate(
            {
                "code": PublicErrorCode.INTERNAL_ERROR,
                "message": "Controlled failure.",
                "retry": RetryDisposition.NEVER,
                "correlation_id": CorrelationId(uuid4()),
                "metadata": {},
            }
        )


def test_public_error_is_frozen() -> None:
    public_error = _public_error()
    field_name = "message"

    with pytest.raises(ValidationError):
        setattr(public_error, field_name, "Changed.")


def test_public_error_rejects_enum_coercion() -> None:
    with pytest.raises(ValidationError):
        _ = PublicError.model_validate(
            {
                "code": "INTERNAL_ERROR",
                "message": "Controlled failure.",
                "retry": RetryDisposition.NEVER,
                "correlation_id": CorrelationId(uuid4()),
            }
        )


@pytest.mark.parametrize(("state", "error_code"), _STATE_ERROR_CASES)
def test_prompt_job_with_required_error(
    state: JobState,
    error_code: PublicErrorCode,
) -> None:
    prompt_job = _prompt_job(state=state, error_code=error_code)

    assert prompt_job.error is not None
    assert prompt_job.error.code is error_code


@pytest.mark.parametrize("state", [state for state in JobState if state not in _ERROR_STATES])
def test_prompt_job_without_error(state: JobState) -> None:
    prompt_job = _prompt_job(state=state)

    assert prompt_job.error is None


@pytest.mark.parametrize("state", _ERROR_STATES)
def test_prompt_job_with_missing_required_error(state: JobState) -> None:
    with pytest.raises(ValidationError):
        _ = _prompt_job(state=state)


@pytest.mark.parametrize("state", [state for state in JobState if state not in _ERROR_STATES])
def test_prompt_job_with_forbidden_error(state: JobState) -> None:
    with pytest.raises(ValidationError):
        _ = _prompt_job(state=state, error_code=PublicErrorCode.INTERNAL_ERROR)


@pytest.mark.parametrize(
    ("state", "error_code"),
    [
        (JobState.FAILED, PublicErrorCode.JOB_CANCELLED),
        (JobState.CANCELLED, PublicErrorCode.JOB_EXPIRED),
        (JobState.EXPIRED, PublicErrorCode.JOB_FAILED),
        (JobState.LOGIN_REQUIRED, PublicErrorCode.INPUT_REQUIRED),
        (JobState.INPUT_REQUIRED, PublicErrorCode.LOGIN_REQUIRED),
        (JobState.SUBMISSION_UNCERTAIN, PublicErrorCode.JOB_FAILED),
    ],
)
def test_prompt_job_with_mismatched_state_error(
    state: JobState,
    error_code: PublicErrorCode,
) -> None:
    with pytest.raises(ValidationError):
        _ = _prompt_job(state=state, error_code=error_code)


def test_prompt_job_with_mismatched_error_job() -> None:
    with pytest.raises(ValidationError):
        _ = PromptJob(
            id=JobId(uuid4()),
            conversation_id=ConversationId(uuid4()),
            state=JobState.FAILED,
            created_at=_UTC_NOW,
            updated_at=_UTC_NOW,
            expires_at=_UTC_NOW + timedelta(minutes=15),
            error=_public_error(job_id=JobId(uuid4())),
        )


def test_prompt_job_with_non_utc_timestamp() -> None:
    with pytest.raises(ValidationError):
        _ = PromptJob(
            id=JobId(uuid4()),
            conversation_id=ConversationId(uuid4()),
            state=JobState.QUEUED,
            created_at=_UTC_NOW.replace(tzinfo=None),
            updated_at=_UTC_NOW,
            expires_at=_UTC_NOW + timedelta(minutes=15),
        )


@pytest.mark.parametrize(
    ("state", "error_code"),
    [
        (LoginState.UNKNOWN, None),
        (LoginState.UNKNOWN, PublicErrorCode.DEPENDENCY_UNAVAILABLE),
        (LoginState.ESTABLISHING, None),
        (LoginState.AUTHENTICATED, None),
        (LoginState.LOGIN_REQUIRED, PublicErrorCode.LOGIN_REQUIRED),
        (LoginState.FAILED, PublicErrorCode.INTERNAL_ERROR),
        (LoginState.UNAVAILABLE, PublicErrorCode.DEPENDENCY_UNAVAILABLE),
    ],
)
def test_login_status_with_valid_state_error(
    state: LoginState,
    error_code: PublicErrorCode | None,
) -> None:
    error = None if error_code is None else _public_error(code=error_code)

    status = LoginStatus(state=state, checked_at=_UTC_NOW, error=error)

    assert status.error is error


@pytest.mark.parametrize("state", [LoginState.AUTHENTICATED, LoginState.ESTABLISHING])
def test_login_status_with_forbidden_error(state: LoginState) -> None:
    with pytest.raises(ValidationError):
        _ = LoginStatus(
            state=state,
            checked_at=_UTC_NOW,
            error=_public_error(),
        )


@pytest.mark.parametrize("state", [LoginState.FAILED, LoginState.UNAVAILABLE])
def test_login_status_with_missing_operational_error(state: LoginState) -> None:
    with pytest.raises(ValidationError):
        _ = LoginStatus(state=state, checked_at=_UTC_NOW)


@pytest.mark.parametrize(
    ("state", "error_code"),
    [
        (LoginState.LOGIN_REQUIRED, PublicErrorCode.INTERNAL_ERROR),
        (LoginState.FAILED, PublicErrorCode.LOGIN_REQUIRED),
        (LoginState.UNAVAILABLE, PublicErrorCode.INPUT_REQUIRED),
        (LoginState.UNKNOWN, PublicErrorCode.LOGIN_REQUIRED),
    ],
)
def test_login_status_with_mismatched_error(
    state: LoginState,
    error_code: PublicErrorCode,
) -> None:
    with pytest.raises(ValidationError):
        _ = LoginStatus(
            state=state,
            checked_at=_UTC_NOW,
            error=_public_error(code=error_code),
        )


def test_login_result_contains_only_status() -> None:
    status = LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_UTC_NOW)

    result = LoginResult(status=status)

    assert set(result.model_dump()) == {"status"}


def test_capabilities_with_complete_state_catalog() -> None:
    capabilities = Capabilities(
        package_version="0.0.0",
        max_account_concurrency=1,
        supports_managed_conversations=True,
        supports_cancellation=True,
        supports_mcp_tasks=False,
        job_states=tuple(JobState),
        default_wait_timeout=timedelta(minutes=5),
    )

    assert capabilities.job_states == tuple(JobState)


def test_capabilities_with_incomplete_state_catalog() -> None:
    with pytest.raises(ValidationError):
        _ = Capabilities(
            package_version="0.0.0",
            max_account_concurrency=1,
            supports_managed_conversations=True,
            supports_cancellation=True,
            supports_mcp_tasks=False,
            job_states=(JobState.QUEUED,),
            default_wait_timeout=timedelta(minutes=5),
        )


@pytest.mark.parametrize(
    ("components", "overall"),
    [
        (_component_health_catalog(), HealthStatus.HEALTHY),
        (
            _component_health_catalog(runtime=ComponentStatus.DEGRADED),
            HealthStatus.DEGRADED,
        ),
        (
            _component_health_catalog(runtime=ComponentStatus.UNAVAILABLE),
            HealthStatus.UNHEALTHY,
        ),
    ],
)
def test_health_with_consistent_overall(
    components: tuple[ComponentHealth, ...],
    overall: HealthStatus,
) -> None:
    login = LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_UTC_NOW)

    health = Health(
        overall=overall,
        components=components,
        login=login,
        checked_at=_UTC_NOW,
    )

    assert set(health.model_dump()) == {
        "overall",
        "components",
        "login",
        "checked_at",
    }


def test_health_with_missing_component() -> None:
    login = LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_UTC_NOW)

    with pytest.raises(ValidationError):
        _ = Health(
            overall=HealthStatus.HEALTHY,
            components=_component_health_catalog()[:-1],
            login=login,
            checked_at=_UTC_NOW,
        )


def test_health_with_duplicate_component() -> None:
    components = _component_health_catalog()
    login = LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_UTC_NOW)

    with pytest.raises(ValidationError):
        _ = Health(
            overall=HealthStatus.HEALTHY,
            components=(*components[:-1], components[0]),
            login=login,
            checked_at=_UTC_NOW,
        )


@pytest.mark.parametrize(
    ("login_state", "authentication_status"),
    [
        (LoginState.AUTHENTICATED, ComponentStatus.DEGRADED),
        (LoginState.UNKNOWN, ComponentStatus.HEALTHY),
        (LoginState.ESTABLISHING, ComponentStatus.UNAVAILABLE),
        (LoginState.LOGIN_REQUIRED, ComponentStatus.HEALTHY),
        (LoginState.FAILED, ComponentStatus.DEGRADED),
        (LoginState.UNAVAILABLE, ComponentStatus.HEALTHY),
    ],
)
def test_health_with_login_authentication_contradiction(
    login_state: LoginState,
    authentication_status: ComponentStatus,
) -> None:
    login_error = {
        LoginState.LOGIN_REQUIRED: _public_error(code=PublicErrorCode.LOGIN_REQUIRED),
        LoginState.FAILED: _public_error(code=PublicErrorCode.INTERNAL_ERROR),
        LoginState.UNAVAILABLE: _public_error(code=PublicErrorCode.DEPENDENCY_UNAVAILABLE),
    }.get(login_state)
    login = LoginStatus(state=login_state, checked_at=_UTC_NOW, error=login_error)

    with pytest.raises(ValidationError):
        _ = Health(
            overall=HealthStatus.DEGRADED,
            components=_component_health_catalog(
                authentication=authentication_status,
            ),
            login=login,
            checked_at=_UTC_NOW,
        )


def test_health_with_inconsistent_overall() -> None:
    login = LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_UTC_NOW)

    with pytest.raises(ValidationError):
        _ = Health(
            overall=HealthStatus.DEGRADED,
            components=_component_health_catalog(
                runtime=ComponentStatus.UNAVAILABLE,
            ),
            login=login,
            checked_at=_UTC_NOW,
        )


def test__require_complete_component_set_with_complete_catalog() -> None:
    assert _require_complete_component_set(_component_health_catalog()) is None


@pytest.mark.parametrize(
    "components",
    [
        _component_health_catalog()[:-1],
        (*_component_health_catalog()[:-1], _component_health_catalog()[0]),
    ],
)
def test__require_complete_component_set_with_invalid_catalog(
    components: tuple[ComponentHealth, ...],
) -> None:
    with pytest.raises(ValueError, match=_COMPLETE_COMPONENT_SET_ERROR):
        _require_complete_component_set(components)


@pytest.mark.parametrize(
    ("login_state", "authentication_status"),
    [
        (LoginState.AUTHENTICATED, ComponentStatus.HEALTHY),
        (LoginState.UNKNOWN, ComponentStatus.DEGRADED),
        (LoginState.ESTABLISHING, ComponentStatus.DEGRADED),
        (LoginState.LOGIN_REQUIRED, ComponentStatus.DEGRADED),
        (LoginState.FAILED, ComponentStatus.UNAVAILABLE),
        (LoginState.UNAVAILABLE, ComponentStatus.UNAVAILABLE),
    ],
)
def test__require_authentication_consistency_with_matching_status(
    login_state: LoginState,
    authentication_status: ComponentStatus,
) -> None:
    components: tuple[ComponentHealth, ...] = _component_health_catalog(
        authentication=authentication_status,
    )

    assert _require_authentication_consistency(components, _login_status(login_state)) is None


def test__require_authentication_consistency_with_mismatched_status() -> None:
    components: tuple[ComponentHealth, ...] = _component_health_catalog(
        authentication=ComponentStatus.DEGRADED,
    )

    with pytest.raises(ValueError, match=_AUTHENTICATION_CONSISTENCY_ERROR):
        _require_authentication_consistency(
            components,
            _login_status(LoginState.AUTHENTICATED),
        )


@pytest.mark.parametrize(
    ("components", "expected"),
    [
        (_component_health_catalog(), HealthStatus.HEALTHY),
        (
            _component_health_catalog(runtime=ComponentStatus.DEGRADED),
            HealthStatus.DEGRADED,
        ),
        (
            _component_health_catalog(runtime=ComponentStatus.UNAVAILABLE),
            HealthStatus.UNHEALTHY,
        ),
    ],
)
def test__expected_aggregate_status(
    components: tuple[ComponentHealth, ...],
    expected: HealthStatus,
) -> None:
    assert _expected_aggregate_status(components) is expected


def test__require_aggregate_status_with_matching_status() -> None:
    components: tuple[ComponentHealth, ...] = _component_health_catalog(
        runtime=ComponentStatus.DEGRADED,
    )

    assert _require_aggregate_status(HealthStatus.DEGRADED, components) is None


def test__require_aggregate_status_with_mismatched_status() -> None:
    components: tuple[ComponentHealth, ...] = _component_health_catalog(
        runtime=ComponentStatus.UNAVAILABLE,
    )

    with pytest.raises(ValueError, match=_AGGREGATE_STATUS_ERROR):
        _require_aggregate_status(HealthStatus.DEGRADED, components)


def test_component_health_with_extra_details() -> None:
    with pytest.raises(ValidationError):
        _ = ComponentHealth.model_validate(
            {
                "component": ComponentName.RUNTIME,
                "status": ComponentStatus.UNAVAILABLE,
                "details": {"raw_output": "dependency output"},
            }
        )


def test_public_models_have_no_credential_or_metadata_fields() -> None:
    forbidden_fragments = {
        "cookie",
        "credential",
        "header",
        "metadata",
        "mfa",
        "passkey",
        "password",
        "provider",
        "recovery",
        "secret",
        "session_storage",
        "token",
        "url",
    }
    models = (
        PromptCommand,
        PromptJob,
        PromptResult,
        Conversation,
        PublicError,
        LoginStatus,
        LoginResult,
        Capabilities,
        ComponentHealth,
        Health,
    )

    for model in models:
        field_names = set(model.model_fields)
        assert all(fragment not in field_name for field_name in field_names for fragment in forbidden_fragments)
