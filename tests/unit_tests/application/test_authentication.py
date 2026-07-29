import asyncio
import json
import logging
from collections.abc import Callable
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from inspect import iscoroutinefunction
from inspect import signature
from uuid import uuid4

import pytest
from pydantic import BaseModel
from pydantic import ValidationError

from chatgpt_ui_mcp.application.authentication import AuthenticationFailure
from chatgpt_ui_mcp.application.authentication import AuthenticationFailureCode
from chatgpt_ui_mcp.application.authentication import AuthenticationProvider
from chatgpt_ui_mcp.application.authentication import AuthenticationService
from chatgpt_ui_mcp.application.authentication import AuthenticationState
from chatgpt_ui_mcp.application.authentication import AuthenticationStatus
from chatgpt_ui_mcp.application.authentication import LoginBlockedJobStore
from chatgpt_ui_mcp.application.authentication import SessionEstablishmentResult
from chatgpt_ui_mcp.orchestration.identifiers import JobId


_NOW = datetime(2026, 7, 28, tzinfo=timezone.utc)
_AWARE_UTC_ERROR = "checked_at must be timezone-aware UTC"
_UTC_ERROR = "checked_at must use UTC"
_FAILED_ERROR = "failed authentication requires an operational failure"
_UNAVAILABLE_ERROR = "unavailable authentication requires a dependency failure"
_FORBIDDEN_FAILURE_ERROR = "the authentication state does not permit a failure"
_TERMINAL_STATUS_ERROR = "session establishment requires a terminal status"


def _status(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None = None,
) -> AuthenticationStatus:
    failure = AuthenticationFailure(code=failure_code) if failure_code is not None else None
    return AuthenticationStatus(state=state, checked_at=_NOW, failure=failure)


def _result(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None = None,
) -> SessionEstablishmentResult:
    return SessionEstablishmentResult(status=_status(state, failure_code))


class RecordingProvider:
    """Record provider operations and return configured results."""

    def __init__(
        self,
        status: AuthenticationStatus,
        result: SessionEstablishmentResult,
        *,
        status_failure: Exception | None = None,
        establishment_failure: Exception | None = None,
    ) -> None:
        """Initialize configured provider responses."""
        self.configured_status: AuthenticationStatus = status
        self.configured_result: SessionEstablishmentResult = result
        self.status_failure: Exception | None = status_failure
        self.establishment_failure: Exception | None = establishment_failure
        self.calls: list[str] = []

    async def status(self) -> AuthenticationStatus:
        self.calls.append("status")
        if self.status_failure is not None:
            raise self.status_failure
        return self.configured_status

    async def establish_session(self) -> SessionEstablishmentResult:
        self.calls.append("establish_session")
        if self.establishment_failure is not None:
            raise self.establishment_failure
        return self.configured_result


class RecordingLoginBlockedJobStore:
    """Record login-blocked job resumption."""

    def __init__(
        self,
        resumed: tuple[JobId, ...],
        failure: Exception | None = None,
    ) -> None:
        """Initialize the resumption result or failure."""
        self.resumed: tuple[JobId, ...] = resumed
        self.login_required: set[JobId] = set(resumed)
        self.failure: Exception | None = failure
        self.calls: list[datetime] = []

    async def resume_login_required_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        self.calls.append(at)
        if self.failure is not None:
            raise self.failure
        self.login_required.difference_update(self.resumed)
        return self.resumed


class RecordingClock:
    """Return a configured time and record reads."""

    def __init__(self, now: datetime, failure: Exception | None = None) -> None:
        """Initialize a fixed clock value."""
        self.configured_now: datetime = now
        self.failure: Exception | None = failure
        self.calls: int = 0

    def now(self) -> datetime:
        self.calls += 1
        if self.failure is not None:
            raise self.failure
        return self.configured_now

    async def sleep(self, duration: timedelta) -> None:
        _ = duration


def _require_provider(provider: AuthenticationProvider) -> AuthenticationProvider:
    return provider


def _require_store(store: LoginBlockedJobStore) -> LoginBlockedJobStore:
    return store


def _notify_recorder(calls: list[str]) -> Callable[[], None]:
    def notify() -> None:
        calls.append("notify")

    return notify


def test_authentication_state_values_are_exact() -> None:
    assert {state.value for state in AuthenticationState} == {
        "UNKNOWN",
        "ESTABLISHING",
        "AUTHENTICATED",
        "LOGIN_REQUIRED",
        "FAILED",
        "UNAVAILABLE",
    }


def test_authentication_failure_code_values_are_exact() -> None:
    assert {code.value for code in AuthenticationFailureCode} == {
        "UI_CONTRACT_CHANGED",
        "DEPENDENCY_UNAVAILABLE",
        "INTERNAL_ERROR",
    }


@pytest.mark.parametrize(
    "model_type",
    [AuthenticationFailure, AuthenticationStatus, SessionEstablishmentResult],
)
def test_authentication_models_are_strict(
    model_type: type[BaseModel],
) -> None:
    assert model_type.model_config.get("strict") is True


@pytest.mark.parametrize(
    "model_type",
    [AuthenticationFailure, AuthenticationStatus, SessionEstablishmentResult],
)
def test_authentication_models_are_frozen(
    model_type: type[BaseModel],
) -> None:
    assert model_type.model_config.get("frozen") is True


@pytest.mark.parametrize(
    "model_type",
    [AuthenticationFailure, AuthenticationStatus, SessionEstablishmentResult],
)
def test_authentication_models_forbid_extra_fields(
    model_type: type[BaseModel],
) -> None:
    assert model_type.model_config.get("extra") == "forbid"


def test_authentication_failure_has_code_only() -> None:
    assert set(AuthenticationFailure.model_fields) == {"code"}
    with pytest.raises(ValidationError):
        _ = AuthenticationFailure.model_validate(
            {"code": AuthenticationFailureCode.INTERNAL_ERROR, "message": "detail"},
        )


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.UNKNOWN, None),
        (AuthenticationState.ESTABLISHING, None),
        (AuthenticationState.AUTHENTICATED, None),
        (AuthenticationState.LOGIN_REQUIRED, None),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
        ),
        (AuthenticationState.FAILED, AuthenticationFailureCode.INTERNAL_ERROR),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
    ],
)
def test_authentication_status_accepts_exact_state_failure_matrix(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    assert _status(state, failure_code).state is state


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.UNKNOWN, AuthenticationFailureCode.INTERNAL_ERROR),
        (
            AuthenticationState.ESTABLISHING,
            AuthenticationFailureCode.INTERNAL_ERROR,
        ),
        (
            AuthenticationState.AUTHENTICATED,
            AuthenticationFailureCode.INTERNAL_ERROR,
        ),
        (
            AuthenticationState.LOGIN_REQUIRED,
            AuthenticationFailureCode.INTERNAL_ERROR,
        ),
        (AuthenticationState.FAILED, None),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
        (AuthenticationState.UNAVAILABLE, None),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.INTERNAL_ERROR,
        ),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
        ),
    ],
)
def test_authentication_status_rejects_other_state_failure_combinations(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    with pytest.raises(ValidationError):
        _ = _status(state, failure_code)


def test_authentication_status_rejects_naive_datetime() -> None:
    with pytest.raises(ValidationError):
        _ = AuthenticationStatus(
            state=AuthenticationState.UNKNOWN,
            checked_at=_NOW.replace(tzinfo=None),
        )


def test_authentication_status_accepts_utc_datetime() -> None:
    status = AuthenticationStatus(
        state=AuthenticationState.UNKNOWN,
        checked_at=_NOW,
    )
    assert status.checked_at == _NOW


def test_authentication_status_rejects_non_utc_datetime() -> None:
    with pytest.raises(ValidationError):
        _ = AuthenticationStatus(
            state=AuthenticationState.UNKNOWN,
            checked_at=datetime(
                2026,
                7,
                28,
                tzinfo=timezone(timedelta(hours=1)),
            ),
        )


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.AUTHENTICATED, None),
        (AuthenticationState.LOGIN_REQUIRED, None),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
        ),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
    ],
)
def test_session_establishment_result_accepts_terminal_state(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    assert _result(state, failure_code).status.state is state


@pytest.mark.parametrize(
    "state",
    [AuthenticationState.UNKNOWN, AuthenticationState.ESTABLISHING],
)
def test_session_establishment_result_rejects_nonterminal_state(
    state: AuthenticationState,
) -> None:
    with pytest.raises(ValidationError):
        _ = _result(state)


def test__require_utc_checked_at_accepts_utc_datetime() -> None:
    # Pydantic exposes the decorated class validator as a bound runtime method.
    checked_at = AuthenticationStatus._require_utc_checked_at(  # pyright: ignore[reportPrivateUsage]
        _NOW,
    )
    assert checked_at == _NOW


def test__require_utc_checked_at_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match=_AWARE_UTC_ERROR):
        # Pydantic exposes the decorated class validator as a bound runtime method.
        _ = AuthenticationStatus._require_utc_checked_at(  # pyright: ignore[reportPrivateUsage]
            _NOW.replace(tzinfo=None),
        )


def test__require_utc_checked_at_rejects_non_utc_datetime() -> None:
    with pytest.raises(ValueError, match=_UTC_ERROR):
        # Pydantic exposes the decorated class validator as a bound runtime method.
        _ = AuthenticationStatus._require_utc_checked_at(  # pyright: ignore[reportPrivateUsage]
            datetime(2026, 7, 28, tzinfo=timezone(timedelta(hours=1))),
        )


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.UNKNOWN, None),
        (AuthenticationState.ESTABLISHING, None),
        (AuthenticationState.AUTHENTICATED, None),
        (AuthenticationState.LOGIN_REQUIRED, None),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
        ),
        (AuthenticationState.FAILED, AuthenticationFailureCode.INTERNAL_ERROR),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
    ],
)
def test__require_matching_failure_accepts_valid_matrix(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    status = AuthenticationStatus.model_construct(
        state=state,
        checked_at=_NOW,
        failure=(AuthenticationFailure(code=failure_code) if failure_code is not None else None),
    )
    # Pydantic's model-validator typing is a proxy although runtime binds a method.
    validated = status._require_matching_failure()  # pyright: ignore[reportCallIssue, reportPrivateUsage, reportUnknownVariableType]
    assert validated is status


@pytest.mark.parametrize(
    ("state", "failure_code", "expected_message"),
    [
        (
            AuthenticationState.AUTHENTICATED,
            AuthenticationFailureCode.INTERNAL_ERROR,
            _FORBIDDEN_FAILURE_ERROR,
        ),
        (AuthenticationState.FAILED, None, _FAILED_ERROR),
        (
            AuthenticationState.FAILED,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
            _FAILED_ERROR,
        ),
        (AuthenticationState.UNAVAILABLE, None, _UNAVAILABLE_ERROR),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.UI_CONTRACT_CHANGED,
            _UNAVAILABLE_ERROR,
        ),
    ],
)
def test__require_matching_failure_rejects_invalid_matrix(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
    expected_message: str,
) -> None:
    status = AuthenticationStatus.model_construct(
        state=state,
        checked_at=_NOW,
        failure=(AuthenticationFailure(code=failure_code) if failure_code is not None else None),
    )
    with pytest.raises(ValueError, match=expected_message):
        # Pydantic's model-validator typing is a proxy although runtime binds a method.
        _ = status._require_matching_failure()  # pyright: ignore[reportCallIssue, reportPrivateUsage, reportUnknownVariableType]


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.AUTHENTICATED, None),
        (AuthenticationState.LOGIN_REQUIRED, None),
        (AuthenticationState.FAILED, AuthenticationFailureCode.INTERNAL_ERROR),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
    ],
)
def test__require_terminal_status_accepts_terminal_state(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    result = SessionEstablishmentResult.model_construct(
        status=_status(state, failure_code),
    )
    # Pydantic's model-validator typing is a proxy although runtime binds a method.
    validated = result._require_terminal_status()  # pyright: ignore[reportCallIssue, reportPrivateUsage, reportUnknownVariableType]
    assert validated is result


@pytest.mark.parametrize(
    "state",
    [AuthenticationState.UNKNOWN, AuthenticationState.ESTABLISHING],
)
def test__require_terminal_status_rejects_nonterminal_state(
    state: AuthenticationState,
) -> None:
    result = SessionEstablishmentResult.model_construct(status=_status(state))
    with pytest.raises(ValueError, match=_TERMINAL_STATUS_ERROR):
        # Pydantic's model-validator typing is a proxy although runtime binds a method.
        _ = result._require_terminal_status()  # pyright: ignore[reportCallIssue, reportPrivateUsage, reportUnknownVariableType]


def test_authentication_provider_signatures_are_exact_and_async() -> None:
    assert str(signature(AuthenticationProvider.status)) == ("(self) -> 'AuthenticationStatus'")
    assert str(signature(AuthenticationProvider.establish_session)) == ("(self) -> 'SessionEstablishmentResult'")
    assert iscoroutinefunction(AuthenticationProvider.status)
    assert iscoroutinefunction(AuthenticationProvider.establish_session)
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.LOGIN_REQUIRED),
    )
    assert _require_provider(provider) is provider


def test_login_blocked_job_store_signature_is_exact_and_async() -> None:
    assert str(signature(LoginBlockedJobStore.resume_login_required_jobs)) == (
        "(self, *, at: 'datetime') -> 'tuple[JobId, ...]'"
    )
    assert iscoroutinefunction(LoginBlockedJobStore.resume_login_required_jobs)
    store = RecordingLoginBlockedJobStore(())
    assert _require_store(store) is store


def test_authentication_service_status_delegates_unchanged() -> None:
    configured = _status(AuthenticationState.LOGIN_REQUIRED)
    provider = RecordingProvider(configured, _result(AuthenticationState.LOGIN_REQUIRED))
    service = AuthenticationService(
        provider,
        RecordingLoginBlockedJobStore(()),
        RecordingClock(_NOW),
        _notify_recorder([]),
    )
    result = asyncio.run(service.status())
    assert result is configured
    assert provider.calls == ["status"]


def test_authentication_service_status_deliberately_propagates_provider_failure() -> None:
    failure = RuntimeError("provider status failure")
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.LOGIN_REQUIRED),
        status_failure=failure,
    )
    service = AuthenticationService(
        provider,
        RecordingLoginBlockedJobStore(()),
        RecordingClock(_NOW),
        _notify_recorder([]),
    )
    with pytest.raises(RuntimeError) as raised:
        _ = asyncio.run(service.status())
    assert raised.value is failure


def test_establish_session_deliberately_propagates_provider_failure() -> None:
    failure = RuntimeError("provider establishment failure")
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.LOGIN_REQUIRED),
        establishment_failure=failure,
    )
    store = RecordingLoginBlockedJobStore(())
    clock = RecordingClock(_NOW)
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        clock,
        _notify_recorder(notifications),
    )
    with pytest.raises(RuntimeError) as raised:
        _ = asyncio.run(service.establish_session())
    assert raised.value is failure
    assert store.calls == []
    assert clock.calls == 0
    assert notifications == []


def test_establish_session_resumes_and_notifies_once_when_authenticated() -> None:
    result = _result(AuthenticationState.AUTHENTICATED)
    provider = RecordingProvider(_status(AuthenticationState.UNKNOWN), result)
    resumed = (JobId(uuid4()), JobId(uuid4()))
    store = RecordingLoginBlockedJobStore(resumed)
    clock = RecordingClock(_NOW)
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        clock,
        _notify_recorder(notifications),
    )
    returned = asyncio.run(service.establish_session())
    assert returned is result
    assert provider.calls == ["establish_session"]
    assert store.calls == [_NOW]
    assert clock.calls == 1
    assert notifications == ["notify"]


def test_establish_session_does_not_notify_when_no_job_resumes() -> None:
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.AUTHENTICATED),
    )
    store = RecordingLoginBlockedJobStore(())
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        RecordingClock(_NOW),
        _notify_recorder(notifications),
    )
    _ = asyncio.run(service.establish_session())
    assert store.calls == [_NOW]
    assert notifications == []


@pytest.mark.parametrize(
    ("state", "failure_code"),
    [
        (AuthenticationState.LOGIN_REQUIRED, None),
        (AuthenticationState.FAILED, AuthenticationFailureCode.INTERNAL_ERROR),
        (
            AuthenticationState.UNAVAILABLE,
            AuthenticationFailureCode.DEPENDENCY_UNAVAILABLE,
        ),
    ],
)
def test_establish_session_does_not_mutate_jobs_for_nonauthenticated_result(
    state: AuthenticationState,
    failure_code: AuthenticationFailureCode | None,
) -> None:
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(state, failure_code),
    )
    store = RecordingLoginBlockedJobStore((JobId(uuid4()),))
    clock = RecordingClock(_NOW)
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        clock,
        _notify_recorder(notifications),
    )
    _ = asyncio.run(service.establish_session())
    assert store.calls == []
    assert clock.calls == 0
    assert notifications == []


def test_establish_session_deliberately_propagates_store_failure() -> None:
    failure = RuntimeError("store failure")
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.AUTHENTICATED),
    )
    store = RecordingLoginBlockedJobStore((), failure)
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        RecordingClock(_NOW),
        _notify_recorder(notifications),
    )
    with pytest.raises(RuntimeError) as raised:
        _ = asyncio.run(service.establish_session())
    assert raised.value is failure
    assert notifications == []


def test_establish_session_deliberately_propagates_clock_failure() -> None:
    failure = RuntimeError("clock failure")
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        _result(AuthenticationState.AUTHENTICATED),
    )
    store = RecordingLoginBlockedJobStore((JobId(uuid4()),))
    notifications: list[str] = []
    service = AuthenticationService(
        provider,
        store,
        RecordingClock(_NOW, failure),
        _notify_recorder(notifications),
    )
    with pytest.raises(RuntimeError) as raised:
        _ = asyncio.run(service.establish_session())
    assert raised.value is failure
    assert store.calls == []
    assert notifications == []


def test_establish_session_suppresses_and_logs_notifier_failure_after_commit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    failure = RuntimeError("notifier failure")
    result = _result(AuthenticationState.AUTHENTICATED)
    provider = RecordingProvider(
        _status(AuthenticationState.UNKNOWN),
        result,
    )
    resumed = (JobId(uuid4()),)
    store = RecordingLoginBlockedJobStore(resumed)

    def fail_notification() -> None:
        raise failure

    service = AuthenticationService(
        provider,
        store,
        RecordingClock(_NOW),
        fail_notification,
    )
    with caplog.at_level(
        logging.ERROR,
        logger="chatgpt_ui_mcp.application.authentication",
    ):
        returned = asyncio.run(service.establish_session())

    assert returned is result
    assert store.calls == [_NOW]
    assert store.login_required == set()
    assert len(caplog.records) == 1
    assert caplog.records[0].exc_info is not None
    assert caplog.records[0].exc_info[1] is failure


def test_establish_session_deliberately_propagates_notifier_base_exception() -> None:
    failure = KeyboardInterrupt()
    result = _result(AuthenticationState.AUTHENTICATED)
    store = RecordingLoginBlockedJobStore((JobId(uuid4()),))

    def fail_notification() -> None:
        raise failure

    service = AuthenticationService(
        RecordingProvider(_status(AuthenticationState.UNKNOWN), result),
        store,
        RecordingClock(_NOW),
        fail_notification,
    )

    with pytest.raises(KeyboardInterrupt) as raised:
        _ = asyncio.run(service.establish_session())

    assert raised.value is failure
    assert store.calls == [_NOW]


def test_authentication_contract_schemas_have_no_credential_vocabulary() -> None:
    forbidden_fragments = {
        "authorization",
        "credential",
        "password",
        "passkey",
        "mfa",
        "recovery",
        "cookie",
        "token",
        "header",
        "secret",
        "storage",
    }
    schemas = [
        AuthenticationFailure.model_json_schema(),
        AuthenticationStatus.model_json_schema(),
        SessionEstablishmentResult.model_json_schema(),
    ]
    emitted_schema = json.dumps(schemas, sort_keys=True).lower()
    assert all(fragment not in emitted_schema for fragment in forbidden_fragments)


def test_authentication_provider_parameters_have_no_credential_vocabulary() -> None:
    forbidden_fragments = {
        "authorization",
        "credential",
        "password",
        "passkey",
        "mfa",
        "recovery",
        "cookie",
        "token",
        "header",
        "secret",
        "storage",
    }
    parameter_names = {
        *signature(AuthenticationProvider.status).parameters,
        *signature(AuthenticationProvider.establish_session).parameters,
    }
    assert all(fragment not in name.lower() for name in parameter_names for fragment in forbidden_fragments)
