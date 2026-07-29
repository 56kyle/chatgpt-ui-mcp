import asyncio
import inspect
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from types import MappingProxyType
from uuid import uuid4

import pytest

from chatgpt_ui_mcp.application.exceptions import ApplicationDependencyUnavailableError
from chatgpt_ui_mcp.application.exceptions import ApplicationError
from chatgpt_ui_mcp.application.exceptions import ApplicationInvariantError
from chatgpt_ui_mcp.application.exceptions import CompletedResultMissingError
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import JobCancelledError as ApplicationJobCancelledError
from chatgpt_ui_mcp.application.exceptions import JobExpiredError as ApplicationJobExpiredError
from chatgpt_ui_mcp.application.exceptions import JobFailedError as ApplicationJobFailedError
from chatgpt_ui_mcp.application.exceptions import JobNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.exceptions import OptimisticConcurrencyError
from chatgpt_ui_mcp.application.exceptions import ResultNotReadyError as ApplicationResultNotReadyError
from chatgpt_ui_mcp.application.exceptions import WaitTimeoutError as ApplicationWaitTimeoutError
from chatgpt_ui_mcp.application.models import JobSnapshot
from chatgpt_ui_mcp.orchestration import ConversationId
from chatgpt_ui_mcp.orchestration import CorrelationId
from chatgpt_ui_mcp.orchestration import ExecutionId
from chatgpt_ui_mcp.orchestration import JobId
from chatgpt_ui_mcp.orchestration import JobState
from chatgpt_ui_mcp.orchestration import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.sdk.exceptions import ChatGPTUIError
from chatgpt_ui_mcp.sdk.exceptions import DependencyUnavailableError
from chatgpt_ui_mcp.sdk.exceptions import GenerationTimeoutError
from chatgpt_ui_mcp.sdk.exceptions import IdempotencyConflictError as SDKIdempotencyConflictError
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.exceptions import InvalidRequestError
from chatgpt_ui_mcp.sdk.exceptions import JobCancelledError
from chatgpt_ui_mcp.sdk.exceptions import JobExpiredError
from chatgpt_ui_mcp.sdk.exceptions import JobFailedError
from chatgpt_ui_mcp.sdk.exceptions import NotFoundError
from chatgpt_ui_mcp.sdk.exceptions import ResultNotReadyError
from chatgpt_ui_mcp.sdk.exceptions import WaitTimeoutError
from chatgpt_ui_mcp.sdk.models import Conversation
from chatgpt_ui_mcp.sdk.models import PromptCommand
from chatgpt_ui_mcp.sdk.models import PromptResult
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition
from chatgpt_ui_mcp.sdk.services import (
    _SNAPSHOT_ERROR_DEFINITIONS,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import Conversations
from chatgpt_ui_mcp.sdk.services import Jobs
from chatgpt_ui_mcp.sdk.services import Prompts
from chatgpt_ui_mcp.sdk.services import _failed_job_error  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk.services import _invoke_application  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk.services import (
    _map_application_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_consistency_or_fallback_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_idempotency_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_not_found_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_optimistic_concurrency_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_result_or_wait_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import (
    _map_terminal_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import _public_error  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk.services import _resolve_timeout  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk.services import _snapshot_error  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk.services import (
    _terminal_application_exception,  # pyright: ignore[reportPrivateUsage] - direct contract pin
)
from chatgpt_ui_mcp.sdk.services import _to_prompt_job  # pyright: ignore[reportPrivateUsage] - direct contract pin


_NOW = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)
_DEFAULT_TIMEOUT = timedelta(minutes=5)


class RecordingIdentifierFactory:
    def __init__(self) -> None:
        """Create an empty identifier recording."""
        self.correlations: list[CorrelationId] = []

    def new_job_id(self) -> JobId:
        return JobId(uuid4())

    def new_conversation_id(self) -> ConversationId:
        return ConversationId(uuid4())

    def new_execution_id(self) -> ExecutionId:
        return ExecutionId(uuid4())

    def new_lease_id(self) -> LeaseId:
        return LeaseId(uuid4())

    def new_correlation_id(self) -> CorrelationId:
        correlation_id = CorrelationId(uuid4())
        self.correlations.append(correlation_id)
        return correlation_id


class RecordingPromptService:
    def __init__(
        self,
        snapshot: JobSnapshot,
        error: ApplicationError | None = None,
    ) -> None:
        """Create a prompt service with one configured outcome."""
        self.snapshot: JobSnapshot = snapshot
        self.error: ApplicationError | None = error
        self.calls: list[tuple[PromptCommand, ConversationId | None]] = []

    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> JobSnapshot:
        self.calls.append((command, conversation_id))
        if self.error is not None:
            raise self.error
        return self.snapshot


class RecordingJobService:
    def __init__(
        self,
        snapshot: JobSnapshot,
        result: PromptResult,
    ) -> None:
        """Create a job service with one configured outcome."""
        self.snapshot: JobSnapshot = snapshot
        self.result: PromptResult = result
        self.error: ApplicationError | ValueError | None = None
        self.calls: list[tuple[str, JobId, timedelta | None]] = []

    def _raise_error(self) -> None:
        if self.error is not None:
            raise self.error

    async def get(self, job_id: JobId) -> JobSnapshot:
        self.calls.append(("get", job_id, None))
        self._raise_error()
        return self.snapshot

    async def get_result(self, job_id: JobId) -> PromptResult:
        self.calls.append(("get_result", job_id, None))
        self._raise_error()
        return self.result

    async def wait(self, job_id: JobId, *, timeout: timedelta) -> PromptResult:
        self.calls.append(("wait", job_id, timeout))
        self._raise_error()
        return self.result

    async def cancel(self, job_id: JobId) -> JobSnapshot:
        self.calls.append(("cancel", job_id, None))
        self._raise_error()
        return self.snapshot


class RecordingConversationService:
    def __init__(self, conversation: Conversation) -> None:
        """Create a conversation service with one configured result."""
        self.conversation: Conversation = conversation
        self.error: ApplicationError | None = None
        self.calls: list[tuple[str, ConversationId | None]] = []

    async def create(self) -> Conversation:
        self.calls.append(("create", None))
        if self.error is not None:
            raise self.error
        return self.conversation

    async def get(self, conversation_id: ConversationId) -> Conversation:
        self.calls.append(("get", conversation_id))
        if self.error is not None:
            raise self.error
        return self.conversation


def _snapshot(
    *,
    state: JobState = JobState.QUEUED,
    failure_code: JobFailureCode | None = None,
) -> JobSnapshot:
    return JobSnapshot(
        id=JobId(uuid4()),
        conversation_id=ConversationId(uuid4()),
        state=state,
        created_at=_NOW,
        updated_at=_NOW,
        expires_at=_NOW + timedelta(minutes=15),
        error=failure_code,
    )


def _result(snapshot: JobSnapshot) -> PromptResult:
    return PromptResult(
        job_id=snapshot.id,
        conversation_id=snapshot.conversation_id,
        response="visible response",
        completed_at=_NOW,
    )


def _services(
    snapshot: JobSnapshot,
) -> tuple[
    RecordingIdentifierFactory,
    RecordingPromptService,
    RecordingJobService,
    Jobs,
    Prompts,
]:
    ids = RecordingIdentifierFactory()
    prompt_service = RecordingPromptService(snapshot)
    job_service = RecordingJobService(snapshot, _result(snapshot))
    jobs = Jobs(job_service, ids)
    prompts = Prompts(prompt_service, jobs, ids)
    return ids, prompt_service, job_service, jobs, prompts


def test_prompts_start_delegates_and_maps_snapshot() -> None:
    snapshot = _snapshot()
    ids, prompt_service, _, _, prompts = _services(snapshot)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")
    conversation_id = ConversationId(uuid4())

    job = asyncio.run(
        prompts.start(
            command,
            conversation_id=conversation_id,
        )
    )

    assert prompt_service.calls == [(command, conversation_id)]
    assert job.id == snapshot.id
    assert job.error is None
    assert ids.correlations == []


@pytest.mark.parametrize(
    ("state", "failure_code", "error_code", "retry"),
    [
        (
            JobState.FAILED,
            JobFailureCode.GENERATION_TIMEOUT,
            PublicErrorCode.GENERATION_TIMEOUT,
            RetryDisposition.NEVER,
        ),
        (
            JobState.FAILED,
            JobFailureCode.FAILURE_CONFIRMED,
            PublicErrorCode.JOB_FAILED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.CANCELLED,
            None,
            PublicErrorCode.JOB_CANCELLED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.EXPIRED,
            None,
            PublicErrorCode.JOB_EXPIRED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.LOGIN_REQUIRED,
            None,
            PublicErrorCode.LOGIN_REQUIRED,
            RetryDisposition.AFTER_USER_ACTION,
        ),
        (
            JobState.INPUT_REQUIRED,
            None,
            PublicErrorCode.INPUT_REQUIRED,
            RetryDisposition.AFTER_USER_ACTION,
        ),
        (
            JobState.SUBMISSION_UNCERTAIN,
            None,
            PublicErrorCode.SUBMISSION_UNCERTAIN,
            RetryDisposition.RECONCILE,
        ),
    ],
)
def test_prompts_start_derives_public_error(
    state: JobState,
    failure_code: JobFailureCode | None,
    error_code: PublicErrorCode,
    retry: RetryDisposition,
) -> None:
    snapshot = _snapshot(state=state, failure_code=failure_code)
    ids, _, _, _, prompts = _services(snapshot)

    job = asyncio.run(prompts.start(PromptCommand(prompt="hello", idempotency_key="request-1")))

    assert job.error is not None
    assert job.error.code is error_code
    assert job.error.retry is retry
    assert job.error.correlation_id == ids.correlations[-1]
    assert job.error.job_id == snapshot.id
    assert job.error.conversation_id == snapshot.conversation_id


def test_prompts_ask_is_start_then_wait() -> None:
    snapshot = _snapshot()
    _, prompt_service, job_service, _, prompts = _services(snapshot)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")

    result = asyncio.run(prompts.ask(command, timeout=_DEFAULT_TIMEOUT))

    assert result == _result(snapshot)
    assert prompt_service.calls == [(command, None)]
    assert job_service.calls == [("wait", snapshot.id, _DEFAULT_TIMEOUT)]


def test_prompts_ask_does_not_cancel_after_wait_timeout() -> None:
    snapshot = _snapshot()
    _, _, job_service, _, prompts = _services(snapshot)
    job_service.error = ApplicationWaitTimeoutError(snapshot.id, snapshot.state)

    with pytest.raises(WaitTimeoutError):
        _ = asyncio.run(
            prompts.ask(
                PromptCommand(prompt="hello", idempotency_key="request-1"),
                timeout=_DEFAULT_TIMEOUT,
            )
        )

    assert [call[0] for call in job_service.calls] == ["wait"]


@pytest.mark.parametrize(
    "timeout",
    [timedelta(0), timedelta(seconds=-1), 1, 0.5, True],
)
def test_prompts_ask_rejects_invalid_timeout_before_start(timeout: object) -> None:
    snapshot = _snapshot()
    _, prompt_service, job_service, _, prompts = _services(snapshot)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")

    with pytest.raises(InvalidRequestError):
        _ = asyncio.run(
            prompts.ask(
                command,
                timeout=timeout,  # pyright: ignore[reportArgumentType] - runtime boundary validation
            )
        )

    assert prompt_service.calls == []
    assert job_service.calls == []


def test_jobs_get_delegates() -> None:
    snapshot = _snapshot()
    _, _, job_service, jobs, _ = _services(snapshot)

    job = asyncio.run(jobs.get(snapshot.id))

    assert job.id == snapshot.id
    assert job_service.calls == [("get", snapshot.id, None)]


def test_jobs_get_result_delegates() -> None:
    snapshot = _snapshot()
    _, _, job_service, jobs, _ = _services(snapshot)

    result = asyncio.run(jobs.get_result(snapshot.id))

    assert result == _result(snapshot)
    assert job_service.calls == [("get_result", snapshot.id, None)]


def test_jobs_wait_delegates() -> None:
    snapshot = _snapshot()
    _, _, job_service, jobs, _ = _services(snapshot)

    result = asyncio.run(jobs.wait(snapshot.id, timeout=timedelta(seconds=7)))

    assert result == _result(snapshot)
    assert job_service.calls == [("wait", snapshot.id, timedelta(seconds=7))]


def test_jobs_cancel_delegates() -> None:
    snapshot = _snapshot()
    _, _, job_service, jobs, _ = _services(snapshot)

    cancelled = asyncio.run(jobs.cancel(snapshot.id))

    assert cancelled.id == snapshot.id
    assert job_service.calls == [("cancel", snapshot.id, None)]


@pytest.mark.parametrize(
    "timeout",
    [timedelta(0), timedelta(seconds=-1), 1, 0.5, True],
)
def test_jobs_wait_rejects_invalid_timeout(timeout: object) -> None:
    snapshot = _snapshot()
    ids, _, job_service, jobs, _ = _services(snapshot)

    with pytest.raises(InvalidRequestError) as raised:
        _ = asyncio.run(
            jobs.wait(
                snapshot.id,
                timeout=timeout,  # pyright: ignore[reportArgumentType] - runtime boundary validation
            )
        )

    assert raised.value.error.code is PublicErrorCode.INVALID_REQUEST
    assert raised.value.error.correlation_id == ids.correlations[-1]
    assert job_service.calls == []


def _conversations(
    snapshot: JobSnapshot,
) -> tuple[
    RecordingConversationService,
    RecordingPromptService,
    RecordingJobService,
    Conversations,
]:
    ids, prompt_service, job_service, _, prompts = _services(snapshot)
    conversation = Conversation(
        id=snapshot.conversation_id,
        created_at=_NOW,
        updated_at=_NOW,
    )
    service = RecordingConversationService(conversation)
    return service, prompt_service, job_service, Conversations(service, prompts, ids)


def test_conversations_create_delegates() -> None:
    snapshot = _snapshot()
    service, _, _, conversations = _conversations(snapshot)

    created = asyncio.run(conversations.create())

    assert created == service.conversation
    assert service.calls == [("create", None)]


def test_conversations_get_delegates() -> None:
    snapshot = _snapshot()
    service, _, _, conversations = _conversations(snapshot)

    found = asyncio.run(conversations.get(service.conversation.id))

    assert found == service.conversation
    assert service.calls == [("get", service.conversation.id)]


def test_conversations_ask_delegates() -> None:
    snapshot = _snapshot()
    service, _, job_service, conversations = _conversations(snapshot)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")

    result = asyncio.run(
        conversations.ask(
            service.conversation.id,
            command,
            timeout=timedelta(seconds=9),
        )
    )

    assert result == _result(snapshot)
    assert service.calls == []
    assert job_service.calls == [("wait", snapshot.id, timedelta(seconds=9))]


@pytest.mark.parametrize(
    "timeout",
    [timedelta(0), timedelta(seconds=-1), 1, 0.5, True],
)
def test_conversations_ask_rejects_invalid_timeout_before_delegation(
    timeout: object,
) -> None:
    snapshot = _snapshot()
    service, prompt_service, job_service, conversations = _conversations(snapshot)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")

    with pytest.raises(InvalidRequestError):
        _ = asyncio.run(
            conversations.ask(
                service.conversation.id,
                command,
                timeout=timeout,  # pyright: ignore[reportArgumentType] - runtime boundary validation
            )
        )

    assert service.calls == []
    assert prompt_service.calls == []
    assert job_service.calls == []


def test_prompts_constructor_signature_is_exact() -> None:
    assert str(inspect.signature(Prompts)) == (
        "(service: '_ApplicationPromptService', jobs: 'Jobs', ids: 'IdentifierFactory') -> 'None'"
    )


def test_prompts_start_signature_is_exact() -> None:
    assert str(inspect.signature(Prompts.start)) == (
        "(self, command: 'PromptCommand', *, conversation_id: 'ConversationId | None' = None) -> 'PromptJob'"
    )


def test_prompts_ask_signature_is_exact() -> None:
    assert str(inspect.signature(Prompts.ask)) == (
        "(self, command: 'PromptCommand', *, timeout: 'timedelta', "
        "conversation_id: 'ConversationId | None' = None) -> 'PromptResult'"
    )


def test_jobs_constructor_signature_is_exact() -> None:
    assert str(inspect.signature(Jobs)) == ("(service: '_ApplicationJobService', ids: 'IdentifierFactory') -> 'None'")


def test_jobs_get_signature_is_exact() -> None:
    assert str(inspect.signature(Jobs.get)) == ("(self, job_id: 'JobId') -> 'PromptJob'")


def test_jobs_get_result_signature_is_exact() -> None:
    assert str(inspect.signature(Jobs.get_result)) == ("(self, job_id: 'JobId') -> 'PromptResult'")


def test_jobs_wait_signature_is_exact() -> None:
    assert str(inspect.signature(Jobs.wait)) == ("(self, job_id: 'JobId', *, timeout: 'timedelta') -> 'PromptResult'")


def test_jobs_cancel_signature_is_exact() -> None:
    assert str(inspect.signature(Jobs.cancel)) == ("(self, job_id: 'JobId') -> 'PromptJob'")


def test_conversations_constructor_signature_is_exact() -> None:
    assert str(inspect.signature(Conversations)) == (
        "(service: '_ApplicationConversationService', prompts: 'Prompts', ids: 'IdentifierFactory') -> 'None'"
    )


def test_conversations_create_signature_is_exact() -> None:
    assert str(inspect.signature(Conversations.create)) == ("(self) -> 'Conversation'")


def test_conversations_get_signature_is_exact() -> None:
    assert str(inspect.signature(Conversations.get)) == ("(self, conversation_id: 'ConversationId') -> 'Conversation'")


def test_conversations_ask_signature_is_exact() -> None:
    assert str(inspect.signature(Conversations.ask)) == (
        "(self, conversation_id: 'ConversationId', command: 'PromptCommand', *, timeout: 'timedelta') -> 'PromptResult'"
    )


def test__public_error() -> None:
    ids = RecordingIdentifierFactory()
    job_id = JobId(uuid4())

    error = _public_error(
        ids,
        code=PublicErrorCode.RESULT_NOT_READY,
        message="The result is not ready.",
        retry=RetryDisposition.RETRY,
        job_id=job_id,
    )

    assert error.correlation_id == ids.correlations[-1]
    assert error.job_id == job_id


@pytest.mark.parametrize(
    ("failure_code", "expected_code"),
    [
        (
            JobFailureCode.GENERATION_TIMEOUT,
            PublicErrorCode.GENERATION_TIMEOUT,
        ),
        (
            JobFailureCode.FAILURE_CONFIRMED,
            PublicErrorCode.JOB_FAILED,
        ),
    ],
)
def test__failed_job_error(
    failure_code: JobFailureCode,
    expected_code: PublicErrorCode,
) -> None:
    ids = RecordingIdentifierFactory()
    snapshot = _snapshot(
        state=JobState.FAILED,
        failure_code=failure_code,
    )

    error = _failed_job_error(ids, snapshot)

    assert error.code is expected_code
    assert error.retry is RetryDisposition.NEVER
    assert error.correlation_id == ids.correlations[-1]
    assert error.job_id == snapshot.id
    assert error.conversation_id == snapshot.conversation_id


@pytest.mark.parametrize(
    ("state", "failure_code", "expected_code", "expected_retry"),
    [
        (
            JobState.FAILED,
            JobFailureCode.GENERATION_TIMEOUT,
            PublicErrorCode.GENERATION_TIMEOUT,
            RetryDisposition.NEVER,
        ),
        (
            JobState.FAILED,
            JobFailureCode.FAILURE_CONFIRMED,
            PublicErrorCode.JOB_FAILED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.CANCELLED,
            None,
            PublicErrorCode.JOB_CANCELLED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.EXPIRED,
            None,
            PublicErrorCode.JOB_EXPIRED,
            RetryDisposition.NEVER,
        ),
        (
            JobState.LOGIN_REQUIRED,
            None,
            PublicErrorCode.LOGIN_REQUIRED,
            RetryDisposition.AFTER_USER_ACTION,
        ),
        (
            JobState.INPUT_REQUIRED,
            None,
            PublicErrorCode.INPUT_REQUIRED,
            RetryDisposition.AFTER_USER_ACTION,
        ),
        (
            JobState.SUBMISSION_UNCERTAIN,
            None,
            PublicErrorCode.SUBMISSION_UNCERTAIN,
            RetryDisposition.RECONCILE,
        ),
    ],
)
def test__snapshot_error_with_public_error(
    state: JobState,
    failure_code: JobFailureCode | None,
    expected_code: PublicErrorCode,
    expected_retry: RetryDisposition,
) -> None:
    ids = RecordingIdentifierFactory()
    snapshot = _snapshot(state=state, failure_code=failure_code)

    error = _snapshot_error(ids, snapshot)

    assert error is not None
    assert error.code is expected_code
    assert error.retry is expected_retry
    assert error.correlation_id == ids.correlations[-1]
    assert error.job_id == snapshot.id
    assert error.conversation_id == snapshot.conversation_id


@pytest.mark.parametrize(
    "state",
    [
        JobState.QUEUED,
        JobState.LEASED,
        JobState.SUBMITTING,
        JobState.GENERATING,
        JobState.STABILIZING,
        JobState.CANCEL_REQUESTED,
        JobState.COMPLETED,
    ],
)
def test__snapshot_error_without_public_error(state: JobState) -> None:
    ids = RecordingIdentifierFactory()

    error = _snapshot_error(ids, _snapshot(state=state))

    assert error is None
    assert ids.correlations == []


def test__snapshot_error_definitions_are_immutable_and_complete() -> None:
    assert isinstance(_SNAPSHOT_ERROR_DEFINITIONS, MappingProxyType)
    assert set(_SNAPSHOT_ERROR_DEFINITIONS) == {
        JobState.CANCELLED,
        JobState.EXPIRED,
        JobState.LOGIN_REQUIRED,
        JobState.INPUT_REQUIRED,
        JobState.SUBMISSION_UNCERTAIN,
    }


def test__to_prompt_job() -> None:
    ids = RecordingIdentifierFactory()
    snapshot = _snapshot(state=JobState.CANCELLED)

    job = _to_prompt_job(ids, snapshot)

    assert job.id == snapshot.id
    assert job.error is not None
    assert job.error.code is PublicErrorCode.JOB_CANCELLED


@pytest.mark.parametrize(
    ("application_error", "exception_type", "code"),
    [
        (
            ApplicationJobFailedError(
                JobId(uuid4()),
                JobFailureCode.GENERATION_TIMEOUT,
            ),
            GenerationTimeoutError,
            PublicErrorCode.GENERATION_TIMEOUT,
        ),
        (
            ApplicationJobFailedError(
                JobId(uuid4()),
                JobFailureCode.FAILURE_CONFIRMED,
            ),
            JobFailedError,
            PublicErrorCode.JOB_FAILED,
        ),
        (
            ApplicationJobCancelledError(JobId(uuid4())),
            JobCancelledError,
            PublicErrorCode.JOB_CANCELLED,
        ),
        (
            ApplicationJobExpiredError(JobId(uuid4())),
            JobExpiredError,
            PublicErrorCode.JOB_EXPIRED,
        ),
    ],
)
def test__terminal_application_exception(
    application_error: (ApplicationJobFailedError | ApplicationJobCancelledError | ApplicationJobExpiredError),
    exception_type: type[ChatGPTUIError],
    code: PublicErrorCode,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _terminal_application_exception(
        ids,
        application_error,
    )

    assert isinstance(exception, exception_type)
    assert exception.error.code is code
    assert exception.error.retry is RetryDisposition.NEVER
    assert exception.error.correlation_id == ids.correlations[-1]
    assert exception.error.job_id == application_error.job_id
    assert exception.error.conversation_id is None


@pytest.mark.parametrize(
    "application_error",
    [
        JobNotFoundError(JobId(uuid4())),
        ConversationNotFoundError(ConversationId(uuid4())),
    ],
)
def test__map_not_found_exception_with_matching_error(
    application_error: JobNotFoundError | ConversationNotFoundError,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_not_found_exception(ids, application_error)

    assert isinstance(exception, NotFoundError)
    assert exception.error.code is PublicErrorCode.NOT_FOUND
    assert exception.error.retry is RetryDisposition.NEVER
    assert len(ids.correlations) == 1
    assert exception.error.correlation_id == ids.correlations[0]
    if isinstance(application_error, JobNotFoundError):
        assert exception.error.job_id == application_error.job_id
        assert exception.error.conversation_id is None
    else:
        assert exception.error.job_id is None
        assert exception.error.conversation_id == application_error.conversation_id


def test__map_not_found_exception_with_unmatched_error_returns_none() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_not_found_exception(ids, ApplicationError("unmatched"))

    assert exception is None
    assert ids.correlations == []


def test__map_idempotency_exception_with_matching_error() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_idempotency_exception(ids, IdempotencyConflictError("request-1"))

    assert isinstance(exception, SDKIdempotencyConflictError)
    assert exception.error.code is PublicErrorCode.IDEMPOTENCY_CONFLICT
    assert exception.error.retry is RetryDisposition.NEVER
    assert len(ids.correlations) == 1


def test__map_idempotency_exception_with_unmatched_error_returns_none() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_idempotency_exception(ids, ApplicationError("unmatched"))

    assert exception is None
    assert ids.correlations == []


@pytest.mark.parametrize(
    ("application_error", "exception_type", "code"),
    [
        (
            ApplicationResultNotReadyError(JobId(uuid4()), JobState.GENERATING),
            ResultNotReadyError,
            PublicErrorCode.RESULT_NOT_READY,
        ),
        (
            ApplicationWaitTimeoutError(JobId(uuid4()), JobState.GENERATING),
            WaitTimeoutError,
            PublicErrorCode.WAIT_TIMEOUT,
        ),
    ],
)
def test__map_result_or_wait_exception_with_matching_error(
    application_error: ApplicationResultNotReadyError | ApplicationWaitTimeoutError,
    exception_type: type[ChatGPTUIError],
    code: PublicErrorCode,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_result_or_wait_exception(ids, application_error)

    assert isinstance(exception, exception_type)
    assert exception.error.code is code
    assert exception.error.retry is RetryDisposition.RETRY
    assert exception.error.job_id == application_error.job_id
    assert len(ids.correlations) == 1


def test__map_result_or_wait_exception_with_unmatched_error_returns_none() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_result_or_wait_exception(ids, ApplicationError("unmatched"))

    assert exception is None
    assert ids.correlations == []


def test__map_terminal_exception_with_matching_error() -> None:
    ids = RecordingIdentifierFactory()
    application_error = ApplicationJobCancelledError(JobId(uuid4()))

    exception = _map_terminal_exception(ids, application_error)

    assert isinstance(exception, JobCancelledError)
    assert exception.error.code is PublicErrorCode.JOB_CANCELLED
    assert exception.error.retry is RetryDisposition.NEVER
    assert exception.error.job_id == application_error.job_id
    assert len(ids.correlations) == 1


def test__map_terminal_exception_with_unmatched_error_returns_none() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_terminal_exception(ids, ApplicationError("unmatched"))

    assert exception is None
    assert ids.correlations == []


def test__map_optimistic_concurrency_exception_with_matching_error() -> None:
    ids = RecordingIdentifierFactory()
    application_error = OptimisticConcurrencyError(JobId(uuid4()), 1, 2)

    exception = _map_optimistic_concurrency_exception(ids, application_error)

    assert isinstance(exception, InternalError)
    assert exception.error.code is PublicErrorCode.INTERNAL_ERROR
    assert exception.error.retry is RetryDisposition.RETRY
    assert exception.error.job_id == application_error.job_id
    assert len(ids.correlations) == 1


def test__map_optimistic_concurrency_exception_with_unmatched_error_returns_none() -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_optimistic_concurrency_exception(ids, ApplicationError("unmatched"))

    assert exception is None
    assert ids.correlations == []


@pytest.mark.parametrize(
    ("application_error", "expected_message"),
    [
        (
            ApplicationInvariantError("invariant failed"),
            "The application encountered an internal consistency error.",
        ),
        (
            ApplicationError("application failed"),
            "The application could not complete the requested operation.",
        ),
    ],
)
def test__map_consistency_or_fallback_exception(
    application_error: ApplicationError,
    expected_message: str,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_consistency_or_fallback_exception(ids, application_error)

    assert isinstance(exception, InternalError)
    assert exception.error.message == expected_message
    assert len(ids.correlations) == 1


def test__invoke_application() -> None:
    ids = RecordingIdentifierFactory()
    snapshot = _snapshot()

    async def return_snapshot() -> JobSnapshot:
        return snapshot

    result = asyncio.run(_invoke_application(ids, return_snapshot))

    assert result is snapshot


def test__invoke_application_with_failure() -> None:
    ids = RecordingIdentifierFactory()
    job_id = JobId(uuid4())

    async def raise_not_found() -> JobSnapshot:
        raise JobNotFoundError(job_id)

    with pytest.raises(NotFoundError) as raised:
        _ = asyncio.run(_invoke_application(ids, raise_not_found))

    assert raised.value.error.job_id == job_id


@pytest.mark.parametrize(
    "timeout",
    [
        timedelta(microseconds=1),
        timedelta(seconds=1),
        timedelta(days=1),
    ],
)
def test__resolve_timeout_with_valid_timeout(timeout: timedelta) -> None:
    ids = RecordingIdentifierFactory()

    assert _resolve_timeout(ids, timeout) == timeout
    assert ids.correlations == []


@pytest.mark.parametrize(
    "invalid_timeout",
    [
        timedelta(0),
        timedelta(microseconds=-1),
        1,
        0.5,
        True,
        None,
        "1",
    ],
)
def test__resolve_timeout_with_invalid_timeout(invalid_timeout: object) -> None:
    ids = RecordingIdentifierFactory()

    with pytest.raises(InvalidRequestError):
        _ = _resolve_timeout(ids, invalid_timeout)


_APPLICATION_ERROR_CASES: tuple[
    tuple[
        ApplicationError | ValueError,
        type[ChatGPTUIError],
        PublicErrorCode,
        RetryDisposition,
    ],
    ...,
] = (
    (
        ApplicationDependencyUnavailableError("gateway unavailable"),
        DependencyUnavailableError,
        PublicErrorCode.DEPENDENCY_UNAVAILABLE,
        RetryDisposition.AFTER_USER_ACTION,
    ),
    (
        JobNotFoundError(JobId(uuid4())),
        NotFoundError,
        PublicErrorCode.NOT_FOUND,
        RetryDisposition.NEVER,
    ),
    (
        ConversationNotFoundError(ConversationId(uuid4())),
        NotFoundError,
        PublicErrorCode.NOT_FOUND,
        RetryDisposition.NEVER,
    ),
    (
        IdempotencyConflictError("request-1"),
        SDKIdempotencyConflictError,
        PublicErrorCode.IDEMPOTENCY_CONFLICT,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationResultNotReadyError(JobId(uuid4()), JobState.GENERATING),
        ResultNotReadyError,
        PublicErrorCode.RESULT_NOT_READY,
        RetryDisposition.RETRY,
    ),
    (
        ApplicationWaitTimeoutError(JobId(uuid4()), JobState.GENERATING),
        WaitTimeoutError,
        PublicErrorCode.WAIT_TIMEOUT,
        RetryDisposition.RETRY,
    ),
    (
        ApplicationJobFailedError(
            JobId(uuid4()),
            JobFailureCode.GENERATION_TIMEOUT,
        ),
        GenerationTimeoutError,
        PublicErrorCode.GENERATION_TIMEOUT,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationJobFailedError(
            JobId(uuid4()),
            JobFailureCode.FAILURE_CONFIRMED,
        ),
        JobFailedError,
        PublicErrorCode.JOB_FAILED,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationJobCancelledError(JobId(uuid4())),
        JobCancelledError,
        PublicErrorCode.JOB_CANCELLED,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationJobExpiredError(JobId(uuid4())),
        JobExpiredError,
        PublicErrorCode.JOB_EXPIRED,
        RetryDisposition.NEVER,
    ),
    (
        OptimisticConcurrencyError(JobId(uuid4()), 1, 2),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.RETRY,
    ),
    (
        CompletedResultMissingError(JobId(uuid4())),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
    (
        LeaseNotFoundError(LeaseId(uuid4())),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
    (
        LeaseOwnershipError(LeaseId(uuid4()), ExecutionId(uuid4())),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationInvariantError("invariant failed"),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
    (
        ApplicationError("application failed"),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
    (
        ValueError("invalid application state"),
        InternalError,
        PublicErrorCode.INTERNAL_ERROR,
        RetryDisposition.NEVER,
    ),
)


@pytest.mark.parametrize(
    ("application_error", "exception_type", "code", "retry"),
    _APPLICATION_ERROR_CASES,
)
def test__map_application_exception(
    application_error: ApplicationError | ValueError,
    exception_type: type[ChatGPTUIError],
    code: PublicErrorCode,
    retry: RetryDisposition,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_application_exception(ids, application_error)

    assert isinstance(exception, exception_type)
    assert exception.error.code is code
    assert exception.error.retry is retry
    assert exception.error.correlation_id == ids.correlations[-1]
    assert len(ids.correlations) == 1
    if isinstance(application_error, ConversationNotFoundError):
        assert exception.error.conversation_id == application_error.conversation_id
    else:
        assert exception.error.conversation_id is None
    if isinstance(
        application_error,
        (
            JobNotFoundError,
            ApplicationResultNotReadyError,
            ApplicationWaitTimeoutError,
            ApplicationJobFailedError,
            ApplicationJobCancelledError,
            ApplicationJobExpiredError,
            OptimisticConcurrencyError,
            CompletedResultMissingError,
        ),
    ):
        assert exception.error.job_id == application_error.job_id
    else:
        assert exception.error.job_id is None


@pytest.mark.parametrize(
    ("application_error", "expected_message"),
    [
        (
            ApplicationInvariantError("invariant failed"),
            "The application encountered an internal consistency error.",
        ),
        (
            ApplicationError("application failed"),
            "The application could not complete the requested operation.",
        ),
    ],
)
def test__map_application_exception_with_internal_error_message(
    application_error: ApplicationError,
    expected_message: str,
) -> None:
    ids = RecordingIdentifierFactory()

    exception = _map_application_exception(ids, application_error)

    assert isinstance(exception, InternalError)
    assert exception.error.message == expected_message


@pytest.mark.parametrize(
    ("application_error", "exception_type", "code", "retry"),
    _APPLICATION_ERROR_CASES,
)
def test_application_exception_mapping(
    application_error: ApplicationError | ValueError,
    exception_type: type[ChatGPTUIError],
    code: PublicErrorCode,
    retry: RetryDisposition,
) -> None:
    snapshot = _snapshot()
    ids, _, job_service, jobs, _ = _services(snapshot)
    job_service.error = application_error

    with pytest.raises(exception_type) as raised:
        _ = asyncio.run(jobs.get(snapshot.id))

    assert raised.value.error.code is code
    assert raised.value.error.retry is retry
    assert raised.value.error.correlation_id == ids.correlations[-1]
    if isinstance(application_error, ConversationNotFoundError):
        assert raised.value.error.conversation_id == application_error.conversation_id
    elif isinstance(
        application_error,
        (
            JobNotFoundError,
            ApplicationResultNotReadyError,
            ApplicationWaitTimeoutError,
            ApplicationJobFailedError,
            ApplicationJobCancelledError,
            ApplicationJobExpiredError,
            OptimisticConcurrencyError,
            CompletedResultMissingError,
        ),
    ):
        assert raised.value.error.job_id == application_error.job_id
    else:
        assert raised.value.error.job_id is None
        assert raised.value.error.conversation_id is None
