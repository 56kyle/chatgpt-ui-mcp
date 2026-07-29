"""Module containing public SDK service facades for the chatgpt_ui_mcp package."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import Protocol
from typing import TypeVar
from typing import final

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
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobState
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
from chatgpt_ui_mcp.sdk.models import PromptJob
from chatgpt_ui_mcp.sdk.models import PromptResult
from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition


if TYPE_CHECKING:
    from collections.abc import Awaitable
    from collections.abc import Callable
    from collections.abc import Mapping

    from chatgpt_ui_mcp.application.models import JobSnapshot
    from chatgpt_ui_mcp.application.ports import IdentifierFactory
    from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
    from chatgpt_ui_mcp.orchestration.identifiers import JobId


_T = TypeVar("_T")


class _ApplicationPromptService(Protocol):
    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> JobSnapshot: ...


class _ApplicationJobService(Protocol):
    async def get(self, job_id: JobId) -> JobSnapshot: ...

    async def get_result(self, job_id: JobId) -> PromptResult: ...

    async def wait(self, job_id: JobId, *, timeout: timedelta) -> PromptResult: ...

    async def cancel(self, job_id: JobId) -> JobSnapshot: ...


class _ApplicationConversationService(Protocol):
    async def create(self) -> Conversation: ...

    async def get(self, conversation_id: ConversationId) -> Conversation: ...


@dataclass(frozen=True, slots=True)
class _SnapshotErrorDefinition:
    code: PublicErrorCode
    message: str
    retry: RetryDisposition


_FAILED_JOB_MESSAGES: Mapping[PublicErrorCode, str] = MappingProxyType(
    {
        PublicErrorCode.GENERATION_TIMEOUT: "Visible response generation exceeded its configured limit.",
        PublicErrorCode.JOB_FAILED: "The job failed before producing a result.",
    }
)
_SNAPSHOT_ERROR_DEFINITIONS: Mapping[JobState, _SnapshotErrorDefinition] = MappingProxyType(
    {
        JobState.CANCELLED: _SnapshotErrorDefinition(
            code=PublicErrorCode.JOB_CANCELLED,
            message="The job was cancelled before producing a result.",
            retry=RetryDisposition.NEVER,
        ),
        JobState.EXPIRED: _SnapshotErrorDefinition(
            code=PublicErrorCode.JOB_EXPIRED,
            message="The job expired before producing a result.",
            retry=RetryDisposition.NEVER,
        ),
        JobState.LOGIN_REQUIRED: _SnapshotErrorDefinition(
            code=PublicErrorCode.LOGIN_REQUIRED,
            message="Browser authentication is required before the job can continue.",
            retry=RetryDisposition.AFTER_USER_ACTION,
        ),
        JobState.INPUT_REQUIRED: _SnapshotErrorDefinition(
            code=PublicErrorCode.INPUT_REQUIRED,
            message="Visible user input is required before the job can continue.",
            retry=RetryDisposition.AFTER_USER_ACTION,
        ),
        JobState.SUBMISSION_UNCERTAIN: _SnapshotErrorDefinition(
            code=PublicErrorCode.SUBMISSION_UNCERTAIN,
            message="Prompt submission must be reconciled before any retry.",
            retry=RetryDisposition.RECONCILE,
        ),
    }
)


def _public_error(
    ids: IdentifierFactory,
    *,
    code: PublicErrorCode,
    message: str,
    retry: RetryDisposition,
    job_id: JobId | None = None,
    conversation_id: ConversationId | None = None,
) -> PublicError:
    return PublicError(
        code=code,
        message=message,
        retry=retry,
        correlation_id=ids.new_correlation_id(),
        job_id=job_id,
        conversation_id=conversation_id,
    )


def _failed_job_error(
    ids: IdentifierFactory,
    snapshot: JobSnapshot,
) -> PublicError:
    if snapshot.error is JobFailureCode.GENERATION_TIMEOUT:
        code: PublicErrorCode = PublicErrorCode.GENERATION_TIMEOUT
    else:
        code = PublicErrorCode.JOB_FAILED
    return _public_error(
        ids,
        code=code,
        message=_FAILED_JOB_MESSAGES[code],
        retry=RetryDisposition.NEVER,
        job_id=snapshot.id,
        conversation_id=snapshot.conversation_id,
    )


def _snapshot_error(
    ids: IdentifierFactory,
    snapshot: JobSnapshot,
) -> PublicError | None:
    if snapshot.state is JobState.FAILED:
        return _failed_job_error(ids, snapshot)
    definition: _SnapshotErrorDefinition | None = _SNAPSHOT_ERROR_DEFINITIONS.get(snapshot.state)
    if definition is None:
        return None
    return _public_error(
        ids,
        code=definition.code,
        message=definition.message,
        retry=definition.retry,
        job_id=snapshot.id,
        conversation_id=snapshot.conversation_id,
    )


def _to_prompt_job(ids: IdentifierFactory, snapshot: JobSnapshot) -> PromptJob:
    return PromptJob(
        id=snapshot.id,
        conversation_id=snapshot.conversation_id,
        state=snapshot.state,
        created_at=snapshot.created_at,
        updated_at=snapshot.updated_at,
        expires_at=snapshot.expires_at,
        error=_snapshot_error(ids, snapshot),
    )


def _map_application_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError:
    if isinstance(error, ApplicationDependencyUnavailableError):
        return DependencyUnavailableError(
            _public_error(
                ids,
                code=PublicErrorCode.DEPENDENCY_UNAVAILABLE,
                message="The configured ChatGPT conversation gateway is unavailable.",
                retry=RetryDisposition.AFTER_USER_ACTION,
            )
        )
    mapped: ChatGPTUIError | None = _map_not_found_exception(ids, error)
    if mapped is not None:
        return mapped
    mapped = _map_idempotency_exception(ids, error)
    if mapped is not None:
        return mapped
    mapped = _map_result_or_wait_exception(ids, error)
    if mapped is not None:
        return mapped
    mapped = _map_terminal_exception(ids, error)
    if mapped is not None:
        return mapped
    mapped = _map_optimistic_concurrency_exception(ids, error)
    if mapped is not None:
        return mapped
    return _map_consistency_or_fallback_exception(ids, error)


def _map_not_found_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError | None:
    if isinstance(error, (JobNotFoundError, ConversationNotFoundError)):
        missing_job_id: JobId | None = error.job_id if isinstance(error, JobNotFoundError) else None
        missing_conversation_id: ConversationId | None = (
            error.conversation_id if isinstance(error, ConversationNotFoundError) else None
        )
        return NotFoundError(
            _public_error(
                ids,
                code=PublicErrorCode.NOT_FOUND,
                message="The requested object does not exist.",
                retry=RetryDisposition.NEVER,
                job_id=missing_job_id,
                conversation_id=missing_conversation_id,
            )
        )
    return None


def _map_idempotency_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError | None:
    if isinstance(error, IdempotencyConflictError):
        return SDKIdempotencyConflictError(
            _public_error(
                ids,
                code=PublicErrorCode.IDEMPOTENCY_CONFLICT,
                message="The idempotency key belongs to a different command.",
                retry=RetryDisposition.NEVER,
            )
        )
    return None


def _map_result_or_wait_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError | None:
    if isinstance(error, ApplicationResultNotReadyError):
        return ResultNotReadyError(
            _public_error(
                ids,
                code=PublicErrorCode.RESULT_NOT_READY,
                message="The requested job result is not ready.",
                retry=RetryDisposition.RETRY,
                job_id=error.job_id,
            )
        )
    if isinstance(error, ApplicationWaitTimeoutError):
        return WaitTimeoutError(
            _public_error(
                ids,
                code=PublicErrorCode.WAIT_TIMEOUT,
                message="The caller wait ended before the job completed.",
                retry=RetryDisposition.RETRY,
                job_id=error.job_id,
            )
        )
    return None


def _map_terminal_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError | None:
    if isinstance(
        error,
        (
            ApplicationJobFailedError,
            ApplicationJobCancelledError,
            ApplicationJobExpiredError,
        ),
    ):
        return _terminal_application_exception(ids, error)
    return None


def _map_optimistic_concurrency_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError | None:
    if isinstance(error, OptimisticConcurrencyError):
        return InternalError(
            _public_error(
                ids,
                code=PublicErrorCode.INTERNAL_ERROR,
                message="The requested durable state changed concurrently.",
                retry=RetryDisposition.RETRY,
                job_id=error.job_id,
            )
        )
    return None


def _map_consistency_or_fallback_exception(
    ids: IdentifierFactory,
    error: ApplicationError | ValueError,
) -> ChatGPTUIError:
    consistency_error: bool = isinstance(
        error,
        (
            CompletedResultMissingError,
            LeaseNotFoundError,
            LeaseOwnershipError,
            ApplicationInvariantError,
            ValueError,
        ),
    )
    message: str = (
        "The application encountered an internal consistency error."
        if consistency_error
        else "The application could not complete the requested operation."
    )
    job_id: JobId | None = error.job_id if isinstance(error, CompletedResultMissingError) else None
    return InternalError(
        _public_error(
            ids,
            code=PublicErrorCode.INTERNAL_ERROR,
            message=message,
            retry=RetryDisposition.NEVER,
            job_id=job_id,
        )
    )


def _terminal_application_exception(
    ids: IdentifierFactory,
    error: ApplicationJobFailedError | ApplicationJobCancelledError | ApplicationJobExpiredError,
) -> ChatGPTUIError:
    if isinstance(error, ApplicationJobFailedError):
        if error.failure_code is JobFailureCode.GENERATION_TIMEOUT:
            code: PublicErrorCode = PublicErrorCode.GENERATION_TIMEOUT
            error_type: type[GenerationTimeoutError] | type[JobFailedError] = GenerationTimeoutError
        else:
            code = PublicErrorCode.JOB_FAILED
            error_type = JobFailedError
        return error_type(
            _public_error(
                ids,
                code=code,
                message=_FAILED_JOB_MESSAGES[code],
                retry=RetryDisposition.NEVER,
                job_id=error.job_id,
            )
        )
    if isinstance(error, ApplicationJobCancelledError):
        return JobCancelledError(
            _public_error(
                ids,
                code=PublicErrorCode.JOB_CANCELLED,
                message="The job was cancelled before producing a result.",
                retry=RetryDisposition.NEVER,
                job_id=error.job_id,
            )
        )
    return JobExpiredError(
        _public_error(
            ids,
            code=PublicErrorCode.JOB_EXPIRED,
            message="The job expired before producing a result.",
            retry=RetryDisposition.NEVER,
            job_id=error.job_id,
        )
    )


async def _invoke_application(
    ids: IdentifierFactory,
    operation: Callable[[], Awaitable[_T]],
) -> _T:
    try:
        return await operation()
    except (ApplicationError, ValueError) as error:
        raise _map_application_exception(ids, error) from error


def _resolve_timeout(
    ids: IdentifierFactory,
    timeout: object,
) -> timedelta:
    if not isinstance(timeout, timedelta) or timeout <= timedelta(0):
        raise InvalidRequestError(
            _public_error(
                ids,
                code=PublicErrorCode.INVALID_REQUEST,
                message="Timeout must be a positive duration.",
                retry=RetryDisposition.NEVER,
            )
        )
    return timeout


@final
class Jobs:
    """Inspect, wait for, and cancel durable prompt jobs."""

    def __init__(
        self,
        service: _ApplicationJobService,
        ids: IdentifierFactory,
    ) -> None:
        """Create the public job facade."""
        self._service: _ApplicationJobService = service
        self._ids: IdentifierFactory = ids

    async def get(self, job_id: JobId) -> PromptJob:
        """Return a durable prompt job."""
        snapshot: JobSnapshot = await _invoke_application(
            self._ids,
            lambda: self._service.get(job_id),
        )
        return _to_prompt_job(self._ids, snapshot)

    async def get_result(self, job_id: JobId) -> PromptResult:
        """Return a completed prompt result."""
        return await _invoke_application(
            self._ids,
            lambda: self._service.get_result(job_id),
        )

    async def wait(
        self,
        job_id: JobId,
        *,
        timeout: timedelta,
    ) -> PromptResult:
        """Wait for a durable result without cancelling on caller timeout."""
        resolved_timeout: timedelta = _resolve_timeout(self._ids, timeout)
        return await _invoke_application(
            self._ids,
            lambda: self._service.wait(job_id, timeout=resolved_timeout),
        )

    async def cancel(self, job_id: JobId) -> PromptJob:
        """Request cooperative durable cancellation."""
        snapshot: JobSnapshot = await _invoke_application(
            self._ids,
            lambda: self._service.cancel(job_id),
        )
        return _to_prompt_job(self._ids, snapshot)


@final
class Prompts:
    """Start independent or managed-conversation prompt jobs."""

    def __init__(
        self,
        service: _ApplicationPromptService,
        jobs: Jobs,
        ids: IdentifierFactory,
    ) -> None:
        """Create the public prompt facade."""
        self._service: _ApplicationPromptService = service
        self._jobs: Jobs = jobs
        self._ids: IdentifierFactory = ids

    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> PromptJob:
        """Create or return one durable prompt job."""
        snapshot: JobSnapshot = await _invoke_application(
            self._ids,
            lambda: self._service.start(command, conversation_id=conversation_id),
        )
        return _to_prompt_job(self._ids, snapshot)

    async def ask(
        self,
        command: PromptCommand,
        *,
        timeout: timedelta,
        conversation_id: ConversationId | None = None,
    ) -> PromptResult:
        """Start a job and wait for its durable result."""
        resolved_timeout: timedelta = _resolve_timeout(self._ids, timeout)
        job: PromptJob = await self.start(command, conversation_id=conversation_id)
        return await self._jobs.wait(job.id, timeout=resolved_timeout)


@final
class Conversations:
    """Create, inspect, and prompt managed conversations."""

    def __init__(
        self,
        service: _ApplicationConversationService,
        prompts: Prompts,
        ids: IdentifierFactory,
    ) -> None:
        """Create the public conversation facade."""
        self._service: _ApplicationConversationService = service
        self._prompts: Prompts = prompts
        self._ids: IdentifierFactory = ids

    async def create(self) -> Conversation:
        """Create one managed conversation."""
        return await _invoke_application(self._ids, self._service.create)

    async def get(self, conversation_id: ConversationId) -> Conversation:
        """Return one managed conversation."""
        return await _invoke_application(
            self._ids,
            lambda: self._service.get(conversation_id),
        )

    async def ask(
        self,
        conversation_id: ConversationId,
        command: PromptCommand,
        *,
        timeout: timedelta,
    ) -> PromptResult:
        """Start and wait for a serialized conversation write."""
        resolved_timeout: timedelta = _resolve_timeout(self._ids, timeout)
        return await self._prompts.ask(
            command,
            timeout=resolved_timeout,
            conversation_id=conversation_id,
        )
