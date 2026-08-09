"""Module containing application services for the chatgpt_ui_mcp package."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import TYPE_CHECKING
from typing import Protocol
from typing import final

from chatgpt_ui_mcp.application.exceptions import CompletedResultMissingError
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import JobCancelledError
from chatgpt_ui_mcp.application.exceptions import JobExpiredError
from chatgpt_ui_mcp.application.exceptions import JobFailedError
from chatgpt_ui_mcp.application.exceptions import JobNotFoundError
from chatgpt_ui_mcp.application.exceptions import ResultNotReadyError
from chatgpt_ui_mcp.application.exceptions import WaitTimeoutError
from chatgpt_ui_mcp.orchestration.jobs import JobState


_LOGGER = logging.getLogger(__name__)


if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from chatgpt_ui_mcp.application.models import Conversation
    from chatgpt_ui_mcp.application.models import CreateJobResult
    from chatgpt_ui_mcp.application.models import JobSnapshot
    from chatgpt_ui_mcp.application.models import PromptCommand
    from chatgpt_ui_mcp.application.models import PromptResult
    from chatgpt_ui_mcp.application.ports import Clock
    from chatgpt_ui_mcp.application.ports import SubmissionReadiness
    from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
    from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
    from chatgpt_ui_mcp.orchestration.identifiers import JobId
    from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode


class _ConversationStore(Protocol):
    async def create_conversation(
        self,
        conversation_id: ConversationId,
        *,
        at: datetime,
    ) -> Conversation: ...

    async def get_conversation(
        self,
        conversation_id: ConversationId,
    ) -> Conversation | None: ...


class _PromptStore(Protocol):
    async def create_or_get_job(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None,
        new_conversation_id: ConversationId | None,
        job_id: JobId,
        correlation_id: CorrelationId,
        created_at: datetime,
        expires_at: datetime,
    ) -> CreateJobResult: ...


class _JobStore(Protocol):
    async def get_job(self, job_id: JobId) -> JobSnapshot | None: ...

    async def get_result(self, job_id: JobId) -> PromptResult | None: ...

    async def request_cancellation(
        self,
        job_id: JobId,
        *,
        at: datetime,
    ) -> JobSnapshot: ...


class _ConversationIdentifierFactory(Protocol):
    def new_conversation_id(self) -> ConversationId: ...


class _PromptIdentifierFactory(Protocol):
    def new_conversation_id(self) -> ConversationId: ...

    def new_job_id(self) -> JobId: ...

    def new_correlation_id(self) -> CorrelationId: ...


@final
class ConversationService:
    """Create and retrieve managed conversations."""

    def __init__(
        self,
        store: _ConversationStore,
        clock: Clock,
        ids: _ConversationIdentifierFactory,
    ) -> None:
        """Create a service over explicit persistence, time, and identifier ports."""
        self._store: _ConversationStore = store
        self._clock: Clock = clock
        self._ids: _ConversationIdentifierFactory = ids

    async def create(self) -> Conversation:
        """Create and return one managed conversation."""
        return await self._store.create_conversation(
            self._ids.new_conversation_id(),
            at=self._clock.now(),
        )

    async def get(self, conversation_id: ConversationId) -> Conversation:
        """Return a managed conversation or raise ConversationNotFoundError."""
        conversation: Conversation | None = await self._store.get_conversation(conversation_id)
        if conversation is None:
            raise ConversationNotFoundError(conversation_id)
        return conversation


@final
class PromptService:
    """Create durable prompt jobs and notify waiting workers."""

    def __init__(
        self,
        store: _PromptStore,
        clock: Clock,
        ids: _PromptIdentifierFactory,
        job_lifetime: timedelta,
        notify_work: Callable[[], None],
        submission_readiness: SubmissionReadiness,
    ) -> None:
        """Create a prompt service with a bounded durable job lifetime."""
        _require_positive_duration(job_lifetime, name="job_lifetime")
        self._store: _PromptStore = store
        self._clock: Clock = clock
        self._ids: _PromptIdentifierFactory = ids
        self._job_lifetime: timedelta = job_lifetime
        self._notify_work: Callable[[], None] = notify_work
        self._submission_readiness: SubmissionReadiness = submission_readiness

    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> JobSnapshot:
        """Create a job or raise ConversationNotFoundError or IdempotencyConflictError."""
        await self._submission_readiness.ensure_ready()
        if conversation_id is None:
            explicit_conversation_id: ConversationId | None = None
            new_conversation_id: ConversationId | None = self._ids.new_conversation_id()
        else:
            explicit_conversation_id = conversation_id
            new_conversation_id = None

        created_at: datetime = self._clock.now()
        correlation_id: CorrelationId = command.correlation_id or self._ids.new_correlation_id()
        result: CreateJobResult = await self._store.create_or_get_job(
            command,
            conversation_id=explicit_conversation_id,
            new_conversation_id=new_conversation_id,
            job_id=self._ids.new_job_id(),
            correlation_id=correlation_id,
            created_at=created_at,
            expires_at=created_at + self._job_lifetime,
        )
        if result.created:
            self._notify_created_job()
        return result.snapshot

    def _notify_created_job(self) -> None:
        try:
            self._notify_work()
        except Exception:  # noqa: BLE001 - durable polling remains authoritative
            _LOGGER.error("Work notification failed after durable prompt job creation")


@final
class JobService:
    """Inspect, wait for, and cancel durable prompt jobs."""

    def __init__(
        self,
        store: _JobStore,
        clock: Clock,
        poll_interval: timedelta,
    ) -> None:
        """Create a job service with a positive durable polling interval."""
        _require_positive_duration(poll_interval, name="poll_interval")
        self._store: _JobStore = store
        self._clock: Clock = clock
        self._poll_interval: timedelta = poll_interval

    async def get(self, job_id: JobId) -> JobSnapshot:
        """Return a durable prompt job or raise JobNotFoundError."""
        job: JobSnapshot | None = await self._store.get_job(job_id)
        if job is None:
            raise JobNotFoundError(job_id)
        return job

    async def get_result(self, job_id: JobId) -> PromptResult:
        """Return a result or raise JobNotFoundError, ResultNotReadyError, JobFailedError, JobCancelledError, JobExpiredError, or CompletedResultMissingError."""
        job: JobSnapshot = await self.get(job_id)
        result: PromptResult | None = await self._store.get_result(job_id)
        if result is not None:
            return result
        if job.state is JobState.COMPLETED:
            raise CompletedResultMissingError(job.id)
        _raise_terminal_job_error(job)
        raise ResultNotReadyError(job.id, job.state)

    async def wait(self, job_id: JobId, *, timeout: timedelta) -> PromptResult:
        """Return a result or raise JobNotFoundError, WaitTimeoutError, ResultNotReadyError, JobFailedError, JobCancelledError, JobExpiredError, or CompletedResultMissingError."""
        _require_positive_duration(timeout, name="timeout")
        deadline: datetime = self._clock.now() + timeout

        while True:
            job: JobSnapshot = await self.get(job_id)
            if job.state.is_terminal:
                return await self.get_result(job_id)

            remaining: timedelta = deadline - self._clock.now()
            if remaining <= timedelta(0):
                raise WaitTimeoutError(job.id, job.state)
            await self._clock.sleep(min(self._poll_interval, remaining))

    async def cancel(self, job_id: JobId) -> JobSnapshot:
        """Request durable cancellation or raise JobNotFoundError."""
        _ = await self.get(job_id)
        return await self._store.request_cancellation(
            job_id,
            at=self._clock.now(),
        )


def _require_positive_duration(duration: timedelta, *, name: str) -> None:
    if duration <= timedelta(0):
        raise ValueError(f"{name} must be positive")


def _raise_terminal_job_error(job: JobSnapshot) -> None:
    if job.state is JobState.FAILED:
        failure_code: JobFailureCode | None = job.error
        if failure_code is None:
            raise ValueError("failed jobs require a failure code")
        raise JobFailedError(job.id, failure_code)
    if job.state is JobState.CANCELLED:
        raise JobCancelledError(job.id)
    if job.state is JobState.EXPIRED:
        raise JobExpiredError(job.id)
