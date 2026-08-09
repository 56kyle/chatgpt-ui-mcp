# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import final
from uuid import uuid4

import pytest

from chatgpt_ui_mcp.application.exceptions import ApplicationDependencyUnavailableError
from chatgpt_ui_mcp.application.exceptions import CompletedResultMissingError
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import JobCancelledError
from chatgpt_ui_mcp.application.exceptions import JobExpiredError
from chatgpt_ui_mcp.application.exceptions import JobFailedError
from chatgpt_ui_mcp.application.exceptions import JobNotFoundError
from chatgpt_ui_mcp.application.exceptions import ResultNotReadyError
from chatgpt_ui_mcp.application.exceptions import WaitTimeoutError
from chatgpt_ui_mcp.application.models import Conversation
from chatgpt_ui_mcp.application.models import CreateJobResult
from chatgpt_ui_mcp.application.models import JobSnapshot
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.application.models import PromptResult
from chatgpt_ui_mcp.application.models import command_fingerprint
from chatgpt_ui_mcp.application.services import ConversationService
from chatgpt_ui_mcp.application.services import JobService
from chatgpt_ui_mcp.application.services import PromptService
from chatgpt_ui_mcp.application.services import _raise_terminal_job_error
from chatgpt_ui_mcp.application.services import _require_positive_duration
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobState


if TYPE_CHECKING:
    from collections.abc import Callable


_NOW = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)
_JOB_LIFETIME = timedelta(minutes=15)
_POLL_INTERVAL = timedelta(seconds=1)
_JOB_LIFETIME_ERROR = "job_lifetime must be positive"
_POLL_INTERVAL_ERROR = "poll_interval must be positive"
_TIMEOUT_ERROR = "timeout must be positive"
_DURATION_ERROR = "duration must be positive"
_FAILED_JOB_ERROR = "failed jobs require a failure code"


@final
class AdjustableClock:
    def __init__(self, current: datetime = _NOW) -> None:
        """Create an adjustable clock at a known instant."""
        self.current: datetime = current
        self.sleeps: list[timedelta] = []
        self.on_sleep: Callable[[AdjustableClock], None] | None = None
        self.now_calls: int = 0

    def now(self) -> datetime:
        self.now_calls += 1
        return self.current

    async def sleep(self, duration: timedelta) -> None:
        self.sleeps.append(duration)
        self.current += duration
        if self.on_sleep is not None:
            self.on_sleep(self)


@final
class DeterministicIdentifiers:
    def __init__(self) -> None:
        """Create a stable identifier set and generation counters."""
        self.job_ids: list[JobId] = []
        self.conversation_ids: list[ConversationId] = []
        self.correlation_ids: list[CorrelationId] = []
        self.correlation_requests: int = 0

    def new_job_id(self) -> JobId:
        job_id = JobId(uuid4())
        self.job_ids.append(job_id)
        return job_id

    def new_conversation_id(self) -> ConversationId:
        conversation_id = ConversationId(uuid4())
        self.conversation_ids.append(conversation_id)
        return conversation_id

    def new_correlation_id(self) -> CorrelationId:
        self.correlation_requests += 1
        correlation_id = CorrelationId(uuid4())
        self.correlation_ids.append(correlation_id)
        return correlation_id


@final
class ReadySubmission:
    async def ensure_ready(self) -> None:
        """Confirm readiness without side effects."""


@final
class UnavailableSubmission:
    def __init__(self) -> None:
        """Create an uncalled readiness check."""
        self.calls: int = 0

    async def ensure_ready(self) -> None:
        self.calls += 1
        raise ApplicationDependencyUnavailableError("gateway unavailable")


@dataclass(frozen=True)
class CreateJobCall:
    command: PromptCommand
    conversation_id: ConversationId | None
    new_conversation_id: ConversationId | None
    job_id: JobId
    correlation_id: CorrelationId
    created_at: datetime
    expires_at: datetime


@final
class RecordingStore:
    def __init__(self) -> None:
        """Create empty in-memory durable state for service tests."""
        self.conversations: dict[str, Conversation] = {}
        self.jobs: dict[str, JobSnapshot] = {}
        self.results: dict[str, PromptResult] = {}
        self.jobs_by_key: dict[str, tuple[str, JobSnapshot]] = {}
        self.create_job_calls: list[CreateJobCall] = []
        self.cancellation_requests: list[tuple[JobId, datetime]] = []

    async def create_conversation(
        self,
        conversation_id: ConversationId,
        *,
        at: datetime,
    ) -> Conversation:
        conversation = Conversation(id=conversation_id, created_at=at, updated_at=at)
        self.conversations[str(conversation_id)] = conversation
        return conversation

    async def get_conversation(
        self,
        conversation_id: ConversationId,
    ) -> Conversation | None:
        return self.conversations.get(str(conversation_id))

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
    ) -> CreateJobResult:
        if (conversation_id is None) == (new_conversation_id is None):
            raise ValueError("exactly one conversation ID mode is required")
        self.create_job_calls.append(
            CreateJobCall(
                command=command,
                conversation_id=conversation_id,
                new_conversation_id=new_conversation_id,
                job_id=job_id,
                correlation_id=correlation_id,
                created_at=created_at,
                expires_at=expires_at,
            ),
        )
        fingerprint = command_fingerprint(command, conversation_id)
        existing_entry = self.jobs_by_key.get(command.idempotency_key)
        if existing_entry is not None:
            existing_fingerprint, existing_snapshot = existing_entry
            if existing_fingerprint != fingerprint:
                raise IdempotencyConflictError(command.idempotency_key)
            return CreateJobResult(snapshot=existing_snapshot, created=False)

        if conversation_id is None:
            if new_conversation_id is None:
                raise ValueError("implicit mode requires a proposed conversation ID")
            resolved_conversation_id = new_conversation_id
            conversation = Conversation(
                id=resolved_conversation_id,
                created_at=created_at,
                updated_at=created_at,
            )
            self.conversations[str(resolved_conversation_id)] = conversation
        else:
            resolved_conversation_id = conversation_id
            if str(resolved_conversation_id) not in self.conversations:
                raise ConversationNotFoundError(resolved_conversation_id)
        job = JobSnapshot(
            id=job_id,
            conversation_id=resolved_conversation_id,
            state=JobState.QUEUED,
            created_at=created_at,
            updated_at=created_at,
            expires_at=expires_at,
        )
        self.jobs[str(job.id)] = job
        self.jobs_by_key[command.idempotency_key] = (fingerprint, job)
        return CreateJobResult(snapshot=job, created=True)

    async def get_job(self, job_id: JobId) -> JobSnapshot | None:
        return self.jobs.get(str(job_id))

    async def get_result(self, job_id: JobId) -> PromptResult | None:
        return self.results.get(str(job_id))

    async def request_cancellation(
        self,
        job_id: JobId,
        *,
        at: datetime,
    ) -> JobSnapshot:
        self.cancellation_requests.append((job_id, at))
        job = self.jobs[str(job_id)]
        cancelled = JobSnapshot.model_validate(
            {
                **job.model_dump(),
                "state": JobState.CANCELLED,
                "updated_at": at,
            },
        )
        self.jobs[str(job_id)] = cancelled
        return cancelled


def _conversation_service(
    store: RecordingStore,
    clock: AdjustableClock,
    ids: DeterministicIdentifiers,
) -> ConversationService:
    return ConversationService(store, clock, ids)


def _prompt_service(
    store: RecordingStore,
    clock: AdjustableClock,
    ids: DeterministicIdentifiers,
    notifications: list[None],
) -> PromptService:
    return PromptService(
        store,
        clock,
        ids,
        _JOB_LIFETIME,
        lambda: notifications.append(None),
        ReadySubmission(),
    )


def _job(
    *,
    state: JobState = JobState.QUEUED,
    failure_code: JobFailureCode | None = None,
    conversation_id: ConversationId | None = None,
) -> JobSnapshot:
    return JobSnapshot(
        id=JobId(uuid4()),
        conversation_id=conversation_id or ConversationId(uuid4()),
        state=state,
        created_at=_NOW,
        updated_at=_NOW,
        expires_at=_NOW + _JOB_LIFETIME,
        error=failure_code,
    )


def test_conversation_service_create() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()
    service = _conversation_service(store, clock, ids)

    created = asyncio.run(service.create())

    assert created == Conversation(id=ids.conversation_ids[0], created_at=_NOW, updated_at=_NOW)


def test_conversation_service_get_with_existing_conversation() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()
    service = _conversation_service(store, clock, ids)
    created = asyncio.run(store.create_conversation(ConversationId(uuid4()), at=_NOW))

    found = asyncio.run(service.get(created.id))

    assert found == created


def test_conversation_service_get_with_missing_conversation() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    service = _conversation_service(store, AdjustableClock(), ids)
    missing_id = ConversationId(uuid4())

    with pytest.raises(ConversationNotFoundError) as captured:
        _ = asyncio.run(service.get(missing_id))

    assert captured.value.conversation_id == missing_id


def test_prompt_service_start_with_managed_conversation_and_generated_correlation() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()
    notifications: list[None] = []
    service = _prompt_service(store, clock, ids, notifications)

    job = asyncio.run(service.start(PromptCommand(prompt="hello", idempotency_key="request-1")))
    call = store.create_job_calls[0]

    assert job.conversation_id == ids.conversation_ids[0]
    assert call.conversation_id is None
    assert call.new_conversation_id == ids.conversation_ids[0]
    assert call.correlation_id == ids.correlation_ids[0]
    assert call.created_at == _NOW
    assert call.expires_at == _NOW + _JOB_LIFETIME
    assert set(store.conversations) == {str(job.conversation_id)}
    assert ids.correlation_requests == 1
    assert notifications == [None]


def test_prompt_service_start_with_existing_conversation_and_caller_correlation() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()
    existing_id = ConversationId(uuid4())
    _ = asyncio.run(store.create_conversation(existing_id, at=_NOW))
    correlation_id = CorrelationId(uuid4())
    notifications: list[None] = []
    service = _prompt_service(store, clock, ids, notifications)

    job = asyncio.run(
        service.start(
            PromptCommand(
                prompt="hello",
                idempotency_key="request-1",
                correlation_id=correlation_id,
            ),
            conversation_id=existing_id,
        ),
    )

    assert job.conversation_id == existing_id
    call = store.create_job_calls[0]
    assert call.conversation_id == existing_id
    assert call.new_conversation_id is None
    assert call.correlation_id == correlation_id
    assert ids.correlation_requests == 0


def test_prompt_service_start_with_missing_conversation() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    service = _prompt_service(store, AdjustableClock(), ids, [])

    with pytest.raises(ConversationNotFoundError):
        _ = asyncio.run(
            service.start(
                PromptCommand(prompt="hello", idempotency_key="request-1"),
                conversation_id=ConversationId(uuid4()),
            ),
        )

    assert len(store.create_job_calls) == 1


def test_prompt_service_explicit_replay_conflict_precedes_missing_conversation() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    service = _prompt_service(store, AdjustableClock(), ids, [])
    original_conversation_id = ConversationId(uuid4())
    _ = asyncio.run(store.create_conversation(original_conversation_id, at=_NOW))
    command = PromptCommand(prompt="hello", idempotency_key="request-1")
    original = asyncio.run(
        service.start(command, conversation_id=original_conversation_id),
    )
    missing_changed_id = ConversationId(uuid4())

    with pytest.raises(IdempotencyConflictError):
        _ = asyncio.run(
            service.start(command, conversation_id=missing_changed_id),
        )

    assert set(store.jobs) == {str(original.id)}
    assert set(store.conversations) == {str(original_conversation_id)}


def test_prompt_service_notifies_only_for_new_job() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    notifications: list[None] = []
    service = _prompt_service(store, AdjustableClock(), ids, notifications)
    command = PromptCommand(prompt="hello", idempotency_key="request-1")

    first = asyncio.run(service.start(command))
    second = asyncio.run(service.start(command))

    assert second == first
    assert notifications == [None]
    assert len(ids.conversation_ids) == 2
    assert ids.conversation_ids[0] != ids.conversation_ids[1]
    assert set(store.conversations) == {str(first.conversation_id)}
    assert str(ids.conversation_ids[1]) not in store.conversations


def test_prompt_service_notification_failure_preserves_committed_job_and_safe_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    notification_calls: list[None] = []
    prompt_marker = "private-prompt-marker"
    key_marker = "private-key-marker"

    def fail_notification() -> None:
        notification_calls.append(None)
        raise RuntimeError(f"wake failed for {prompt_marker} and {key_marker}")

    service = PromptService(
        store,
        AdjustableClock(),
        ids,
        _JOB_LIFETIME,
        fail_notification,
        ReadySubmission(),
    )
    command = PromptCommand(prompt=prompt_marker, idempotency_key=key_marker)

    with caplog.at_level(logging.ERROR, logger="chatgpt_ui_mcp.application.services"):
        first = asyncio.run(service.start(command))
        replay = asyncio.run(service.start(command))

    assert replay == first
    assert set(store.jobs) == {str(first.id)}
    assert set(store.conversations) == {str(first.conversation_id)}
    assert notification_calls == [None]
    assert len(caplog.records) == 1
    assert caplog.records[0].getMessage() == "Work notification failed after durable prompt job creation"
    assert caplog.records[0].exc_info is None
    assert prompt_marker not in caplog.text
    assert key_marker not in caplog.text


def test_prompt_service_notification_base_exception_propagates_after_commit() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    failure = KeyboardInterrupt("notification interrupted")

    def interrupt_notification() -> None:
        raise failure

    service = PromptService(
        store,
        AdjustableClock(),
        ids,
        _JOB_LIFETIME,
        interrupt_notification,
        ReadySubmission(),
    )

    with pytest.raises(KeyboardInterrupt) as captured:
        _ = asyncio.run(
            service.start(PromptCommand(prompt="hello", idempotency_key="request-1")),
        )

    assert captured.value is failure
    assert len(store.jobs) == 1
    assert len(store.conversations) == 1


def test_prompt_service_conflicting_replay_creates_no_orphan_conversation() -> None:
    store = RecordingStore()
    ids = DeterministicIdentifiers()
    notifications: list[None] = []
    service = _prompt_service(store, AdjustableClock(), ids, notifications)

    first = asyncio.run(
        service.start(PromptCommand(prompt="hello", idempotency_key="request-1")),
    )
    with pytest.raises(IdempotencyConflictError):
        _ = asyncio.run(
            service.start(
                PromptCommand(prompt="changed", idempotency_key="request-1"),
            ),
        )

    assert len(ids.conversation_ids) == 2
    assert set(store.conversations) == {str(first.conversation_id)}
    assert str(ids.conversation_ids[1]) not in store.conversations
    assert set(store.jobs) == {str(first.id)}
    assert notifications == [None]


@pytest.mark.parametrize("duration", [timedelta(0), timedelta(microseconds=-1)])
def test_prompt_service_rejects_nonpositive_job_lifetime(
    duration: timedelta,
) -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()

    with pytest.raises(ValueError, match=_JOB_LIFETIME_ERROR):
        _ = PromptService(store, clock, ids, duration, lambda: None, ReadySubmission())


def test_prompt_service_start_checks_readiness_before_other_dependencies() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    ids = DeterministicIdentifiers()
    notifications: list[None] = []
    readiness = UnavailableSubmission()
    service = PromptService(
        store,
        clock,
        ids,
        _JOB_LIFETIME,
        lambda: notifications.append(None),
        readiness,
    )

    with pytest.raises(ApplicationDependencyUnavailableError):
        _ = asyncio.run(service.start(PromptCommand(prompt="hello", idempotency_key="request-1")))

    assert readiness.calls == 1
    assert clock.now_calls == 0
    assert ids.job_ids == []
    assert ids.conversation_ids == []
    assert ids.correlation_ids == []
    assert store.create_job_calls == []
    assert notifications == []


@pytest.mark.parametrize("duration", [timedelta(0), timedelta(microseconds=-1)])
def test_job_service_rejects_nonpositive_poll_interval(
    duration: timedelta,
) -> None:
    store = RecordingStore()
    clock = AdjustableClock()

    with pytest.raises(ValueError, match=_POLL_INTERVAL_ERROR):
        _ = JobService(store, clock, duration)


def test_job_service_get_with_existing_job() -> None:
    store = RecordingStore()
    job = _job()
    store.jobs[str(job.id)] = job
    service = JobService(store, AdjustableClock(), _POLL_INTERVAL)

    assert asyncio.run(service.get(job.id)) == job


def test_job_service_get_with_missing_job() -> None:
    service = JobService(RecordingStore(), AdjustableClock(), _POLL_INTERVAL)
    missing_id = JobId(uuid4())

    with pytest.raises(JobNotFoundError) as captured:
        _ = asyncio.run(service.get(missing_id))

    assert captured.value.job_id == missing_id


def test_job_service_get_result_with_completed_job() -> None:
    store = RecordingStore()
    completed = _job(state=JobState.COMPLETED)
    result = PromptResult(
        job_id=completed.id,
        conversation_id=completed.conversation_id,
        response="answer",
        completed_at=_NOW,
    )
    store.jobs[str(completed.id)] = completed
    store.results[str(completed.id)] = result
    service = JobService(store, AdjustableClock(), _POLL_INTERVAL)

    assert asyncio.run(service.get_result(completed.id)) == result


def test_job_service_get_result_with_nonterminal_job() -> None:
    store = RecordingStore()
    queued = _job()
    store.jobs[str(queued.id)] = queued
    service = JobService(store, AdjustableClock(), _POLL_INTERVAL)

    with pytest.raises(ResultNotReadyError) as captured:
        _ = asyncio.run(service.get_result(queued.id))

    assert captured.value.state is JobState.QUEUED


def test_job_service_get_result_with_completed_job_missing_result() -> None:
    store = RecordingStore()
    completed = _job(state=JobState.COMPLETED)
    store.jobs[str(completed.id)] = completed

    with pytest.raises(CompletedResultMissingError) as captured:
        _ = asyncio.run(
            JobService(store, AdjustableClock(), _POLL_INTERVAL).get_result(
                completed.id,
            ),
        )

    assert captured.value.job_id == completed.id


def test_job_service_get_result_with_generation_timeout_preserves_failure_code() -> None:
    store = RecordingStore()
    failed = _job(
        state=JobState.FAILED,
        failure_code=JobFailureCode.GENERATION_TIMEOUT,
    )
    store.jobs[str(failed.id)] = failed

    with pytest.raises(JobFailedError) as captured:
        _ = asyncio.run(
            JobService(store, AdjustableClock(), _POLL_INTERVAL).get_result(
                failed.id,
            ),
        )

    assert captured.value.failure_code is JobFailureCode.GENERATION_TIMEOUT


@pytest.mark.parametrize(
    ("state", "failure_code", "error_type"),
    [
        (JobState.FAILED, JobFailureCode.FAILURE_CONFIRMED, JobFailedError),
        (JobState.CANCELLED, None, JobCancelledError),
        (JobState.EXPIRED, None, JobExpiredError),
    ],
)
def test_job_service_get_result_with_terminal_failure(
    state: JobState,
    failure_code: JobFailureCode | None,
    error_type: type[JobFailedError] | type[JobCancelledError] | type[JobExpiredError],
) -> None:
    store = RecordingStore()
    job = _job(state=state, failure_code=failure_code)
    store.jobs[str(job.id)] = job

    with pytest.raises(error_type):
        _ = asyncio.run(JobService(store, AdjustableClock(), _POLL_INTERVAL).get_result(job.id))


def test_job_service_wait_returns_durable_result_after_poll() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    job = _job()
    store.jobs[str(job.id)] = job
    result = PromptResult(
        job_id=job.id,
        conversation_id=job.conversation_id,
        response="answer",
        completed_at=_NOW + _POLL_INTERVAL,
    )

    def complete_job(_: AdjustableClock) -> None:
        store.jobs[str(job.id)] = job.model_copy(
            update={
                "state": JobState.COMPLETED,
                "updated_at": _NOW + _POLL_INTERVAL,
            },
        )
        store.results[str(job.id)] = result

    clock.on_sleep = complete_job
    service = JobService(store, clock, _POLL_INTERVAL)

    assert asyncio.run(service.wait(job.id, timeout=timedelta(seconds=5))) == result
    assert clock.sleeps == [_POLL_INTERVAL]


def test_job_service_wait_timeout_does_not_cancel_job() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    job = _job(state=JobState.GENERATING)
    store.jobs[str(job.id)] = job
    service = JobService(store, clock, timedelta(seconds=2))

    with pytest.raises(WaitTimeoutError) as captured:
        _ = asyncio.run(service.wait(job.id, timeout=timedelta(seconds=3)))

    assert captured.value.last_state is JobState.GENERATING
    assert clock.sleeps == [timedelta(seconds=2), timedelta(seconds=1)]
    assert store.cancellation_requests == []
    assert store.jobs[str(job.id)] == job


def test_job_service_wait_rejects_nonpositive_timeout() -> None:
    service = JobService(RecordingStore(), AdjustableClock(), _POLL_INTERVAL)

    with pytest.raises(ValueError, match=_TIMEOUT_ERROR):
        _ = asyncio.run(service.wait(JobId(uuid4()), timeout=timedelta(0)))


def test_job_service_cancel_with_existing_job() -> None:
    store = RecordingStore()
    clock = AdjustableClock()
    job = _job()
    store.jobs[str(job.id)] = job
    service = JobService(store, clock, _POLL_INTERVAL)

    cancelled = asyncio.run(service.cancel(job.id))

    assert cancelled.state is JobState.CANCELLED
    assert store.cancellation_requests == [(job.id, _NOW)]


def test_job_service_cancel_with_missing_job() -> None:
    store = RecordingStore()
    service = JobService(store, AdjustableClock(), _POLL_INTERVAL)

    with pytest.raises(JobNotFoundError):
        _ = asyncio.run(service.cancel(JobId(uuid4())))

    assert store.cancellation_requests == []


def test__require_positive_duration_with_positive_duration() -> None:
    _require_positive_duration(timedelta(microseconds=1), name="duration")


@pytest.mark.parametrize("duration", [timedelta(0), timedelta(microseconds=-1)])
def test__require_positive_duration_with_nonpositive_duration(
    duration: timedelta,
) -> None:
    with pytest.raises(ValueError, match=_DURATION_ERROR):
        _require_positive_duration(duration, name="duration")


@pytest.mark.parametrize(
    ("state", "failure_code", "error_type"),
    [
        (JobState.FAILED, JobFailureCode.GENERATION_TIMEOUT, JobFailedError),
        (JobState.CANCELLED, None, JobCancelledError),
        (JobState.EXPIRED, None, JobExpiredError),
    ],
)
def test__raise_terminal_job_error_with_terminal_error_state(
    state: JobState,
    failure_code: JobFailureCode | None,
    error_type: type[JobFailedError] | type[JobCancelledError] | type[JobExpiredError],
) -> None:
    job = _job(state=state, failure_code=failure_code)

    with pytest.raises(error_type):
        _raise_terminal_job_error(job)


def test__raise_terminal_job_error_with_nonterminal_state() -> None:
    _raise_terminal_job_error(_job())


def test__raise_terminal_job_error_with_failed_state_missing_failure_code() -> None:
    invalid = _job(
        state=JobState.FAILED,
        failure_code=JobFailureCode.FAILURE_CONFIRMED,
    ).model_copy(update={"error": None})

    with pytest.raises(ValueError, match=_FAILED_JOB_ERROR):
        _raise_terminal_job_error(invalid)
