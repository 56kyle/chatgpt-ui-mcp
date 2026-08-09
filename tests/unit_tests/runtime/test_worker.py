# pyright: reportPrivateUsage=false

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import final
from uuid import uuid4

import pytest
from typing_extensions import override

from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.models import ClaimedJob
from chatgpt_ui_mcp.application.models import GatewayObservation
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.application.models import JobLease
from chatgpt_ui_mcp.application.models import JobRecord
from chatgpt_ui_mcp.application.models import JobSnapshot
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.application.models import PromptResult
from chatgpt_ui_mcp.application.models import ReconciliationResult
from chatgpt_ui_mcp.application.ports import Clock
from chatgpt_ui_mcp.application.ports import ConversationSession
from chatgpt_ui_mcp.orchestration.conversations import ConversationWriteOwnership
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import CompletionObservation
from chatgpt_ui_mcp.orchestration.jobs import JobEvent
from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome
from chatgpt_ui_mcp.orchestration.jobs import evaluate_completion
from chatgpt_ui_mcp.orchestration.jobs import transition
from chatgpt_ui_mcp.runtime.worker import PromptJobWorker
from chatgpt_ui_mcp.runtime.worker import WorkerRunOutcome
from chatgpt_ui_mcp.runtime.worker import _CancellationReconciliationAction
from chatgpt_ui_mcp.runtime.worker import _ClaimContext
from chatgpt_ui_mcp.runtime.worker import _LeaseRenewalFailedError
from tests.support.fakes import AsyncCallBarrier
from tests.support.fakes import DeterministicClock
from tests.support.fakes import GatewayCallKey
from tests.support.fakes import GatewayMethod
from tests.support.fakes import ScriptedConversationGateway
from tests.support.fakes import ScriptedConversationSession
from tests.support.fakes import SequenceIdentifierFactory


_NOW = datetime(2026, 7, 28, tzinfo=timezone.utc)
_LEASE_DURATION = timedelta(seconds=30)
_RENEWAL_INTERVAL = timedelta(seconds=10)
_GENERATION_TIMEOUT = timedelta(minutes=5)


@final
class RecordingStore:
    def __init__(self, claim: ClaimedJob | None) -> None:
        """Initialize the store with its one optional claim."""
        self.claim: ClaimedJob | None = claim
        self.active_claim: ClaimedJob | None = None
        self.events: list[JobEvent] = []
        self.renewals: int = 0
        self.releases: int = 0
        self.completed: bool = False
        self.recovery_runs: int = 0
        self.expiry_runs: int = 0
        self.recovery_error: Exception | None = None
        self.renewal_error: Exception | None = None
        self.claims: int = 0
        self.claim_entered: asyncio.Event | None = None
        self.claim_release: asyncio.Event | None = None
        self.operation_log: list[str] | None = None
        self.operation_times: list[datetime] = []
        self.release_error: Exception | None = None
        self.transition_errors: dict[JobEvent, Exception] = {}
        self.transition_entered: dict[JobEvent, asyncio.Event] = {}
        self.transition_before_commit_release: dict[JobEvent, asyncio.Event] = {}
        self.transition_committed: dict[JobEvent, asyncio.Event] = {}
        self.transition_after_commit_release: dict[JobEvent, asyncio.Event] = {}
        self.transition_after_commit_errors: dict[JobEvent, Exception] = {}

    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        self.operation_times.append(at)
        if self.operation_log is not None:
            self.operation_log.append("recover")
        self.recovery_runs += 1
        if self.recovery_error is not None:
            raise self.recovery_error
        return ()

    async def expire_due_jobs(self, *, at: datetime) -> tuple[JobId, ...]:
        self.operation_times.append(at)
        if self.operation_log is not None:
            self.operation_log.append("expire")
        self.expiry_runs += 1
        return ()

    async def claim_next_eligible_job(
        self,
        *,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        at: datetime,
        lease_duration: timedelta,
        max_active_leases: int,
    ) -> ClaimedJob | None:
        del execution_id, lease_id, lease_duration, max_active_leases
        self.operation_times.append(at)
        if self.operation_log is not None:
            self.operation_log.append("claim")
        self.claims += 1
        if self.claim_entered is not None:
            _ = self.claim_entered.set()
        if self.claim_release is not None:
            _ = await self.claim_release.wait()
        claimed, self.claim = self.claim, None
        self.active_claim = claimed
        return claimed

    async def transition_job(
        self,
        job_id: JobId,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        expected_version: int,
        event: JobEvent,
        at: datetime,
    ) -> JobSnapshot:
        del job_id
        transition_entered: asyncio.Event | None = self.transition_entered.get(event)
        if transition_entered is not None:
            transition_entered.set()
        before_commit_release: asyncio.Event | None = self.transition_before_commit_release.get(event)
        if before_commit_release is not None:
            _ = await before_commit_release.wait()
        transition_error: Exception | None = self.transition_errors.get(event)
        if transition_error is not None:
            raise transition_error
        claim = self._require_active_claim()
        assert lease_id == claim.lease.id
        assert execution_id == claim.lease.execution_id
        assert claim.record.version == expected_version
        lifecycle = transition(claim.record.lifecycle, event, at=at)
        snapshot = claim.record.snapshot.model_copy(
            update={
                "state": lifecycle.state,
                "updated_at": at,
                "error": lifecycle.failure_code,
            },
        )
        record = claim.record.model_copy(
            update={
                "snapshot": snapshot,
                "lifecycle": lifecycle,
                "version": expected_version + 1,
            },
        )
        self.active_claim = claim.model_copy(update={"record": record})
        self.events.append(event)
        if self.operation_log is not None:
            self.operation_log.append(f"transition:{event.value}")
        transition_committed: asyncio.Event | None = self.transition_committed.get(event)
        if transition_committed is not None:
            transition_committed.set()
        after_commit_release: asyncio.Event | None = self.transition_after_commit_release.get(event)
        if after_commit_release is not None:
            _ = await after_commit_release.wait()
        after_commit_error: Exception | None = self.transition_after_commit_errors.get(event)
        if after_commit_error is not None:
            raise after_commit_error
        return snapshot

    async def renew_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
        lease_duration: timedelta,
    ) -> JobLease:
        del lease_id, execution_id, at, lease_duration
        self.renewals += 1
        if self.renewal_error is not None:
            raise self.renewal_error
        return self._require_active_claim().lease

    async def release_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
    ) -> None:
        del lease_id, execution_id, at
        if self.operation_log is not None:
            self.operation_log.append("release")
        self.releases += 1
        if self.release_error is not None:
            raise self.release_error
        if self.completed:
            raise LeaseNotFoundError(self._require_active_claim().lease.id)

    async def complete_job(
        self,
        job_id: JobId,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        expected_version: int,
        event: JobEvent,
        response: str,
        response_fingerprint: str,
        at: datetime,
    ) -> PromptResult:
        claim = self._require_active_claim()
        assert expected_version == claim.record.version
        assert lease_id == claim.lease.id
        assert execution_id == claim.lease.execution_id
        assert response_fingerprint
        lifecycle = transition(
            claim.record.lifecycle,
            event,
            at=at,
        )
        snapshot = claim.record.snapshot.model_copy(
            update={"state": lifecycle.state, "updated_at": at},
        )
        record = claim.record.model_copy(
            update={
                "snapshot": snapshot,
                "lifecycle": lifecycle,
                "version": expected_version + 1,
            },
        )
        self.active_claim = claim.model_copy(update={"record": record})
        self.completed = True
        return PromptResult(
            job_id=job_id,
            conversation_id=snapshot.conversation_id,
            response=response,
            completed_at=at,
        )

    def _require_active_claim(self) -> ClaimedJob:
        claim = self.active_claim
        if claim is None:
            raise AssertionError("the worker has not claimed a job")
        return claim


@final
class OpenFailingGateway(ScriptedConversationGateway):
    @override
    async def open_conversation(
        self,
        conversation_id: ConversationId,
    ) -> ConversationSession:
        del conversation_id
        raise RuntimeError("open failed")


@final
class StopFailingGateway(ScriptedConversationGateway):
    @override
    async def request_cancellation_for_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        raise RuntimeError("stop failed")


@final
class CloseFailingGateway(ScriptedConversationGateway):
    @override
    async def close_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        raise RuntimeError("close failed")


@final
class CleanupRecordingGateway(ScriptedConversationGateway):
    def __init__(self, operation_log: list[str], *, fail_close: bool) -> None:
        """Initialize the gateway with its shared operation log."""
        super().__init__()
        self._operation_log = operation_log
        self._fail_close = fail_close

    @override
    async def close_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        self._operation_log.append("close")
        if self._fail_close:
            raise RuntimeError("close failed")


@final
class CountingClock:
    def __init__(self, now: datetime) -> None:
        """Initialize the counting clock at one deterministic instant."""
        self._clock: DeterministicClock = DeterministicClock(now)
        self.now_calls: int = 0

    def now(self) -> datetime:
        """Return the current instant and record the read."""
        self.now_calls += 1
        return self._clock.now()

    async def sleep(self, duration: timedelta) -> None:
        """Delegate deterministic sleeping to the wrapped clock."""
        await self._clock.sleep(duration)


@final
class CancellationRecordingGateway(ScriptedConversationGateway):
    def __init__(
        self,
        operation_log: list[str],
        submission_entered: asyncio.Event,
    ) -> None:
        """Initialize a gateway whose submission waits for cancellation."""
        super().__init__()
        self._operation_log: list[str] = operation_log
        self._submission_entered: asyncio.Event = submission_entered

    @override
    async def submit_prompt_for_session(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> GatewaySubmissionOutcome:
        del conversation_id, prompt
        self._submission_entered.set()
        try:
            _ = await asyncio.Event().wait()
        finally:
            self._operation_log.append("gateway-drained")
        raise AssertionError("cancelled submission unexpectedly resumed")

    @override
    async def close_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        self._operation_log.append("close")


@final
class CancellationResistantGateway(ScriptedConversationGateway):
    def __init__(
        self,
        submission_entered: asyncio.Event,
        release_submission: asyncio.Event,
        close_error: Exception | None = None,
    ) -> None:
        """Initialize a gateway submission that outlives task cancellation."""
        super().__init__()
        self._submission_entered: asyncio.Event = submission_entered
        self._release_submission: asyncio.Event = release_submission
        self._close_error: Exception | None = close_error
        self.close_calls: int = 0

    @override
    async def submit_prompt_for_session(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> GatewaySubmissionOutcome:
        del conversation_id, prompt
        self._submission_entered.set()
        try:
            _ = await asyncio.Event().wait()
        except asyncio.CancelledError:
            _ = await self._release_submission.wait()
        return GatewaySubmissionOutcome.CONFIRMED

    @override
    async def close_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


@final
class CancellationResistantOpenGateway(ScriptedConversationGateway):
    def __init__(
        self,
        open_entered: asyncio.Event,
        release_open: asyncio.Event,
    ) -> None:
        """Initialize an open operation that outlives task cancellation."""
        super().__init__()
        self._open_entered: asyncio.Event = open_entered
        self._release_open: asyncio.Event = release_open
        self.close_calls: int = 0

    @override
    async def open_conversation(
        self,
        conversation_id: ConversationId,
    ) -> ConversationSession:
        self._open_entered.set()
        try:
            _ = await asyncio.Event().wait()
        except asyncio.CancelledError:
            _ = await self._release_open.wait()
        return ScriptedConversationSession(self, conversation_id)

    @override
    async def close_session(self, conversation_id: ConversationId) -> None:
        del conversation_id
        self.close_calls += 1


def _identifier_factory(claimed: ClaimedJob | None = None) -> SequenceIdentifierFactory:
    execution_id = claimed.lease.execution_id if claimed is not None else ExecutionId(uuid4())
    lease_id = claimed.lease.id if claimed is not None else LeaseId(uuid4())
    return SequenceIdentifierFactory(
        execution_ids=[execution_id],
        lease_ids=[lease_id],
    )


def _claim(
    state: JobState = JobState.LEASED,
    *,
    lifecycle: JobLifecycle | None = None,
    expires_at: datetime | None = None,
) -> ClaimedJob:
    conversation_id = ConversationId(uuid4())
    job_id = JobId(uuid4())
    execution_id = ExecutionId(uuid4())
    lease_id = LeaseId(uuid4())
    job_lifecycle = lifecycle or JobLifecycle(state=state)
    job_expires_at = expires_at or _NOW + timedelta(minutes=15)
    created_at = min(_NOW, job_expires_at - timedelta(minutes=1))
    snapshot = JobSnapshot(
        id=job_id,
        conversation_id=conversation_id,
        state=state,
        created_at=created_at,
        updated_at=_NOW,
        expires_at=job_expires_at,
        error=None,
    )
    record = JobRecord(
        snapshot=snapshot,
        command=PromptCommand(prompt="hello", idempotency_key="request-1"),
        lifecycle=job_lifecycle,
        version=1,
        queue_sequence=0,
    )
    lease = JobLease(
        id=lease_id,
        job_id=job_id,
        execution_id=execution_id,
        acquired_at=_NOW,
        heartbeat_at=_NOW,
        expires_at=_NOW + _LEASE_DURATION,
    )
    ownership = ConversationWriteOwnership(
        conversation_id=conversation_id,
        owner=execution_id,
        lease_id=lease_id,
    )
    return ClaimedJob(record=record, lease=lease, ownership=ownership)


def _observation(
    *,
    at: datetime = _NOW,
    generating: bool = False,
    input_required: bool = False,
    visible_error: bool = False,
    fingerprint: str | None = "response-v1",
) -> GatewayObservation:
    return GatewayObservation(
        completion=CompletionObservation(
            observed_at=at,
            expected_assistant_turn_exists=True,
            generation_active=generating,
            visible_error=visible_error,
            input_required=input_required,
            matches_expected_user_turn=True,
            response_fingerprint=fingerprint,
        ),
        response=None if generating or input_required or visible_error else "answer",
    )


def _worker(
    store: RecordingStore,
    gateway: ScriptedConversationGateway,
    clock: Clock,
    *,
    claimed: ClaimedJob | None,
) -> PromptJobWorker:
    return PromptJobWorker(
        store=store,
        gateway=gateway,
        clock=clock,
        ids=_identifier_factory(claimed),
        lease_duration=_LEASE_DURATION,
        lease_renewal_interval=_RENEWAL_INTERVAL,
        stabilization_interval=timedelta(0),
        generation_timeout=_GENERATION_TIMEOUT,
        max_active_leases=1,
    )


async def _wait_for_retained_guardians(worker: PromptJobWorker) -> None:
    for _ in range(20):
        if not worker._retained_guardians:
            return
        await asyncio.sleep(0)
    raise AssertionError("retained gateway guardians did not finish")

async def _pending_heartbeat() -> None:
    _ = await asyncio.Event().wait()


def _claim_context(
    claimed: ClaimedJob,
    gateway: ScriptedConversationGateway,
) -> _ClaimContext:
    session: ScriptedConversationSession = ScriptedConversationSession(
        gateway,
        claimed.record.snapshot.conversation_id,
    )
    return _ClaimContext(record=claimed.record, lease=claimed.lease, session=session)


def test__claim_next_job_with_stopped_claiming_has_no_side_effects() -> None:
    async def scenario() -> tuple[_ClaimContext | None, RecordingStore, int]:
        claim: ClaimedJob = _claim()
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = []
        clock: CountingClock = CountingClock(_NOW)
        worker: PromptJobWorker = _worker(
            store,
            ScriptedConversationGateway(),
            clock,
            claimed=claim,
        )
        await worker.stop_claiming()
        result: _ClaimContext | None = await worker._claim_next_job()
        return result, store, clock.now_calls

    result, store, now_calls = asyncio.run(scenario())

    assert result is None
    assert store.operation_log == []
    assert store.recovery_runs == 0
    assert store.expiry_runs == 0
    assert store.claims == 0
    assert now_calls == 0


@pytest.mark.parametrize("claimed", [None, _claim()])
def test__claim_next_job_recovers_then_expires_then_claims_with_one_instant(
    claimed: ClaimedJob | None,
) -> None:
    async def scenario() -> tuple[_ClaimContext | None, RecordingStore, int]:
        store: RecordingStore = RecordingStore(claimed)
        store.operation_log = []
        clock: CountingClock = CountingClock(_NOW)
        worker: PromptJobWorker = _worker(
            store,
            ScriptedConversationGateway(),
            clock,
            claimed=claimed,
        )
        result: _ClaimContext | None = await worker._claim_next_job()
        return result, store, clock.now_calls

    result, store, now_calls = asyncio.run(scenario())

    assert (result is not None) is (claimed is not None)
    assert store.operation_log == ["recover", "expire", "claim"]
    assert store.operation_times == [_NOW, _NOW, _NOW]
    assert now_calls == 1


def test__claim_next_job_with_recovery_failure_stops_before_expiry_and_claim() -> None:
    async def scenario() -> tuple[RecordingStore, int]:
        claim: ClaimedJob = _claim()
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = []
        store.recovery_error = RuntimeError("recovery sentinel")
        clock: CountingClock = CountingClock(_NOW)
        worker: PromptJobWorker = _worker(
            store,
            ScriptedConversationGateway(),
            clock,
            claimed=claim,
        )
        with pytest.raises(RuntimeError):
            _ = await worker._claim_next_job()
        return store, clock.now_calls

    store, now_calls = asyncio.run(scenario())

    assert store.operation_log == ["recover"]
    assert store.expiry_runs == 0
    assert store.claims == 0
    assert now_calls == 1


@pytest.mark.parametrize(
    ("lifecycle", "expected_opened", "expected_outcome", "expected_events"),
    [
        (
            JobLifecycle(state=JobState.LEASED),
            False,
            WorkerRunOutcome.CONTINUING,
            [JobEvent.LEASE_LOST_BEFORE_SUBMISSION],
        ),
        (
            JobLifecycle(state=JobState.SUBMISSION_UNCERTAIN),
            False,
            WorkerRunOutcome.UNCERTAIN,
            [],
        ),
    ],
)
def test__open_claimed_conversation_classifies_gateway_failure(
    lifecycle: JobLifecycle,
    expected_opened: bool,
    expected_outcome: WorkerRunOutcome,
    expected_events: list[JobEvent],
) -> None:
    async def scenario() -> tuple[bool, WorkerRunOutcome | None, list[JobEvent]]:
        claim = _claim(lifecycle.state, lifecycle=lifecycle)
        store = RecordingStore(claim)
        worker = _worker(
            store,
            OpenFailingGateway(),
            DeterministicClock(_NOW),
            claimed=claim,
        )
        context = await worker._claim_next_job()
        assert context is not None
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._open_claimed_conversation(context, heartbeat)
            return result.session is not None, result.outcome, store.events
        finally:
            await worker._stop_heartbeat(heartbeat)

    opened, outcome, events = asyncio.run(scenario())

    assert opened is expected_opened
    assert outcome is expected_outcome
    assert events == expected_events


def test__open_claimed_conversation_reports_success() -> None:
    async def scenario() -> tuple[bool, WorkerRunOutcome | None]:
        claim = _claim()
        store = RecordingStore(claim)
        worker = _worker(
            store,
            ScriptedConversationGateway(),
            DeterministicClock(_NOW),
            claimed=claim,
        )
        context = await worker._claim_next_job()
        assert context is not None
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._open_claimed_conversation(context, heartbeat)
            return result.session is not None, result.outcome
        finally:
            await worker._stop_heartbeat(heartbeat)

    opened, outcome = asyncio.run(scenario())

    assert opened
    assert outcome is None


@pytest.mark.parametrize(
    ("claim", "expected", "expected_events"),
    [
        (
            _claim(expires_at=_NOW - timedelta(seconds=1)),
            WorkerRunOutcome.FAILED,
            [JobEvent.JOB_EXPIRED],
        ),
        (
            _claim(JobState.SUBMISSION_UNCERTAIN),
            WorkerRunOutcome.CONTINUING,
            [JobEvent.RECONCILED_PROMPT_NOT_FOUND],
        ),
    ],
)
def test__dispatch_claimed_job_handles_expiry_and_recovery_state(
    claim: ClaimedJob,
    expected: WorkerRunOutcome,
    expected_events: list[JobEvent],
) -> None:
    async def scenario() -> tuple[WorkerRunOutcome, list[JobEvent]]:
        store = RecordingStore(claim)
        store.active_claim = claim
        gateway = ScriptedConversationGateway(
            reconciliations=[
                (
                    claim.record.snapshot.conversation_id,
                    [
                        ReconciliationResult(
                            outcome=ReconciliationOutcome.PROMPT_NOT_FOUND,
                        ),
                    ],
                ),
            ]
            if claim.record.lifecycle.state is JobState.SUBMISSION_UNCERTAIN
            else (),
        )
        worker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._dispatch_claimed_job(
                _claim_context(claim, gateway),
                heartbeat,
            )
            return result.outcome, store.events
        finally:
            await worker._stop_heartbeat(heartbeat)

    outcome, events = asyncio.run(scenario())

    assert outcome is expected
    assert events == expected_events


@pytest.mark.parametrize(
    ("lease_released", "release_claim_on_cleanup", "expected_operations"),
    [
        (False, True, ["heartbeat", "close", "release"]),
        (True, True, ["heartbeat", "close"]),
        (False, False, ["heartbeat", "close"]),
    ],
)
def test__cleanup_claim_orders_resources_and_suppresses_cleanup_failures(
    lease_released: bool,
    release_claim_on_cleanup: bool,
    expected_operations: list[str],
) -> None:
    async def scenario() -> tuple[list[str], int]:
        operation_log: list[str] = []
        claim = _claim()
        store = RecordingStore(claim)
        store.active_claim = claim
        store.operation_log = operation_log
        store.release_error = LeaseNotFoundError(claim.lease.id)
        gateway = CleanupRecordingGateway(operation_log, fail_close=True)
        worker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )

        async def heartbeat() -> None:
            try:
                _ = await asyncio.Event().wait()
            finally:
                operation_log.append("heartbeat")

        heartbeat_task = asyncio.create_task(heartbeat())
        _ = await asyncio.sleep(0)
        context: _ClaimContext = _claim_context(claim, gateway)
        context.release_claim_on_cleanup = release_claim_on_cleanup
        await worker._cleanup_claim(
            context,
            heartbeat_task,
            lease_released=lease_released,
        )
        return operation_log, store.releases

    operations, releases = asyncio.run(scenario())

    assert operations == expected_operations
    assert releases == int(not lease_released and release_claim_on_cleanup)


def test__await_gateway_operation_with_heartbeat_returns_operation_result() -> None:
    async def scenario() -> str:
        worker = _worker(
            RecordingStore(None),
            ScriptedConversationGateway(),
            DeterministicClock(_NOW),
            claimed=None,
        )
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            return await worker._await_gateway_operation_with_heartbeat(
                asyncio.sleep(0, result="finished"),
                heartbeat,
            )
        finally:
            await worker._stop_heartbeat(heartbeat)

    assert asyncio.run(scenario()) == "finished"


def test__await_gateway_operation_with_heartbeat_cancels_operation_after_heartbeat_loss() -> None:
    async def scenario() -> bool:
        worker = _worker(
            RecordingStore(None),
            ScriptedConversationGateway(),
            DeterministicClock(_NOW),
            claimed=None,
        )
        operation_cancelled = asyncio.Event()

        async def operation() -> None:
            try:
                _ = await asyncio.Event().wait()
            finally:
                operation_cancelled.set()

        async def failed_heartbeat() -> None:
            _ = await asyncio.sleep(0)
            raise LeaseNotFoundError(LeaseId(uuid4()))

        heartbeat = asyncio.create_task(failed_heartbeat())
        with pytest.raises(_LeaseRenewalFailedError):
            await worker._await_gateway_operation_with_heartbeat(
                operation(),
                heartbeat,
            )
        return operation_cancelled.is_set()

    assert asyncio.run(scenario())


def test__await_gateway_operation_with_heartbeat_cancels_and_drains_on_caller_cancellation() -> None:
    async def scenario() -> tuple[bool, bool]:
        worker: PromptJobWorker = _worker(
            RecordingStore(None),
            ScriptedConversationGateway(),
            DeterministicClock(_NOW),
            claimed=None,
        )
        operation_entered: asyncio.Event = asyncio.Event()
        operation_drained: asyncio.Event = asyncio.Event()

        async def operation() -> None:
            operation_entered.set()
            try:
                _ = await asyncio.Event().wait()
            finally:
                operation_drained.set()

        heartbeat: asyncio.Task[None] = asyncio.create_task(_pending_heartbeat())
        waiting: asyncio.Task[None] = asyncio.create_task(
            worker._await_gateway_operation_with_heartbeat(operation(), heartbeat),
        )
        _ = await operation_entered.wait()
        _ = waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        heartbeat_is_running: bool = not heartbeat.done()
        await worker._stop_heartbeat(heartbeat)
        return operation_drained.is_set(), heartbeat_is_running

    operation_drained, heartbeat_was_not_cancelled = asyncio.run(scenario())

    assert operation_drained
    assert heartbeat_was_not_cancelled


def test__await_gateway_operation_with_heartbeat_detects_heartbeat_loss_at_operation_boundary() -> None:
    async def scenario() -> None:
        worker = _worker(
            RecordingStore(None),
            ScriptedConversationGateway(),
            DeterministicClock(_NOW),
            claimed=None,
        )
        operation_finished = asyncio.Event()

        async def operation() -> str:
            operation_finished.set()
            return "finished"

        async def failed_heartbeat() -> None:
            _ = await operation_finished.wait()
            raise LeaseNotFoundError(LeaseId(uuid4()))

        heartbeat = asyncio.create_task(failed_heartbeat())
        with pytest.raises(_LeaseRenewalFailedError):
            _ = await worker._await_gateway_operation_with_heartbeat(
                operation(),
                heartbeat,
            )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
                observation=_observation(),
            ),
            _CancellationReconciliationAction.COMPLETE,
        ),
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.PROMPT_NOT_FOUND,
            ),
            _CancellationReconciliationAction.CANCEL,
        ),
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.INCONCLUSIVE,
            ),
            _CancellationReconciliationAction.REMAIN_UNCERTAIN,
        ),
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING,
                observation=_observation(generating=True, fingerprint=None),
            ),
            _CancellationReconciliationAction.STOP_GENERATION,
        ),
    ],
)
def test__classify_cancellation_reconciliation(
    result: ReconciliationResult,
    expected: _CancellationReconciliationAction,
) -> None:
    assert PromptJobWorker._classify_cancellation_reconciliation(result) is expected


def test__observe_once_enforces_deadline_before_gateway_call() -> None:
    async def scenario() -> tuple[WorkerRunOutcome | None, list[JobEvent]]:
        claim = _claim(expires_at=_NOW - timedelta(seconds=1))
        store = RecordingStore(claim)
        store.active_claim = claim
        gateway = ScriptedConversationGateway()
        worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._observe_once(
                _claim_context(claim, gateway),
                heartbeat,
                None,
            )
            outcome = result.run_result.outcome if result.run_result is not None else None
            assert all(call.method is not GatewayMethod.OBSERVE_RESPONSE for call in gateway.calls)
            return outcome, store.events
        finally:
            await worker._stop_heartbeat(heartbeat)

    outcome, events = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.FAILED
    assert events == [JobEvent.JOB_EXPIRED]


def test__observe_once_preserves_state_after_gateway_disconnect() -> None:
    async def scenario() -> tuple[WorkerRunOutcome | None, list[JobEvent]]:
        lifecycle = JobLifecycle(
            state=JobState.GENERATING,
            submission_confirmed=True,
            generation_started_at=_NOW,
        )
        claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
        store = RecordingStore(claim)
        store.active_claim = claim
        gateway = ScriptedConversationGateway()
        worker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._observe_once(
                _claim_context(claim, gateway),
                heartbeat,
                None,
            )
            outcome = result.run_result.outcome if result.run_result is not None else None
            return outcome, store.events
        finally:
            await worker._stop_heartbeat(heartbeat)

    outcome, events = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.CONTINUING
    assert events == []


def test__observe_once_returns_updated_evidence_for_next_iteration() -> None:
    async def scenario() -> tuple[bool, WorkerRunOutcome | None]:
        lifecycle = JobLifecycle(
            state=JobState.GENERATING,
            submission_confirmed=True,
            generation_started_at=_NOW,
        )
        claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
        conversation_id = claim.record.snapshot.conversation_id
        gateway = ScriptedConversationGateway(
            observations=[(conversation_id, [_observation()])],
        )
        store = RecordingStore(claim)
        store.active_claim = claim
        worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._observe_once(
                _claim_context(claim, gateway),
                heartbeat,
                None,
            )
            outcome = result.run_result.outcome if result.run_result is not None else None
            return result.evidence is not None, outcome
        finally:
            await worker._stop_heartbeat(heartbeat)

    has_evidence, outcome = asyncio.run(scenario())

    assert has_evidence
    assert outcome is None


def test__observe_once_completes_from_stable_evidence() -> None:
    async def scenario() -> tuple[WorkerRunOutcome | None, bool]:
        lifecycle = JobLifecycle(
            state=JobState.STABILIZING,
            submission_confirmed=True,
            generation_started_at=_NOW,
        )
        claim = _claim(JobState.STABILIZING, lifecycle=lifecycle)
        conversation_id = claim.record.snapshot.conversation_id
        observation = _observation()
        evidence = evaluate_completion(
            None,
            observation.completion,
            timedelta(0),
        ).evidence
        assert evidence is not None
        gateway = ScriptedConversationGateway(
            observations=[(conversation_id, [observation])],
        )
        store = RecordingStore(claim)
        store.active_claim = claim
        worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._observe_once(
                _claim_context(claim, gateway),
                heartbeat,
                evidence,
            )
            outcome = result.run_result.outcome if result.run_result is not None else None
            return outcome, store.completed
        finally:
            await worker._stop_heartbeat(heartbeat)

    outcome, completed = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.COMPLETED
    assert completed


def test__observe_once_applies_terminal_completion_policy() -> None:
    async def scenario() -> tuple[WorkerRunOutcome | None, list[JobEvent]]:
        lifecycle = JobLifecycle(
            state=JobState.GENERATING,
            submission_confirmed=True,
            generation_started_at=_NOW,
        )
        claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
        conversation_id = claim.record.snapshot.conversation_id
        gateway = ScriptedConversationGateway(
            observations=[
                (conversation_id, [_observation(input_required=True)]),
            ],
        )
        store = RecordingStore(claim)
        store.active_claim = claim
        worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)
        heartbeat = asyncio.create_task(_pending_heartbeat())
        try:
            result = await worker._observe_once(
                _claim_context(claim, gateway),
                heartbeat,
                None,
            )
            outcome = result.run_result.outcome if result.run_result is not None else None
            return outcome, store.events
        finally:
            await worker._stop_heartbeat(heartbeat)

    outcome, events = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.PAUSED
    assert events == [JobEvent.INPUT_BECAME_REQUIRED]


def test_run_once_with_no_eligible_job_returns_idle() -> None:
    store = RecordingStore(None)
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=None,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.IDLE
    assert store.expiry_runs == 1


def test_stop_claiming_before_run_prevents_claim() -> None:
    store = RecordingStore(_claim())
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=None,
    )

    async def scenario() -> WorkerRunOutcome:
        await worker.stop_claiming()
        return await worker.run_once()

    assert asyncio.run(scenario()) is WorkerRunOutcome.IDLE
    assert store.claims == 0


def test_stop_claiming_is_idempotent() -> None:
    store = RecordingStore(_claim())
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=None,
    )

    async def scenario() -> WorkerRunOutcome:
        await worker.stop_claiming()
        await worker.stop_claiming()
        return await worker.run_once()

    assert asyncio.run(scenario()) is WorkerRunOutcome.IDLE
    assert store.claims == 0


def test_stop_claiming_waits_for_claim_then_prevents_subsequent_claims() -> None:
    async def scenario() -> tuple[
        WorkerRunOutcome,
        WorkerRunOutcome,
        bool,
        int,
    ]:
        claim = _claim()
        conversation_id = claim.record.snapshot.conversation_id
        store = RecordingStore(claim)
        store.claim_entered = asyncio.Event()
        store.claim_release = asyncio.Event()
        gateway = ScriptedConversationGateway(
            submissions=[(conversation_id, [GatewaySubmissionOutcome.UNCERTAIN])],
        )
        worker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        first_run = asyncio.create_task(worker.run_once())
        _ = await store.claim_entered.wait()
        stop = asyncio.create_task(worker.stop_claiming())
        await asyncio.sleep(0)
        stop_waited = not stop.done()
        _ = store.claim_release.set()
        first_outcome = await first_run
        await stop
        second_outcome = await worker.run_once()
        return first_outcome, second_outcome, stop_waited, store.claims

    first, second, stop_waited, claims = asyncio.run(scenario())

    assert stop_waited
    assert first is WorkerRunOutcome.UNCERTAIN
    assert second is WorkerRunOutcome.IDLE
    assert claims == 1


def test_run_once_with_confirmed_submission_completes_once() -> None:
    claim = _claim()
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        submissions=[(conversation_id, [GatewaySubmissionOutcome.CONFIRMED])],
        observations=[
            (
                conversation_id,
                [_observation(), _observation(at=_NOW + timedelta(seconds=1))],
            ),
        ],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.COMPLETED
    assert store.completed
    assert store.events == [
        JobEvent.SUBMISSION_STARTED,
        JobEvent.SUBMISSION_CONFIRMED,
        JobEvent.GENERATION_STOPPED,
    ]
    assert sum(call.method is GatewayMethod.SUBMIT_PROMPT for call in gateway.calls) == 1
    assert store.releases == 0


def test_run_once_with_uncertain_submission_does_not_retry() -> None:
    claim = _claim()
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        submissions=[(conversation_id, [GatewaySubmissionOutcome.UNCERTAIN])],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.UNCERTAIN
    assert store.events[-1] is JobEvent.SUBMISSION_BECAME_UNCERTAIN
    assert sum(call.method is GatewayMethod.SUBMIT_PROMPT for call in gateway.calls) == 1


def test_run_once_with_submission_exception_becomes_uncertain() -> None:
    claim = _claim()
    gateway = ScriptedConversationGateway()
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.UNCERTAIN
    assert store.events[-1] is JobEvent.SUBMISSION_BECAME_UNCERTAIN


def test_run_once_with_submission_started_post_commit_failure_retains_claim() -> None:
    async def scenario() -> tuple[RecordingStore, ScriptedConversationGateway, list[str]]:
        claim: ClaimedJob = _claim()
        operation_log: list[str] = []
        gateway: ScriptedConversationGateway = ScriptedConversationGateway()
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = operation_log
        store.transition_after_commit_errors[JobEvent.SUBMISSION_STARTED] = RuntimeError(
            "post-commit transition sentinel",
        )
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        with pytest.raises(RuntimeError):
            _ = await worker.run_once()
        return store, gateway, operation_log

    store, gateway, operation_log = asyncio.run(scenario())

    assert store.events == [JobEvent.SUBMISSION_STARTED]
    assert store.releases == 0
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.SUBMITTING
    assert operation_log == [
        "recover",
        "expire",
        "claim",
        f"transition:{JobEvent.SUBMISSION_STARTED.value}",
    ]
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)


def test_run_once_cancelled_before_submission_started_commit_retains_pre_submit_claim() -> None:
    async def scenario() -> tuple[RecordingStore, ScriptedConversationGateway, list[str]]:
        claim: ClaimedJob = _claim()
        operation_log: list[str] = []
        transition_entered: asyncio.Event = asyncio.Event()
        allow_transition: asyncio.Event = asyncio.Event()
        gateway: ScriptedConversationGateway = ScriptedConversationGateway()
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = operation_log
        store.transition_entered[JobEvent.SUBMISSION_STARTED] = transition_entered
        store.transition_before_commit_release[JobEvent.SUBMISSION_STARTED] = allow_transition
        store.transition_errors[JobEvent.SUBMISSION_STARTED] = RuntimeError(
            "pre-commit transition sentinel",
        )
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await transition_entered.wait()
        _ = run.cancel()
        await asyncio.sleep(0)
        assert not run.done()
        allow_transition.set()
        with pytest.raises(asyncio.CancelledError):
            await run
        return store, gateway, operation_log

    store, gateway, operation_log = asyncio.run(scenario())

    assert store.events == []
    assert store.releases == 0
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.LEASED
    assert operation_log == ["recover", "expire", "claim"]
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)


def test_run_once_cancelled_after_submission_started_commit_persists_uncertainty() -> None:
    async def scenario() -> tuple[RecordingStore, ScriptedConversationGateway, list[str]]:
        claim: ClaimedJob = _claim()
        operation_log: list[str] = []
        transition_committed: asyncio.Event = asyncio.Event()
        allow_transition_return: asyncio.Event = asyncio.Event()
        gateway: ScriptedConversationGateway = ScriptedConversationGateway()
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = operation_log
        store.transition_committed[JobEvent.SUBMISSION_STARTED] = transition_committed
        store.transition_after_commit_release[JobEvent.SUBMISSION_STARTED] = allow_transition_return
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await transition_committed.wait()
        _ = run.cancel()
        await asyncio.sleep(0)
        assert not run.done()
        allow_transition_return.set()
        with pytest.raises(asyncio.CancelledError):
            await run
        return store, gateway, operation_log

    store, gateway, operation_log = asyncio.run(scenario())

    assert store.events == [
        JobEvent.SUBMISSION_STARTED,
        JobEvent.SUBMISSION_BECAME_UNCERTAIN,
    ]
    assert store.releases == 1
    assert operation_log == [
        "recover",
        "expire",
        "claim",
        f"transition:{JobEvent.SUBMISSION_STARTED.value}",
        f"transition:{JobEvent.SUBMISSION_BECAME_UNCERTAIN.value}",
        "release",
    ]
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)


def test_run_once_with_cancelled_resistant_open_defers_close_and_retains_claim() -> None:
    async def scenario() -> tuple[RecordingStore, CancellationResistantOpenGateway, int, int]:
        claim: ClaimedJob = _claim()
        open_entered: asyncio.Event = asyncio.Event()
        release_open: asyncio.Event = asyncio.Event()
        gateway: CancellationResistantOpenGateway = CancellationResistantOpenGateway(
            open_entered,
            release_open,
        )
        store: RecordingStore = RecordingStore(claim)
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await open_entered.wait()
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        owned_before_release: int = len(worker._retained_guardians)
        close_calls_before_release: int = gateway.close_calls
        release_open.set()
        await _wait_for_retained_guardians(worker)
        return store, gateway, owned_before_release, close_calls_before_release

    store, gateway, owned_before_release, close_calls_before_release = asyncio.run(
        scenario(),
    )

    assert store.events == []
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.LEASED
    assert store.releases == 1
    assert owned_before_release == 1
    assert close_calls_before_release == 0
    assert gateway.close_calls == 1

def test_run_once_with_heartbeat_loss_and_resistant_open_defers_close() -> None:
    async def scenario() -> tuple[
        WorkerRunOutcome,
        RecordingStore,
        CancellationResistantOpenGateway,
        int,
        int,
    ]:
        claim: ClaimedJob = _claim()
        open_entered: asyncio.Event = asyncio.Event()
        release_open: asyncio.Event = asyncio.Event()
        gateway: CancellationResistantOpenGateway = CancellationResistantOpenGateway(
            open_entered,
            release_open,
        )
        store: RecordingStore = RecordingStore(claim)
        store.renewal_error = LeaseNotFoundError(claim.lease.id)
        clock: DeterministicClock = DeterministicClock(_NOW)
        worker: PromptJobWorker = _worker(store, gateway, clock, claimed=claim)
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await open_entered.wait()
        clock.advance(_RENEWAL_INTERVAL)
        outcome: WorkerRunOutcome = await run
        owned_before_release: int = len(worker._retained_guardians)
        close_calls_before_release: int = gateway.close_calls
        release_open.set()
        await _wait_for_retained_guardians(worker)
        return outcome, store, gateway, owned_before_release, close_calls_before_release

    outcome, store, gateway, owned_before_release, close_calls_before_release = asyncio.run(
        scenario(),
    )

    assert outcome is WorkerRunOutcome.CONTINUING
    assert store.renewals == 1
    assert store.events == []
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.LEASED
    assert store.releases == 0
    assert owned_before_release == 1
    assert close_calls_before_release == 0
    assert gateway.close_calls == 1

def test_run_once_with_resistant_submission_defers_close_and_retains_claim(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> tuple[RecordingStore, CancellationResistantGateway, int, int]:
        claim: ClaimedJob = _claim()
        submission_entered: asyncio.Event = asyncio.Event()
        release_submission: asyncio.Event = asyncio.Event()
        gateway: CancellationResistantGateway = CancellationResistantGateway(
            submission_entered,
            release_submission,
        )
        store: RecordingStore = RecordingStore(claim)
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await submission_entered.wait()
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        owned_before_release: int = len(worker._retained_guardians)
        close_calls_before_release: int = gateway.close_calls
        release_submission.set()
        await _wait_for_retained_guardians(worker)
        return store, gateway, owned_before_release, close_calls_before_release

    caplog.set_level("WARNING", logger="chatgpt_ui_mcp.runtime.worker")
    store, gateway, owned_before_release, close_calls_before_release = asyncio.run(
        scenario(),
    )

    assert store.events == [
        JobEvent.SUBMISSION_STARTED,
        JobEvent.SUBMISSION_BECAME_UNCERTAIN,
    ]
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.SUBMISSION_UNCERTAIN
    assert store.releases == 1
    assert owned_before_release == 1
    assert close_calls_before_release == 0
    assert gateway.close_calls == 1
    assert "retaining its session and durable claim under a guardian" in caplog.text
    assert "hello" not in caplog.text


def test_resistant_submission_retains_claim_when_uncertainty_persistence_fails() -> None:
    async def scenario() -> tuple[RecordingStore, CancellationResistantGateway, list[dict[str, object]]]:
        claim: ClaimedJob = _claim()
        submission_entered: asyncio.Event = asyncio.Event()
        release_submission: asyncio.Event = asyncio.Event()
        gateway: CancellationResistantGateway = CancellationResistantGateway(
            submission_entered,
            release_submission,
        )
        store: RecordingStore = RecordingStore(claim)
        store.transition_errors[JobEvent.SUBMISSION_BECAME_UNCERTAIN] = RuntimeError(
            "uncertainty transition sentinel",
        )
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        unhandled: list[dict[str, object]] = []
        loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, context: unhandled.append(context))
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await submission_entered.wait()
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        release_submission.set()
        await _wait_for_retained_guardians(worker)
        return store, gateway, unhandled

    store, gateway, unhandled = asyncio.run(scenario())

    assert store.events == [JobEvent.SUBMISSION_STARTED]
    assert store.active_claim is not None
    assert store.active_claim.record.lifecycle.state is JobState.SUBMITTING
    assert store.releases == 0
    assert gateway.close_calls == 1
    assert unhandled == []


def test_deferred_close_failure_is_consumed_and_logged_safely(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> tuple[RecordingStore, CancellationResistantGateway]:
        claim: ClaimedJob = _claim()
        submission_entered: asyncio.Event = asyncio.Event()
        release_submission: asyncio.Event = asyncio.Event()
        gateway: CancellationResistantGateway = CancellationResistantGateway(
            submission_entered,
            release_submission,
            close_error=RuntimeError("sensitive deferred close sentinel"),
        )
        store: RecordingStore = RecordingStore(claim)
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await submission_entered.wait()
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        release_submission.set()
        await _wait_for_retained_guardians(worker)
        return store, gateway

    caplog.set_level("ERROR", logger="chatgpt_ui_mcp.runtime.worker")
    store, gateway = asyncio.run(scenario())

    assert store.events == [
        JobEvent.SUBMISSION_STARTED,
        JobEvent.SUBMISSION_BECAME_UNCERTAIN,
    ]
    assert store.releases == 1
    assert gateway.close_calls == 1
    assert "Retained gateway session close failed." in caplog.text
    assert "sensitive deferred close sentinel" not in caplog.text
    assert "hello" not in caplog.text

def test_run_once_cancelled_during_submission_drains_and_persists_uncertainty() -> None:
    async def scenario() -> tuple[RecordingStore, list[str], list[str]]:
        claim: ClaimedJob = _claim()
        operation_log: list[str] = []
        submission_entered: asyncio.Event = asyncio.Event()
        uncertainty_committed: asyncio.Event = asyncio.Event()
        allow_uncertainty_return: asyncio.Event = asyncio.Event()
        gateway: CancellationRecordingGateway = CancellationRecordingGateway(
            operation_log,
            submission_entered,
        )
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = operation_log
        store.transition_committed[JobEvent.SUBMISSION_BECAME_UNCERTAIN] = uncertainty_committed
        store.transition_after_commit_release[JobEvent.SUBMISSION_BECAME_UNCERTAIN] = allow_uncertainty_return
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await submission_entered.wait()
        _ = run.cancel()
        _ = await uncertainty_committed.wait()
        _ = run.cancel()
        await asyncio.sleep(0)
        assert not run.done()
        allow_uncertainty_return.set()
        with pytest.raises(asyncio.CancelledError):
            await run
        current_task: asyncio.Task[object] | None = asyncio.current_task()
        orphan_names: list[str] = [
            task.get_name() for task in asyncio.all_tasks() if task is not current_task and not task.done()
        ]
        return store, operation_log, orphan_names

    store, operation_log, orphan_names = asyncio.run(scenario())

    assert store.events == [
        JobEvent.SUBMISSION_STARTED,
        JobEvent.SUBMISSION_BECAME_UNCERTAIN,
    ]
    assert operation_log == [
        "recover",
        "expire",
        "claim",
        f"transition:{JobEvent.SUBMISSION_STARTED.value}",
        "gateway-drained",
        f"transition:{JobEvent.SUBMISSION_BECAME_UNCERTAIN.value}",
        "close",
        "release",
    ]
    assert store.releases == 1
    assert orphan_names == []


def test_run_once_cancelled_during_submission_retains_claim_when_uncertainty_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> tuple[RecordingStore, list[str]]:
        claim: ClaimedJob = _claim()
        operation_log: list[str] = []
        submission_entered: asyncio.Event = asyncio.Event()
        gateway: CancellationRecordingGateway = CancellationRecordingGateway(
            operation_log,
            submission_entered,
        )
        store: RecordingStore = RecordingStore(claim)
        store.operation_log = operation_log
        store.transition_errors[JobEvent.SUBMISSION_BECAME_UNCERTAIN] = RuntimeError(
            "sensitive transition sentinel",
        )
        worker: PromptJobWorker = _worker(
            store,
            gateway,
            DeterministicClock(_NOW),
            claimed=claim,
        )
        run: asyncio.Task[WorkerRunOutcome] = asyncio.create_task(worker.run_once())
        _ = await submission_entered.wait()
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        return store, operation_log

    caplog.set_level("ERROR", logger="chatgpt_ui_mcp.runtime.worker")
    store, operation_log = asyncio.run(scenario())

    assert store.events == [JobEvent.SUBMISSION_STARTED]
    assert operation_log == [
        "recover",
        "expire",
        "claim",
        f"transition:{JobEvent.SUBMISSION_STARTED.value}",
        "gateway-drained",
        "close",
    ]
    assert store.releases == 0
    assert "retaining the durable claim for expiry recovery" in caplog.text
    assert "sensitive transition sentinel" not in caplog.text
    assert "hello" not in caplog.text


def test_run_once_with_open_exception_requeues_before_submission() -> None:
    claim = _claim()
    store = RecordingStore(claim)
    worker = _worker(
        store,
        OpenFailingGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.CONTINUING
    assert store.events == [JobEvent.LEASE_LOST_BEFORE_SUBMISSION]


@pytest.mark.parametrize(
    ("lifecycle", "expected"),
    [
        (
            JobLifecycle(state=JobState.SUBMISSION_UNCERTAIN),
            WorkerRunOutcome.UNCERTAIN,
        ),
        (
            JobLifecycle(
                state=JobState.GENERATING,
                submission_confirmed=True,
                generation_started_at=_NOW,
            ),
            WorkerRunOutcome.CONTINUING,
        ),
        (
            JobLifecycle(
                state=JobState.STABILIZING,
                submission_confirmed=True,
                generation_started_at=_NOW,
            ),
            WorkerRunOutcome.CONTINUING,
        ),
        (
            JobLifecycle(
                state=JobState.CANCEL_REQUESTED,
                resume_state=JobState.SUBMISSION_UNCERTAIN,
                cancellation_requested_at=_NOW,
            ),
            WorkerRunOutcome.UNCERTAIN,
        ),
        (
            JobLifecycle(
                state=JobState.CANCEL_REQUESTED,
                resume_state=JobState.GENERATING,
                submission_confirmed=True,
                generation_started_at=_NOW,
                cancellation_requested_at=_NOW,
            ),
            WorkerRunOutcome.CONTINUING,
        ),
    ],
)
def test_run_once_with_recovered_open_exception_preserves_state(
    lifecycle: JobLifecycle,
    expected: WorkerRunOutcome,
) -> None:
    claim = _claim(lifecycle.state, lifecycle=lifecycle)
    store = RecordingStore(claim)
    worker = _worker(
        store,
        OpenFailingGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is expected
    assert store.events == []


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        (ReconciliationOutcome.PROMPT_NOT_FOUND, WorkerRunOutcome.CONTINUING),
        (ReconciliationOutcome.INCONCLUSIVE, WorkerRunOutcome.UNCERTAIN),
    ],
)
def test_run_once_with_uncertain_reconciliation(
    outcome: ReconciliationOutcome,
    expected: WorkerRunOutcome,
) -> None:
    claim = _claim(JobState.SUBMISSION_UNCERTAIN)
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        reconciliations=[
            (conversation_id, [ReconciliationResult(outcome=outcome)]),
        ],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is expected
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)


def test_run_once_with_completed_reconciliation_completes_without_submit() -> None:
    claim = _claim(JobState.SUBMISSION_UNCERTAIN)
    conversation_id = claim.record.snapshot.conversation_id
    observation = _observation()
    gateway = ScriptedConversationGateway(
        reconciliations=[
            (
                conversation_id,
                [
                    ReconciliationResult(
                        outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
                        observation=observation,
                    ),
                ],
            ),
        ],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.COMPLETED
    assert store.completed
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)


def test_run_once_with_observation_disconnect_preserves_active_state() -> None:
    lifecycle = JobLifecycle(
        state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
    )
    claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
    store = RecordingStore(claim)
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.CONTINUING
    assert store.events == []


def test_run_once_with_input_required_pauses() -> None:
    lifecycle = JobLifecycle(
        state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
    )
    claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        observations=[(conversation_id, [_observation(input_required=True)])],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.PAUSED
    assert store.events == [JobEvent.INPUT_BECAME_REQUIRED]


def test_run_once_with_visible_error_fails() -> None:
    lifecycle = JobLifecycle(
        state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
    )
    claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        observations=[(conversation_id, [_observation(visible_error=True)])],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.FAILED
    assert store.events == [JobEvent.FAILURE_CONFIRMED]


def test_run_once_with_changed_response_restarts_stabilization() -> None:
    lifecycle = JobLifecycle(
        state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
    )
    claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        observations=[
            (
                conversation_id,
                [
                    _observation(fingerprint="first"),
                    _observation(fingerprint="changed"),
                    _observation(fingerprint="changed"),
                ],
            ),
        ],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.COMPLETED
    assert store.events == [
        JobEvent.GENERATION_STOPPED,
        JobEvent.RESPONSE_CHANGED,
        JobEvent.GENERATION_STOPPED,
    ]


def test_run_once_with_post_submission_cancellation_stops_generation() -> None:
    lifecycle = JobLifecycle(
        state=JobState.CANCEL_REQUESTED,
        resume_state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
        cancellation_requested_at=_NOW,
    )
    claim = _claim(JobState.CANCEL_REQUESTED, lifecycle=lifecycle)
    gateway = ScriptedConversationGateway()
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.CANCELLED
    assert store.events == [JobEvent.CANCELLATION_CONFIRMED]
    assert any(call.method is GatewayMethod.STOP_GENERATION for call in gateway.calls)


@pytest.mark.parametrize(
    ("result", "expected", "expected_events"),
    [
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING,
                observation=_observation(generating=True, fingerprint=None),
            ),
            WorkerRunOutcome.CANCELLED,
            [
                JobEvent.RECONCILED_PROMPT_FOUND_GENERATING,
                JobEvent.CANCELLATION_CONFIRMED,
            ],
        ),
        (
            ReconciliationResult(
                outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
                observation=_observation(),
            ),
            WorkerRunOutcome.COMPLETED,
            [],
        ),
        (
            ReconciliationResult(outcome=ReconciliationOutcome.PROMPT_NOT_FOUND),
            WorkerRunOutcome.CANCELLED,
            [JobEvent.RECONCILED_PROMPT_NOT_FOUND],
        ),
        (
            ReconciliationResult(outcome=ReconciliationOutcome.INCONCLUSIVE),
            WorkerRunOutcome.UNCERTAIN,
            [JobEvent.RECONCILIATION_INCONCLUSIVE],
        ),
    ],
)
def test_run_once_with_cancellation_reconciliation(
    result: ReconciliationResult,
    expected: WorkerRunOutcome,
    expected_events: list[JobEvent],
) -> None:
    lifecycle = JobLifecycle(
        state=JobState.CANCEL_REQUESTED,
        resume_state=JobState.SUBMISSION_UNCERTAIN,
        cancellation_requested_at=_NOW,
    )
    claim = _claim(JobState.CANCEL_REQUESTED, lifecycle=lifecycle)
    conversation_id = claim.record.snapshot.conversation_id
    gateway = ScriptedConversationGateway(
        reconciliations=[(conversation_id, [result])],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is expected
    assert store.events == expected_events
    assert store.completed is (expected is WorkerRunOutcome.COMPLETED)


def test_run_once_with_cancellation_reconciliation_failure_remains_uncertain() -> None:
    lifecycle = JobLifecycle(
        state=JobState.CANCEL_REQUESTED,
        resume_state=JobState.SUBMISSION_UNCERTAIN,
        cancellation_requested_at=_NOW,
    )
    claim = _claim(JobState.CANCEL_REQUESTED, lifecycle=lifecycle)
    store = RecordingStore(claim)
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.UNCERTAIN
    assert store.events == []


def test_run_once_with_stop_failure_preserves_cancellation() -> None:
    lifecycle = JobLifecycle(
        state=JobState.CANCEL_REQUESTED,
        resume_state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW,
        cancellation_requested_at=_NOW,
    )
    claim = _claim(JobState.CANCEL_REQUESTED, lifecycle=lifecycle)
    store = RecordingStore(claim)
    worker = _worker(
        store,
        StopFailingGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.CONTINUING
    assert store.events == []


def test_run_once_with_generation_deadline_fails_before_observation() -> None:
    lifecycle = JobLifecycle(
        state=JobState.GENERATING,
        submission_confirmed=True,
        generation_started_at=_NOW - _GENERATION_TIMEOUT,
    )
    claim = _claim(JobState.GENERATING, lifecycle=lifecycle)
    gateway = ScriptedConversationGateway()
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.FAILED
    assert store.events == [JobEvent.GENERATION_TIMED_OUT]
    assert all(call.method is not GatewayMethod.OBSERVE_RESPONSE for call in gateway.calls)


def test_run_once_with_expired_job_records_expiry() -> None:
    claim = _claim(expires_at=_NOW - timedelta(seconds=1))
    store = RecordingStore(claim)
    worker = _worker(
        store,
        ScriptedConversationGateway(),
        DeterministicClock(_NOW),
        claimed=claim,
    )

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.FAILED
    assert store.events == [JobEvent.JOB_EXPIRED]


def test_run_once_renews_and_releases_lease_while_gateway_is_active() -> None:
    async def scenario() -> tuple[WorkerRunOutcome, int, int]:
        claim = _claim()
        conversation_id = claim.record.snapshot.conversation_id
        barrier = AsyncCallBarrier()
        gateway = ScriptedConversationGateway(
            submissions=[(conversation_id, [GatewaySubmissionOutcome.UNCERTAIN])],
            barriers=[
                (
                    GatewayCallKey(GatewayMethod.OPEN_CONVERSATION, conversation_id),
                    barrier,
                ),
            ],
        )
        store = RecordingStore(claim)
        clock = DeterministicClock(_NOW)
        worker = _worker(store, gateway, clock, claimed=claim)
        run = asyncio.create_task(worker.run_once())
        await barrier.wait_until_entered()
        clock.advance(_RENEWAL_INTERVAL)
        await asyncio.sleep(0)
        barrier.release()
        return await run, store.renewals, store.releases

    outcome, renewals, releases = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.UNCERTAIN
    assert renewals == 1
    assert releases == 1


def test_run_once_with_heartbeat_loss_cancels_gateway_before_submit() -> None:
    async def scenario() -> tuple[WorkerRunOutcome, RecordingStore, ScriptedConversationGateway]:
        claim = _claim()
        conversation_id = claim.record.snapshot.conversation_id
        barrier = AsyncCallBarrier()
        gateway = ScriptedConversationGateway(
            submissions=[(conversation_id, [GatewaySubmissionOutcome.CONFIRMED])],
            barriers=[
                (
                    GatewayCallKey(GatewayMethod.OPEN_CONVERSATION, conversation_id),
                    barrier,
                ),
            ],
        )
        store = RecordingStore(claim)
        store.renewal_error = LeaseNotFoundError(claim.lease.id)
        clock = DeterministicClock(_NOW)
        worker = _worker(store, gateway, clock, claimed=claim)
        run = asyncio.create_task(worker.run_once())
        await barrier.wait_until_entered()
        clock.advance(_RENEWAL_INTERVAL)
        await asyncio.sleep(0)
        return await run, store, gateway

    outcome, store, gateway = asyncio.run(scenario())

    assert outcome is WorkerRunOutcome.CONTINUING
    assert store.renewals == 1
    assert all(call.method is not GatewayMethod.SUBMIT_PROMPT for call in gateway.calls)
    assert store.events == []


def test_run_once_with_close_failure_preserves_worker_outcome() -> None:
    claim = _claim()
    conversation_id = claim.record.snapshot.conversation_id
    gateway = CloseFailingGateway(
        submissions=[(conversation_id, [GatewaySubmissionOutcome.UNCERTAIN])],
    )
    store = RecordingStore(claim)
    worker = _worker(store, gateway, DeterministicClock(_NOW), claimed=claim)

    assert asyncio.run(worker.run_once()) is WorkerRunOutcome.UNCERTAIN
    assert store.releases == 1
