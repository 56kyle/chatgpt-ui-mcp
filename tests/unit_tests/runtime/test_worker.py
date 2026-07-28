import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import final
from uuid import uuid4

import pytest
from typing_extensions import override

from chatgpt_ui_mcp.adapters.fakes import AsyncCallBarrier
from chatgpt_ui_mcp.adapters.fakes import DeterministicClock
from chatgpt_ui_mcp.adapters.fakes import GatewayCallKey
from chatgpt_ui_mcp.adapters.fakes import GatewayMethod
from chatgpt_ui_mcp.adapters.fakes import ScriptedConversationGateway
from chatgpt_ui_mcp.adapters.fakes import SequenceIdentifierFactory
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
from chatgpt_ui_mcp.orchestration.jobs import transition
from chatgpt_ui_mcp.runtime.worker import PromptJobWorker
from chatgpt_ui_mcp.runtime.worker import WorkerRunOutcome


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
        self.expiry_runs: int = 0
        self.renewal_error: Exception | None = None
        self.claims: int = 0
        self.claim_entered: asyncio.Event | None = None
        self.claim_release: asyncio.Event | None = None

    async def expire_due_jobs(self, *, at: datetime) -> tuple[JobId, ...]:
        del at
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
        del execution_id, lease_id, at, lease_duration, max_active_leases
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
        self.releases += 1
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
    async def open_conversation(self, conversation_id: ConversationId) -> None:
        del conversation_id
        raise RuntimeError("open failed")


@final
class StopFailingGateway(ScriptedConversationGateway):
    @override
    async def stop_generation(self, conversation_id: ConversationId) -> None:
        del conversation_id
        raise RuntimeError("stop failed")


@final
class CloseFailingGateway(ScriptedConversationGateway):
    @override
    async def close_conversation(self, conversation_id: ConversationId) -> None:
        del conversation_id
        raise RuntimeError("close failed")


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
    clock: DeterministicClock,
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
