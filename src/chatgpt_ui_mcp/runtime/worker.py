"""Module containing prompt-job execution for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import TypeVar
from typing import cast
from typing import final

from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.orchestration.jobs import CompletionDecision
from chatgpt_ui_mcp.orchestration.jobs import CompletionEvaluation
from chatgpt_ui_mcp.orchestration.jobs import CompletionEvidence
from chatgpt_ui_mcp.orchestration.jobs import JobEvent
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome
from chatgpt_ui_mcp.orchestration.jobs import evaluate_completion
from chatgpt_ui_mcp.orchestration.jobs import reconciliation_event
from chatgpt_ui_mcp.orchestration.jobs import transition


if TYPE_CHECKING:
    from collections.abc import Awaitable
    from datetime import datetime

    from chatgpt_ui_mcp.application.models import ClaimedJob
    from chatgpt_ui_mcp.application.models import GatewayObservation
    from chatgpt_ui_mcp.application.models import JobLease
    from chatgpt_ui_mcp.application.models import JobRecord
    from chatgpt_ui_mcp.application.models import JobSnapshot
    from chatgpt_ui_mcp.application.models import PromptResult
    from chatgpt_ui_mcp.application.models import ReconciliationResult
    from chatgpt_ui_mcp.application.ports import ChatGPTConversationGateway
    from chatgpt_ui_mcp.application.ports import Clock
    from chatgpt_ui_mcp.application.ports import ConversationSession
    from chatgpt_ui_mcp.application.ports import IdentifierFactory
    from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
    from chatgpt_ui_mcp.orchestration.identifiers import JobId
    from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
    from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle


class _WorkerStore(Protocol):
    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]: ...

    async def expire_due_jobs(self, *, at: datetime) -> tuple[JobId, ...]: ...

    async def claim_next_eligible_job(
        self,
        *,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        at: datetime,
        lease_duration: timedelta,
        max_active_leases: int,
    ) -> ClaimedJob | None: ...

    async def transition_job(
        self,
        job_id: JobId,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        expected_version: int,
        event: JobEvent,
        at: datetime,
    ) -> JobSnapshot: ...

    async def renew_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
        lease_duration: timedelta,
    ) -> JobLease: ...

    async def release_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
    ) -> None: ...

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
    ) -> PromptResult: ...


_GatewayResult = TypeVar("_GatewayResult")
_LOGGER = logging.getLogger(__name__)
_GATEWAY_CANCELLATION_HANDOFFS = 3


class _LeaseRenewalFailedError(Exception):
    """Signal that a worker lost its durable execution fence."""


class _GatewayOperationStillRunningError(asyncio.CancelledError):
    """Signal cancellation before a gateway child stopped."""

    def __init__(
        self,
        operation_task: asyncio.Future[object],
        *,
        returns_session: bool,
    ) -> None:
        self.operation_task: asyncio.Future[object] = operation_task
        self.returns_session: bool = returns_session
        super().__init__()


class _GatewayOperationStillRunningAfterFenceLossError(_LeaseRenewalFailedError):
    """Signal fence loss before a gateway child stopped."""

    def __init__(
        self,
        operation_task: asyncio.Future[object],
        *,
        returns_session: bool,
    ) -> None:
        self.operation_task: asyncio.Future[object] = operation_task
        self.returns_session: bool = returns_session
        super().__init__()


class WorkerRunOutcome(str, Enum):
    """Outcome of attempting to run one eligible durable job."""

    IDLE = "IDLE"
    COMPLETED = "COMPLETED"
    PAUSED = "PAUSED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"
    UNCERTAIN = "UNCERTAIN"
    CONTINUING = "CONTINUING"


class _CancellationDrainResult(str, Enum):
    DRAINED = "DRAINED"
    STILL_RUNNING = "STILL_RUNNING"


class _CancellationReconciliationAction(str, Enum):
    COMPLETE = "COMPLETE"
    CANCEL = "CANCEL"
    REMAIN_UNCERTAIN = "REMAIN_UNCERTAIN"
    STOP_GENERATION = "STOP_GENERATION"


@dataclass
class _ClaimContext:
    record: JobRecord
    lease: JobLease
    session: ConversationSession | None = None
    release_claim_on_cleanup: bool = True
    close_conversation_on_cleanup: bool = True
    guardian_owns_cleanup: bool = False


@dataclass(frozen=True, slots=True)
class _ClaimRunResult:
    outcome: WorkerRunOutcome
    lease_released: bool = False


@dataclass(frozen=True, slots=True)
class _GatewayOpenResult:
    session: ConversationSession | None
    outcome: WorkerRunOutcome | None = None


@dataclass(frozen=True, slots=True)
class _ObservationIterationResult:
    evidence: CompletionEvidence | None
    run_result: _ClaimRunResult | None = None


@final
class PromptJobWorker:
    """Claim and execute one durable prompt job at a time."""

    def __init__(
        self,
        *,
        store: _WorkerStore,
        gateway: ChatGPTConversationGateway,
        clock: Clock,
        ids: IdentifierFactory,
        lease_duration: timedelta,
        lease_renewal_interval: timedelta,
        stabilization_interval: timedelta,
        generation_timeout: timedelta,
        max_active_leases: int,
    ) -> None:
        """Initialize the worker with explicit runtime dependencies."""
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        if not timedelta(0) < lease_renewal_interval < lease_duration:
            raise ValueError(
                "lease_renewal_interval must be positive and shorter than lease_duration",
            )
        if stabilization_interval < timedelta(0):
            raise ValueError("stabilization_interval cannot be negative")
        if generation_timeout <= timedelta(0):
            raise ValueError("generation_timeout must be positive")
        if max_active_leases < 1:
            raise ValueError("max_active_leases must be positive")
        self._store: _WorkerStore = store
        self._gateway: ChatGPTConversationGateway = gateway
        self._clock: Clock = clock
        self._ids: IdentifierFactory = ids
        self._lease_duration: timedelta = lease_duration
        self._lease_renewal_interval: timedelta = lease_renewal_interval
        self._stabilization_interval: timedelta = stabilization_interval
        self._generation_timeout: timedelta = generation_timeout
        self._max_active_leases: int = max_active_leases
        self._claim_lock: asyncio.Lock = asyncio.Lock()
        self._claiming_stopped: bool = False
        self._retained_guardians: set[asyncio.Task[None]] = set()

    async def stop_claiming(self) -> None:
        """Permanently stop new claims after any in-progress claim linearizes."""
        async with self._claim_lock:
            self._claiming_stopped = True

    async def run_once(self) -> WorkerRunOutcome:
        """Claim at most one job and advance it until yielding or terminal."""
        context: _ClaimContext | None = await self._claim_next_job()
        if context is None:
            return WorkerRunOutcome.IDLE

        heartbeat: asyncio.Task[None] = asyncio.create_task(
            self._renew_lease(
                context.lease.id,
                context.lease.execution_id,
            ),
            name=f"prompt-job-lease-{context.lease.id}",
        )
        open_result: _GatewayOpenResult = _GatewayOpenResult(session=None)
        run_result: _ClaimRunResult = _ClaimRunResult(WorkerRunOutcome.CONTINUING)
        try:
            open_result = await self._open_claimed_conversation(context, heartbeat)
            if open_result.outcome is not None:
                run_result = _ClaimRunResult(open_result.outcome)
                return run_result.outcome
            context.session = open_result.session
            run_result = await self._dispatch_claimed_job(context, heartbeat)
            return run_result.outcome
        except _GatewayOperationStillRunningError as error:
            self._transfer_to_retained_guardian(context, heartbeat, error)
            raise
        except _GatewayOperationStillRunningAfterFenceLossError as error:
            self._transfer_to_retained_guardian(context, heartbeat, error)
            return self._fence_loss_outcome(context)
        finally:
            await self._cleanup_claim(
                context,
                heartbeat,
                lease_released=run_result.lease_released,
            )

    async def _claim_next_job(self) -> _ClaimContext | None:
        async with self._claim_lock:
            if self._claiming_stopped:
                return None
            claim_at: datetime = self._clock.now()
            _ = await self._store.recover_expired_leases(at=claim_at)
            _ = await self._store.expire_due_jobs(at=claim_at)
            execution_id: ExecutionId = self._ids.new_execution_id()
            lease_id: LeaseId = self._ids.new_lease_id()
            claimed: ClaimedJob | None = await self._store.claim_next_eligible_job(
                execution_id=execution_id,
                lease_id=lease_id,
                at=claim_at,
                lease_duration=self._lease_duration,
                max_active_leases=self._max_active_leases,
            )
        if claimed is None:
            return None
        return _ClaimContext(record=claimed.record, lease=claimed.lease)

    async def _open_claimed_conversation(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _GatewayOpenResult:
        try:
            session: ConversationSession = await self._await_gateway_operation_with_heartbeat(
                self._gateway.open_conversation(
                    claimed.record.snapshot.conversation_id,
                ),
                heartbeat,
                returns_session=True,
            )
        except _GatewayOperationStillRunningAfterFenceLossError:
            raise
        except _LeaseRenewalFailedError:
            return _GatewayOpenResult(
                session=None,
                outcome=self._fence_loss_outcome(claimed),
            )
        except Exception:  # noqa: BLE001 - the gateway exception contract is open.
            try:
                outcome: WorkerRunOutcome = await self._handle_open_failure(claimed)
            except (LeaseNotFoundError, LeaseOwnershipError):
                outcome = self._fence_loss_outcome(claimed)
            return _GatewayOpenResult(session=None, outcome=outcome)
        return _GatewayOpenResult(session=session)

    async def _dispatch_claimed_job(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        try:
            state: JobState = claimed.record.lifecycle.state
            if self._clock.now() >= claimed.record.snapshot.expires_at:
                await self._transition(claimed, JobEvent.JOB_EXPIRED)
                return _ClaimRunResult(WorkerRunOutcome.FAILED)
            if state is JobState.LEASED:
                return await self._submit(claimed, heartbeat)
            if state is JobState.SUBMISSION_UNCERTAIN:
                return await self._reconcile(claimed, heartbeat)
            if state in {JobState.GENERATING, JobState.STABILIZING}:
                return await self._observe(claimed, heartbeat)
            if state is JobState.CANCEL_REQUESTED:
                return await self._cancel(claimed, heartbeat)
            return _ClaimRunResult(WorkerRunOutcome.PAUSED)
        except _GatewayOperationStillRunningAfterFenceLossError:
            raise
        except _LeaseRenewalFailedError:
            return _ClaimRunResult(self._fence_loss_outcome(claimed))
        except (LeaseNotFoundError, LeaseOwnershipError):
            return _ClaimRunResult(self._fence_loss_outcome(claimed))

    def _transfer_to_retained_guardian(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
        error: _GatewayOperationStillRunningError
        | _GatewayOperationStillRunningAfterFenceLossError,
    ) -> None:
        claimed.close_conversation_on_cleanup = False
        claimed.guardian_owns_cleanup = True
        guardian: asyncio.Task[None] = asyncio.create_task(
            self._guard_retained_gateway_operation(
                claimed,
                heartbeat,
                error.operation_task,
                returns_session=error.returns_session,
            ),
            name=f"prompt-job-retained-guardian-{claimed.record.snapshot.id}",
        )
        self._retained_guardians.add(guardian)
        guardian.add_done_callback(self._finish_retained_guardian)
        _LOGGER.warning(
            "Gateway operation did not stop during bounded cancellation; "
            + "retaining its session and durable claim under a guardian.",
        )

    async def _guard_retained_gateway_operation(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
        operation_task: asyncio.Future[object],
        *,
        returns_session: bool,
    ) -> None:
        session: ConversationSession | None = claimed.session
        result, fence_valid = await self._await_guarded_operation(
            operation_task,
            heartbeat,
        )
        if returns_session and result is not None:
            session = cast("ConversationSession", result)
        await self._close_retained_session(session)
        if heartbeat.done():
            fence_valid = False
        await self._stop_heartbeat(heartbeat)
        if fence_valid and claimed.release_claim_on_cleanup:
            await self._release_guarded_claim(claimed)

    async def _await_guarded_operation(
        self,
        operation_task: asyncio.Future[object],
        heartbeat: asyncio.Task[None],
    ) -> tuple[object | None, bool]:
        fence_valid: bool = not heartbeat.done()
        if fence_valid:
            done: set[asyncio.Future[object] | asyncio.Task[None]]
            done, _ = await asyncio.wait(
                {operation_task, heartbeat},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if heartbeat in done:
                fence_valid = False
                if not operation_task.done():
                    _ = operation_task.cancel()
        result: object | None = await self._await_retained_operation(operation_task)
        return result, fence_valid and not heartbeat.done()

    @staticmethod
    async def _close_retained_session(session: ConversationSession | None) -> None:
        if session is None:
            return
        try:
            await session.close()
        except asyncio.CancelledError:
            raise
        except BaseException:  # noqa: BLE001 - guardian owns all late cleanup.
            _LOGGER.error("Retained gateway session close failed.")

    async def _release_guarded_claim(self, claimed: _ClaimContext) -> None:
        with suppress(LeaseNotFoundError, LeaseOwnershipError):
            await self._store.release_lease(
                claimed.lease.id,
                execution_id=claimed.lease.execution_id,
                at=self._clock.now(),
            )

    @staticmethod
    async def _await_retained_operation(
        operation_task: asyncio.Future[object],
    ) -> object | None:
        try:
            return await asyncio.shield(operation_task)
        except asyncio.CancelledError:
            if not operation_task.done():
                raise
            return None
        except Exception:  # noqa: BLE001 - late failures never escape ownership.
            return None

    def _finish_retained_guardian(self, guardian: asyncio.Task[None]) -> None:
        self._retained_guardians.discard(guardian)
        self._consume_gateway_operation_result(guardian)

    async def _cleanup_claim(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
        *,
        lease_released: bool,
    ) -> None:
        if claimed.guardian_owns_cleanup:
            return
        await self._stop_heartbeat(heartbeat)
        if claimed.session is not None and claimed.close_conversation_on_cleanup:
            with suppress(Exception):
                await claimed.session.close()
        if not lease_released and claimed.release_claim_on_cleanup:
            with suppress(LeaseNotFoundError, LeaseOwnershipError):
                await self._store.release_lease(
                    claimed.lease.id,
                    execution_id=claimed.lease.execution_id,
                    at=self._clock.now(),
                )

    async def _submit(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        claimed.release_claim_on_cleanup = False
        submission_started_task: asyncio.Task[None] = asyncio.create_task(
            self._transition(claimed, JobEvent.SUBMISSION_STARTED),
            name=f"prompt-job-submission-start-{claimed.record.snapshot.id}",
        )
        try:
            await asyncio.shield(submission_started_task)
        except asyncio.CancelledError:
            submission_started: bool = await self._drain_transition_after_cancellation(
                submission_started_task,
            )
            if submission_started:
                await self._persist_interrupted_submission_uncertainty(claimed)
            raise
        try:
            try:
                outcome: GatewaySubmissionOutcome = await self._await_gateway_operation_with_heartbeat(
                    self._require_session(claimed).submit_prompt(
                        claimed.record.command.prompt,
                    ),
                    heartbeat,
                )
            except _LeaseRenewalFailedError:
                raise
            except Exception:  # noqa: BLE001 - any post-action failure is uncertain.
                outcome = GatewaySubmissionOutcome.UNCERTAIN
            if outcome is GatewaySubmissionOutcome.UNCERTAIN:
                await self._transition(
                    claimed,
                    JobEvent.SUBMISSION_BECAME_UNCERTAIN,
                )
                claimed.release_claim_on_cleanup = True
                return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
            await self._transition(claimed, JobEvent.SUBMISSION_CONFIRMED)
            claimed.release_claim_on_cleanup = True
        except _GatewayOperationStillRunningError:
            await self._persist_interrupted_submission_uncertainty(claimed)
            raise
        except asyncio.CancelledError:
            await self._persist_interrupted_submission_uncertainty(claimed)
            raise
        except _LeaseRenewalFailedError:
            raise
        return await self._observe(claimed, heartbeat)

    async def _persist_interrupted_submission_uncertainty(
        self,
        claimed: _ClaimContext,
    ) -> None:
        transition_task: asyncio.Task[None] = asyncio.create_task(
            self._transition(
                claimed,
                JobEvent.SUBMISSION_BECAME_UNCERTAIN,
            ),
            name=f"prompt-job-uncertainty-{claimed.record.snapshot.id}",
        )
        transition_succeeded: bool = await self._drain_transition_after_cancellation(
            transition_task,
        )
        if not transition_succeeded:
            _LOGGER.error(
                "Could not persist interrupted prompt submission uncertainty; "
                + "retaining the durable claim for expiry recovery.",
            )
            return
        claimed.release_claim_on_cleanup = True

    @staticmethod
    async def _drain_transition_after_cancellation(
        transition_task: asyncio.Task[None],
    ) -> bool:
        while not transition_task.done():
            try:
                await asyncio.shield(transition_task)
            except asyncio.CancelledError:
                continue
            except BaseException:  # noqa: BLE001 - preserve the worker cancellation.
                break
        try:
            _ = transition_task.result()
        except BaseException:  # noqa: BLE001 - report transition success as data.
            return False
        return True

    async def _reconcile(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        try:
            result: ReconciliationResult = await self._await_gateway_operation_with_heartbeat(
                self._require_session(claimed).reconcile_prompt(
                    claimed.record.command.prompt,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - reconciliation must remain retryable.
            return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
        event: JobEvent = reconciliation_event(result.outcome)
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_COMPLETE:
            observation: GatewayObservation | None = result.observation
            if observation is None:
                return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
            return await self._complete(
                claimed,
                observation,
                event=JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
            )
        await self._transition(claimed, event)
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_GENERATING:
            return await self._observe(claimed, heartbeat)
        if result.outcome is ReconciliationOutcome.PROMPT_NOT_FOUND:
            return _ClaimRunResult(WorkerRunOutcome.CONTINUING)
        return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)

    async def _observe(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        evidence: CompletionEvidence | None = None
        while True:
            iteration: _ObservationIterationResult = await self._observe_once(
                claimed,
                heartbeat,
                evidence,
            )
            if iteration.run_result is not None:
                return iteration.run_result
            evidence = iteration.evidence
            await self._clock.sleep(self._stabilization_interval)

    async def _observe_once(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
        evidence: CompletionEvidence | None,
    ) -> _ObservationIterationResult:
        deadline_outcome: WorkerRunOutcome | None = await self._enforce_deadlines(claimed)
        if deadline_outcome is not None:
            return _ObservationIterationResult(
                evidence=evidence,
                run_result=_ClaimRunResult(deadline_outcome),
            )
        try:
            observation: GatewayObservation = await self._await_gateway_operation_with_heartbeat(
                self._require_session(claimed).observe_response(),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - observation disconnect preserves state.
            return _ObservationIterationResult(
                evidence=evidence,
                run_result=_ClaimRunResult(WorkerRunOutcome.CONTINUING),
            )
        evaluation: CompletionEvaluation = evaluate_completion(
            evidence,
            observation.completion,
            self._stabilization_interval,
        )
        if evaluation.decision is CompletionDecision.COMPLETE:
            completion: _ClaimRunResult = await self._complete(
                claimed,
                observation,
                event=JobEvent.COMPLETION_CONFIRMED,
            )
            return _ObservationIterationResult(
                evidence=evaluation.evidence,
                run_result=completion,
            )
        policy_outcome: WorkerRunOutcome | None = await self._apply_completion_policy(
            claimed,
            evaluation,
            evidence,
        )
        policy_result: _ClaimRunResult | None = _ClaimRunResult(policy_outcome) if policy_outcome is not None else None
        return _ObservationIterationResult(
            evidence=evaluation.evidence,
            run_result=policy_result,
        )

    async def _apply_completion_policy(
        self,
        claimed: _ClaimContext,
        evaluation: CompletionEvaluation,
        previous_evidence: CompletionEvidence | None,
    ) -> WorkerRunOutcome | None:
        if evaluation.decision is CompletionDecision.INPUT_REQUIRED:
            await self._transition(claimed, JobEvent.INPUT_BECAME_REQUIRED)
            return WorkerRunOutcome.PAUSED
        if evaluation.decision is CompletionDecision.VISIBLE_ERROR:
            await self._transition(claimed, JobEvent.FAILURE_CONFIRMED)
            return WorkerRunOutcome.FAILED
        state: JobState = claimed.record.lifecycle.state
        if evaluation.decision is CompletionDecision.STABILIZING and state is JobState.GENERATING:
            await self._transition(claimed, JobEvent.GENERATION_STOPPED)
        elif evaluation.decision is CompletionDecision.GENERATING and state is JobState.STABILIZING:
            await self._transition(claimed, JobEvent.RESPONSE_CHANGED)
        elif self._response_changed_while_stabilizing(
            state,
            evaluation,
            previous_evidence,
        ):
            await self._transition(claimed, JobEvent.RESPONSE_CHANGED)
            await self._transition(claimed, JobEvent.GENERATION_STOPPED)
        return None

    @staticmethod
    def _response_changed_while_stabilizing(
        state: JobState,
        evaluation: CompletionEvaluation,
        previous_evidence: CompletionEvidence | None,
    ) -> bool:
        evidence: CompletionEvidence | None = evaluation.evidence
        return (
            evaluation.decision is CompletionDecision.STABILIZING
            and state is JobState.STABILIZING
            and previous_evidence is not None
            and evidence is not None
            and previous_evidence.fingerprint != evidence.fingerprint
        )

    async def _cancel(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        resume_state: JobState | None = claimed.record.lifecycle.resume_state
        if resume_state in {JobState.SUBMITTING, JobState.SUBMISSION_UNCERTAIN}:
            return await self._reconcile_cancellation(claimed, heartbeat)
        try:
            await self._await_gateway_operation_with_heartbeat(
                self._require_session(claimed).request_cancellation(),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - cancellation remains durably pending.
            return _ClaimRunResult(WorkerRunOutcome.CONTINUING)
        await self._transition(claimed, JobEvent.CANCELLATION_CONFIRMED)
        return _ClaimRunResult(WorkerRunOutcome.CANCELLED)

    async def _reconcile_cancellation(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> _ClaimRunResult:
        try:
            result: ReconciliationResult = await self._await_gateway_operation_with_heartbeat(
                self._require_session(claimed).reconcile_prompt(
                    claimed.record.command.prompt,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - reconciliation ambiguity remains durable.
            return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
        action: _CancellationReconciliationAction = self._classify_cancellation_reconciliation(result)
        if action is _CancellationReconciliationAction.COMPLETE:
            observation: GatewayObservation | None = result.observation
            if observation is None:
                return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
            return await self._complete(
                claimed,
                observation,
                event=JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
            )
        event: JobEvent = reconciliation_event(result.outcome)
        await self._transition(claimed, event)
        if action is _CancellationReconciliationAction.CANCEL:
            return _ClaimRunResult(WorkerRunOutcome.CANCELLED)
        if action is _CancellationReconciliationAction.REMAIN_UNCERTAIN:
            return _ClaimRunResult(WorkerRunOutcome.UNCERTAIN)
        try:
            await self._await_gateway_operation_with_heartbeat(
                self._require_session(claimed).request_cancellation(),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - cancellation remains durably pending.
            return _ClaimRunResult(WorkerRunOutcome.CONTINUING)
        await self._transition(claimed, JobEvent.CANCELLATION_CONFIRMED)
        return _ClaimRunResult(WorkerRunOutcome.CANCELLED)

    @staticmethod
    def _classify_cancellation_reconciliation(
        result: ReconciliationResult,
    ) -> _CancellationReconciliationAction:
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_COMPLETE:
            return _CancellationReconciliationAction.COMPLETE
        if result.outcome is ReconciliationOutcome.PROMPT_NOT_FOUND:
            return _CancellationReconciliationAction.CANCEL
        if result.outcome is ReconciliationOutcome.INCONCLUSIVE:
            return _CancellationReconciliationAction.REMAIN_UNCERTAIN
        return _CancellationReconciliationAction.STOP_GENERATION

    async def _complete(
        self,
        claimed: _ClaimContext,
        observation: GatewayObservation,
        *,
        event: JobEvent,
    ) -> _ClaimRunResult:
        response: str | None = observation.response
        fingerprint: str | None = observation.completion.response_fingerprint
        if response is None or fingerprint is None:
            return _ClaimRunResult(WorkerRunOutcome.CONTINUING)
        _ = await self._store.complete_job(
            claimed.record.snapshot.id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=claimed.record.version,
            event=event,
            response=response,
            response_fingerprint=fingerprint,
            at=self._clock.now(),
        )
        return _ClaimRunResult(
            WorkerRunOutcome.COMPLETED,
            lease_released=True,
        )

    async def _enforce_deadlines(
        self,
        claimed: _ClaimContext,
    ) -> WorkerRunOutcome | None:
        now: datetime = self._clock.now()
        if now >= claimed.record.snapshot.expires_at:
            await self._transition(claimed, JobEvent.JOB_EXPIRED)
            return WorkerRunOutcome.FAILED
        started_at: datetime | None = claimed.record.lifecycle.generation_started_at
        if started_at is not None and now - started_at >= self._generation_timeout:
            await self._transition(claimed, JobEvent.GENERATION_TIMED_OUT)
            return WorkerRunOutcome.FAILED
        return None

    async def _transition(
        self,
        claimed: _ClaimContext,
        event: JobEvent,
    ) -> None:
        at: datetime = self._clock.now()
        snapshot: JobSnapshot = await self._store.transition_job(
            claimed.record.snapshot.id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=claimed.record.version,
            event=event,
            at=at,
        )
        updated_lifecycle: JobLifecycle = transition(
            claimed.record.lifecycle,
            event,
            at=at,
        )
        claimed.record = claimed.record.model_copy(
            update={
                "snapshot": snapshot,
                "lifecycle": updated_lifecycle,
                "version": claimed.record.version + 1,
            },
        )

    async def _renew_lease(
        self,
        lease_id: LeaseId,
        execution_id: ExecutionId,
    ) -> None:
        while True:
            await self._clock.sleep(self._lease_renewal_interval)
            _ = await self._store.renew_lease(
                lease_id,
                execution_id=execution_id,
                at=self._clock.now(),
                lease_duration=self._lease_duration,
            )

    async def _handle_open_failure(
        self,
        claimed: _ClaimContext,
    ) -> WorkerRunOutcome:
        if claimed.record.lifecycle.state is JobState.LEASED:
            await self._transition(
                claimed,
                JobEvent.LEASE_LOST_BEFORE_SUBMISSION,
            )
            return WorkerRunOutcome.CONTINUING
        return self._fence_loss_outcome(claimed)

    @staticmethod
    def _fence_loss_outcome(claimed: _ClaimContext) -> WorkerRunOutcome:
        lifecycle: JobLifecycle = claimed.record.lifecycle
        state: JobState = lifecycle.state
        if state in {JobState.SUBMITTING, JobState.SUBMISSION_UNCERTAIN}:
            return WorkerRunOutcome.UNCERTAIN
        if state is JobState.CANCEL_REQUESTED and lifecycle.resume_state in {
            JobState.SUBMITTING,
            JobState.SUBMISSION_UNCERTAIN,
        }:
            return WorkerRunOutcome.UNCERTAIN
        return WorkerRunOutcome.CONTINUING

    async def _await_gateway_operation_with_heartbeat(
        self,
        operation: Awaitable[_GatewayResult],
        heartbeat: asyncio.Task[None],
        *,
        returns_session: bool = False,
    ) -> _GatewayResult:
        operation_task: asyncio.Future[_GatewayResult] = asyncio.ensure_future(operation)
        try:
            done: set[asyncio.Task[_GatewayResult] | asyncio.Task[None]]
            done, _ = await asyncio.wait(
                {operation_task, heartbeat},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError as cancellation:
            drain_result: _CancellationDrainResult = (
                await self._cancel_and_drain_gateway_operation(operation_task)
            )
            if drain_result is _CancellationDrainResult.STILL_RUNNING:
                raise _GatewayOperationStillRunningError(
                    cast("asyncio.Future[object]", operation_task),
                    returns_session=returns_session,
                ) from cancellation
            raise
        if heartbeat in done:
            heartbeat_failure: BaseException | None = heartbeat.exception()
            drain_result = await self._cancel_and_drain_gateway_operation(operation_task)
            if drain_result is _CancellationDrainResult.STILL_RUNNING:
                raise _GatewayOperationStillRunningAfterFenceLossError(
                    cast("asyncio.Future[object]", operation_task),
                    returns_session=returns_session,
                ) from heartbeat_failure
            raise _LeaseRenewalFailedError from heartbeat_failure
        try:
            result: _GatewayResult = await operation_task
            await asyncio.sleep(0)
        except asyncio.CancelledError as cancellation:
            drain_result = await self._cancel_and_drain_gateway_operation(operation_task)
            if drain_result is _CancellationDrainResult.STILL_RUNNING:
                raise _GatewayOperationStillRunningError(
                    cast("asyncio.Future[object]", operation_task),
                    returns_session=returns_session,
                ) from cancellation
            raise
        if heartbeat.done():
            post_operation_failure: BaseException | None = heartbeat.exception()
            raise _LeaseRenewalFailedError from post_operation_failure
        return result

    async def _cancel_and_drain_gateway_operation(
        self,
        operation_task: asyncio.Future[_GatewayResult],
    ) -> _CancellationDrainResult:
        if not operation_task.done():
            _ = operation_task.cancel()
        for _ in range(_GATEWAY_CANCELLATION_HANDOFFS):
            if operation_task.done():
                self._consume_gateway_operation_result(operation_task)
                return _CancellationDrainResult.DRAINED
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                continue
        if operation_task.done():
            self._consume_gateway_operation_result(operation_task)
            return _CancellationDrainResult.DRAINED
        return _CancellationDrainResult.STILL_RUNNING

    @staticmethod
    def _require_session(claimed: _ClaimContext) -> ConversationSession:
        session: ConversationSession | None = claimed.session
        if session is None:
            raise RuntimeError("the claimed conversation has no open session")
        return session

    @staticmethod
    def _consume_gateway_operation_result(
        operation_task: asyncio.Future[_GatewayResult],
    ) -> None:
        try:
            _ = operation_task.result()
        except BaseException:  # noqa: BLE001 - task ownership consumes all outcomes.
            return

    @staticmethod
    async def _stop_heartbeat(heartbeat: asyncio.Task[None]) -> None:
        if not heartbeat.done():
            _ = heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            return
        _ = heartbeat.exception()
