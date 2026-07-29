"""Module containing prompt-job execution for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import TypeVar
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
    from chatgpt_ui_mcp.application.ports import IdentifierFactory
    from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
    from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
    from chatgpt_ui_mcp.orchestration.identifiers import JobId
    from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
    from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle


class _WorkerStore(Protocol):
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


class _LeaseRenewalFailedError(Exception):
    """Signal that a worker lost its durable execution fence."""


class WorkerRunOutcome(str, Enum):
    """Outcome of attempting to run one eligible durable job."""

    IDLE = "IDLE"
    COMPLETED = "COMPLETED"
    PAUSED = "PAUSED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"
    UNCERTAIN = "UNCERTAIN"
    CONTINUING = "CONTINUING"


@dataclass
class _ClaimContext:
    record: JobRecord
    lease: JobLease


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

    async def stop_claiming(self) -> None:
        """Permanently stop new claims after any in-progress claim linearizes."""
        async with self._claim_lock:
            self._claiming_stopped = True

    async def run_once(self) -> WorkerRunOutcome:
        """Claim at most one job and advance it until yielding or terminal."""
        claim_at: datetime = self._clock.now()
        _ = await self._store.expire_due_jobs(at=claim_at)
        async with self._claim_lock:
            if self._claiming_stopped:
                return WorkerRunOutcome.IDLE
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
            return WorkerRunOutcome.IDLE
        context: _ClaimContext = _ClaimContext(record=claimed.record, lease=claimed.lease)

        opened: bool = False
        lease_released: bool = False
        heartbeat: asyncio.Task[None] = asyncio.create_task(
            self._renew_lease(lease_id, execution_id),
            name=f"prompt-job-lease-{lease_id}",
        )
        try:
            try:
                await self._gateway_call(
                    self._gateway.open_conversation(
                        claimed.record.snapshot.conversation_id,
                    ),
                    heartbeat,
                )
                opened = True
            except _LeaseRenewalFailedError:
                return self._fence_loss_outcome(context)
            except Exception:  # noqa: BLE001 - the gateway exception contract is open.
                try:
                    return await self._handle_open_failure(context)
                except (LeaseNotFoundError, LeaseOwnershipError):
                    return self._fence_loss_outcome(context)

            try:
                outcome, lease_released = await self._run_claimed(
                    context,
                    heartbeat,
                )
                return outcome
            except _LeaseRenewalFailedError:
                return self._fence_loss_outcome(context)
            except (LeaseNotFoundError, LeaseOwnershipError):
                return self._fence_loss_outcome(context)
        finally:
            await self._stop_heartbeat(heartbeat)
            if opened:
                with suppress(Exception):
                    await self._gateway.close_conversation(
                        claimed.record.snapshot.conversation_id,
                    )
            if not lease_released:
                with suppress(LeaseNotFoundError, LeaseOwnershipError):
                    await self._store.release_lease(
                        lease_id,
                        execution_id=execution_id,
                        at=self._clock.now(),
                    )

    async def _run_claimed(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> tuple[WorkerRunOutcome, bool]:
        state: JobState = claimed.record.lifecycle.state
        if self._clock.now() >= claimed.record.snapshot.expires_at:
            await self._transition(claimed, JobEvent.JOB_EXPIRED)
            return WorkerRunOutcome.FAILED, False
        if state is JobState.LEASED:
            return await self._submit(claimed, heartbeat)
        if state is JobState.SUBMISSION_UNCERTAIN:
            return await self._reconcile(claimed, heartbeat)
        if state in {JobState.GENERATING, JobState.STABILIZING}:
            return await self._observe(claimed, heartbeat)
        if state is JobState.CANCEL_REQUESTED:
            return await self._cancel(claimed, heartbeat)
        return WorkerRunOutcome.PAUSED, False

    async def _submit(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> tuple[WorkerRunOutcome, bool]:
        await self._transition(claimed, JobEvent.SUBMISSION_STARTED)
        conversation_id: ConversationId = claimed.record.snapshot.conversation_id
        try:
            outcome: GatewaySubmissionOutcome = await self._gateway_call(
                self._gateway.submit_prompt(
                    conversation_id,
                    claimed.record.command.prompt,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - any post-action failure is uncertain.
            await self._transition(
                claimed,
                JobEvent.SUBMISSION_BECAME_UNCERTAIN,
            )
            return WorkerRunOutcome.UNCERTAIN, False
        if outcome is GatewaySubmissionOutcome.UNCERTAIN:
            await self._transition(
                claimed,
                JobEvent.SUBMISSION_BECAME_UNCERTAIN,
            )
            return WorkerRunOutcome.UNCERTAIN, False
        await self._transition(claimed, JobEvent.SUBMISSION_CONFIRMED)
        return await self._observe(claimed, heartbeat)

    async def _reconcile(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> tuple[WorkerRunOutcome, bool]:
        try:
            result: ReconciliationResult = await self._gateway_call(
                self._gateway.reconcile_prompt(
                    claimed.record.snapshot.conversation_id,
                    claimed.record.command.prompt,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - reconciliation must remain retryable.
            return WorkerRunOutcome.UNCERTAIN, False
        event: JobEvent = reconciliation_event(result.outcome)
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_COMPLETE:
            observation: GatewayObservation | None = result.observation
            if observation is None:
                return WorkerRunOutcome.UNCERTAIN, False
            return await self._complete(
                claimed,
                observation,
                event=JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
            )
        await self._transition(claimed, event)
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_GENERATING:
            return await self._observe(claimed, heartbeat)
        if result.outcome is ReconciliationOutcome.PROMPT_NOT_FOUND:
            return WorkerRunOutcome.CONTINUING, False
        return WorkerRunOutcome.UNCERTAIN, False

    async def _observe(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> tuple[WorkerRunOutcome, bool]:
        evidence: CompletionEvidence | None = None
        while True:
            deadline_outcome: WorkerRunOutcome | None = await self._enforce_deadlines(claimed)
            if deadline_outcome is not None:
                return deadline_outcome, False
            try:
                observation: GatewayObservation = await self._gateway_call(
                    self._gateway.observe_response(
                        claimed.record.snapshot.conversation_id,
                    ),
                    heartbeat,
                )
            except _LeaseRenewalFailedError:
                raise
            except Exception:  # noqa: BLE001 - observation disconnect preserves state.
                return WorkerRunOutcome.CONTINUING, False
            previous_evidence: CompletionEvidence | None = evidence
            evaluation: CompletionEvaluation = evaluate_completion(
                evidence,
                observation.completion,
                self._stabilization_interval,
            )
            evidence = evaluation.evidence
            if evaluation.decision is CompletionDecision.COMPLETE:
                return await self._complete(
                    claimed,
                    observation,
                    event=JobEvent.COMPLETION_CONFIRMED,
                )
            policy_outcome: WorkerRunOutcome | None = await self._apply_completion_policy(
                claimed,
                evaluation,
                previous_evidence,
            )
            if policy_outcome is not None:
                return policy_outcome, False
            await self._clock.sleep(self._stabilization_interval)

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
    ) -> tuple[WorkerRunOutcome, bool]:
        resume_state: JobState | None = claimed.record.lifecycle.resume_state
        if resume_state in {JobState.SUBMITTING, JobState.SUBMISSION_UNCERTAIN}:
            return await self._reconcile_cancellation(claimed, heartbeat)
        try:
            await self._gateway_call(
                self._gateway.stop_generation(
                    claimed.record.snapshot.conversation_id,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - cancellation remains durably pending.
            return WorkerRunOutcome.CONTINUING, False
        await self._transition(claimed, JobEvent.CANCELLATION_CONFIRMED)
        return WorkerRunOutcome.CANCELLED, False

    async def _reconcile_cancellation(
        self,
        claimed: _ClaimContext,
        heartbeat: asyncio.Task[None],
    ) -> tuple[WorkerRunOutcome, bool]:
        try:
            result: ReconciliationResult = await self._gateway_call(
                self._gateway.reconcile_prompt(
                    claimed.record.snapshot.conversation_id,
                    claimed.record.command.prompt,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - reconciliation ambiguity remains durable.
            return WorkerRunOutcome.UNCERTAIN, False
        if result.outcome is ReconciliationOutcome.PROMPT_FOUND_COMPLETE:
            observation: GatewayObservation | None = result.observation
            if observation is None:
                return WorkerRunOutcome.UNCERTAIN, False
            return await self._complete(
                claimed,
                observation,
                event=JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
            )
        event: JobEvent = reconciliation_event(result.outcome)
        await self._transition(claimed, event)
        if result.outcome is ReconciliationOutcome.PROMPT_NOT_FOUND:
            return WorkerRunOutcome.CANCELLED, False
        if result.outcome is ReconciliationOutcome.INCONCLUSIVE:
            return WorkerRunOutcome.UNCERTAIN, False
        try:
            await self._gateway_call(
                self._gateway.stop_generation(
                    claimed.record.snapshot.conversation_id,
                ),
                heartbeat,
            )
        except _LeaseRenewalFailedError:
            raise
        except Exception:  # noqa: BLE001 - cancellation remains durably pending.
            return WorkerRunOutcome.CONTINUING, False
        await self._transition(claimed, JobEvent.CANCELLATION_CONFIRMED)
        return WorkerRunOutcome.CANCELLED, False

    async def _complete(
        self,
        claimed: _ClaimContext,
        observation: GatewayObservation,
        *,
        event: JobEvent,
    ) -> tuple[WorkerRunOutcome, bool]:
        response: str | None = observation.response
        fingerprint: str | None = observation.completion.response_fingerprint
        if response is None or fingerprint is None:
            return WorkerRunOutcome.CONTINUING, False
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
        return WorkerRunOutcome.COMPLETED, True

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

    async def _gateway_call(
        self,
        operation: Awaitable[_GatewayResult],
        heartbeat: asyncio.Task[None],
    ) -> _GatewayResult:
        operation_task: asyncio.Future[_GatewayResult] = asyncio.ensure_future(operation)
        done, _ = await asyncio.wait(
            {operation_task, heartbeat},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if heartbeat in done:
            _ = operation_task.cancel()
            with suppress(asyncio.CancelledError):
                await operation_task
            heartbeat_failure: BaseException | None = heartbeat.exception()
            raise _LeaseRenewalFailedError from heartbeat_failure
        result: _GatewayResult = await operation_task
        await asyncio.sleep(0)
        if heartbeat.done():
            post_operation_failure: BaseException | None = heartbeat.exception()
            raise _LeaseRenewalFailedError from post_operation_failure
        return result

    @staticmethod
    async def _stop_heartbeat(heartbeat: asyncio.Task[None]) -> None:
        if not heartbeat.done():
            _ = heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            return
        _ = heartbeat.exception()
