"""Module containing prompt job state and transition rules for the chatgpt_ui_mcp package."""

from __future__ import annotations

from datetime import datetime
from datetime import timedelta
from enum import Enum
from typing import ClassVar

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import field_validator
from pydantic import model_validator

from chatgpt_ui_mcp.orchestration.exceptions import InvalidCompletionObservationError
from chatgpt_ui_mcp.orchestration.exceptions import InvalidTransitionError
from chatgpt_ui_mcp.orchestration.exceptions import TerminalJobTransitionError


class JobState(str, Enum):
    """Durable lifecycle state of a prompt job."""

    QUEUED = "QUEUED"
    LEASED = "LEASED"
    SUBMITTING = "SUBMITTING"
    SUBMISSION_UNCERTAIN = "SUBMISSION_UNCERTAIN"
    GENERATING = "GENERATING"
    STABILIZING = "STABILIZING"
    INPUT_REQUIRED = "INPUT_REQUIRED"
    LOGIN_REQUIRED = "LOGIN_REQUIRED"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"

    @property
    def is_terminal(self) -> bool:
        """Return whether the state forbids further transitions."""
        return self in _TERMINAL_STATES


class JobEvent(str, Enum):
    """Authoritative event that can advance a prompt job."""

    LEASE_ACQUIRED = "LEASE_ACQUIRED"
    SUBMISSION_STARTED = "SUBMISSION_STARTED"
    SUBMISSION_CONFIRMED = "SUBMISSION_CONFIRMED"
    SUBMISSION_BECAME_UNCERTAIN = "SUBMISSION_BECAME_UNCERTAIN"
    GENERATION_OBSERVED = "GENERATION_OBSERVED"
    GENERATION_STOPPED = "GENERATION_STOPPED"
    RESPONSE_CHANGED = "RESPONSE_CHANGED"
    COMPLETION_CONFIRMED = "COMPLETION_CONFIRMED"
    INPUT_BECAME_REQUIRED = "INPUT_BECAME_REQUIRED"
    LOGIN_BECAME_REQUIRED = "LOGIN_BECAME_REQUIRED"
    BLOCKER_RESOLVED = "BLOCKER_RESOLVED"
    CANCELLATION_REQUESTED = "CANCELLATION_REQUESTED"
    CANCELLATION_CONFIRMED = "CANCELLATION_CONFIRMED"
    FAILURE_CONFIRMED = "FAILURE_CONFIRMED"
    GENERATION_TIMED_OUT = "GENERATION_TIMED_OUT"
    JOB_EXPIRED = "JOB_EXPIRED"
    LEASE_LOST_BEFORE_SUBMISSION = "LEASE_LOST_BEFORE_SUBMISSION"
    LEASE_LOST_DURING_SUBMISSION = "LEASE_LOST_DURING_SUBMISSION"
    LEASE_LOST_AFTER_SUBMISSION = "LEASE_LOST_AFTER_SUBMISSION"
    RECONCILED_PROMPT_FOUND_GENERATING = "RECONCILED_PROMPT_FOUND_GENERATING"
    RECONCILED_PROMPT_FOUND_COMPLETE = "RECONCILED_PROMPT_FOUND_COMPLETE"
    RECONCILED_PROMPT_NOT_FOUND = "RECONCILED_PROMPT_NOT_FOUND"
    RECONCILIATION_INCONCLUSIVE = "RECONCILIATION_INCONCLUSIVE"


class JobFailureCode(str, Enum):
    """Stable failure category produced by an orchestration transition."""

    GENERATION_TIMEOUT = "GENERATION_TIMEOUT"
    FAILURE_CONFIRMED = "FAILURE_CONFIRMED"


_PAUSED_STATES: frozenset[JobState] = frozenset({JobState.INPUT_REQUIRED, JobState.LOGIN_REQUIRED})
_PAUSED_SOURCE_STATES: frozenset[JobState] = frozenset(
    {
        JobState.LEASED,
        JobState.GENERATING,
        JobState.STABILIZING,
    }
)
_PRE_CONFIRMATION_PROVENANCE_STATES: frozenset[JobState] = frozenset(
    {
        JobState.LEASED,
        JobState.SUBMITTING,
        JobState.SUBMISSION_UNCERTAIN,
    }
)
_POST_CONFIRMATION_PROVENANCE_STATES: frozenset[JobState] = frozenset(
    {
        JobState.GENERATING,
        JobState.STABILIZING,
    }
)
_PRE_CONFIRMATION_STATES: frozenset[JobState] = frozenset(
    {
        JobState.QUEUED,
        JobState.LEASED,
        JobState.SUBMITTING,
        JobState.SUBMISSION_UNCERTAIN,
    }
)
_CANCELLATION_SOURCE_STATES: frozenset[JobState] = frozenset(
    {
        JobState.SUBMITTING,
        JobState.SUBMISSION_UNCERTAIN,
        JobState.GENERATING,
        JobState.STABILIZING,
    }
)


class JobTransition(BaseModel):
    """Immutable result of one authoritative state transition."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    previous_state: JobState
    event: JobEvent
    state: JobState
    failure_code: JobFailureCode | None = None


class JobLifecycle(BaseModel):
    """Immutable state needed to make a durable job transition."""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra="forbid", frozen=True, strict=True)

    state: JobState
    resume_state: JobState | None = None
    submission_confirmed: bool = False
    generation_started_at: datetime | None = None
    cancellation_requested_at: datetime | None = None
    failure_code: JobFailureCode | None = None

    @field_validator("generation_started_at", "cancellation_requested_at")
    @classmethod
    def _require_aware_timestamp(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() is None):
            raise ValueError("timestamps must be timezone-aware")
        return value

    @model_validator(mode="after")
    def _require_consistent_lifecycle(self) -> JobLifecycle:
        _require_paused_state_provenance(self)
        _require_submission_provenance(self)
        _require_resume_state_scope(self)
        _require_submission_confirmation(self)
        _require_cancellation_request_consistency(self)
        _require_terminal_consistency(self)
        _require_cancellation_resolution_consistency(self)
        _require_failure_consistency(self)
        return self


def _require_paused_state_provenance(lifecycle: JobLifecycle) -> None:
    if lifecycle.state in _PAUSED_STATES and lifecycle.resume_state is None:
        raise ValueError("paused states require resume_state")
    if lifecycle.state in _PAUSED_STATES and lifecycle.resume_state not in _PAUSED_SOURCE_STATES:
        raise ValueError("paused states require a resumable source")


def _require_submission_provenance(lifecycle: JobLifecycle) -> None:
    if lifecycle.resume_state in _PRE_CONFIRMATION_PROVENANCE_STATES and lifecycle.submission_confirmed:
        raise ValueError("pre-confirmation provenance cannot be confirmed")
    if lifecycle.resume_state in _POST_CONFIRMATION_PROVENANCE_STATES and not lifecycle.submission_confirmed:
        raise ValueError("post-confirmation provenance requires confirmed submission")
    if lifecycle.state in _PRE_CONFIRMATION_STATES and lifecycle.submission_confirmed:
        raise ValueError("pre-confirmation states cannot be confirmed")


def _require_resume_state_scope(lifecycle: JobLifecycle) -> None:
    if lifecycle.state not in _PAUSED_STATES | {JobState.CANCEL_REQUESTED} and lifecycle.resume_state is not None:
        raise ValueError("resume_state is only retained while paused or cancelling")


def _require_submission_confirmation(lifecycle: JobLifecycle) -> None:
    if lifecycle.submission_confirmed != (lifecycle.generation_started_at is not None):
        raise ValueError("confirmed submission requires exactly one generation timestamp")
    if lifecycle.state in _POST_CONFIRMATION_PROVENANCE_STATES and not lifecycle.submission_confirmed:
        raise ValueError("active generation requires confirmed submission")


def _require_cancellation_request_consistency(lifecycle: JobLifecycle) -> None:
    if lifecycle.state is JobState.CANCEL_REQUESTED and (
        lifecycle.cancellation_requested_at is None or lifecycle.resume_state not in _CANCELLATION_SOURCE_STATES
    ):
        raise ValueError("cancellation requires timestamp and source state")


def _require_cancellation_resolution_consistency(lifecycle: JobLifecycle) -> None:
    if (
        lifecycle.state is JobState.CANCEL_REQUESTED
        and lifecycle.resume_state in _POST_CONFIRMATION_PROVENANCE_STATES
        and not lifecycle.submission_confirmed
    ):
        raise ValueError("post-submission cancellation requires confirmed submission")
    if lifecycle.state is not JobState.CANCEL_REQUESTED and lifecycle.cancellation_requested_at is not None:
        raise ValueError("cancellation timestamp requires cancellation state")


def _require_terminal_consistency(lifecycle: JobLifecycle) -> None:
    if lifecycle.state is JobState.COMPLETED and not lifecycle.submission_confirmed:
        raise ValueError("completed jobs require confirmed submission")


def _require_failure_consistency(lifecycle: JobLifecycle) -> None:
    if (lifecycle.failure_code is not None) != (lifecycle.state is JobState.FAILED):
        raise ValueError("failure_code is required only for failed jobs")


_TERMINAL_STATES: frozenset[JobState] = frozenset(
    {
        JobState.COMPLETED,
        JobState.FAILED,
        JobState.CANCELLED,
        JobState.EXPIRED,
    },
)

_TRANSITIONS: dict[tuple[JobState, JobEvent], JobState] = {
    (JobState.QUEUED, JobEvent.LEASE_ACQUIRED): JobState.LEASED,
    (JobState.QUEUED, JobEvent.CANCELLATION_REQUESTED): JobState.CANCELLED,
    (JobState.QUEUED, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (JobState.LEASED, JobEvent.SUBMISSION_STARTED): JobState.SUBMITTING,
    (JobState.LEASED, JobEvent.CANCELLATION_REQUESTED): JobState.CANCELLED,
    (JobState.LEASED, JobEvent.LEASE_LOST_BEFORE_SUBMISSION): JobState.QUEUED,
    (JobState.LEASED, JobEvent.LOGIN_BECAME_REQUIRED): JobState.LOGIN_REQUIRED,
    (JobState.LEASED, JobEvent.INPUT_BECAME_REQUIRED): JobState.INPUT_REQUIRED,
    (JobState.LEASED, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (
        JobState.SUBMITTING,
        JobEvent.SUBMISSION_BECAME_UNCERTAIN,
    ): JobState.SUBMISSION_UNCERTAIN,
    (
        JobState.SUBMITTING,
        JobEvent.LEASE_LOST_DURING_SUBMISSION,
    ): JobState.SUBMISSION_UNCERTAIN,
    (JobState.SUBMITTING, JobEvent.GENERATION_OBSERVED): JobState.GENERATING,
    (JobState.SUBMITTING, JobEvent.SUBMISSION_CONFIRMED): JobState.GENERATING,
    (
        JobState.SUBMITTING,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCEL_REQUESTED,
    (JobState.SUBMITTING, JobEvent.FAILURE_CONFIRMED): JobState.FAILED,
    (JobState.SUBMITTING, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (
        JobState.SUBMISSION_UNCERTAIN,
        JobEvent.RECONCILED_PROMPT_FOUND_GENERATING,
    ): JobState.GENERATING,
    (
        JobState.SUBMISSION_UNCERTAIN,
        JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
    ): JobState.COMPLETED,
    (
        JobState.SUBMISSION_UNCERTAIN,
        JobEvent.RECONCILED_PROMPT_NOT_FOUND,
    ): JobState.QUEUED,
    (
        JobState.SUBMISSION_UNCERTAIN,
        JobEvent.RECONCILIATION_INCONCLUSIVE,
    ): JobState.SUBMISSION_UNCERTAIN,
    (
        JobState.SUBMISSION_UNCERTAIN,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCEL_REQUESTED,
    (JobState.SUBMISSION_UNCERTAIN, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (JobState.GENERATING, JobEvent.GENERATION_STOPPED): JobState.STABILIZING,
    (
        JobState.GENERATING,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCEL_REQUESTED,
    (
        JobState.GENERATING,
        JobEvent.LEASE_LOST_AFTER_SUBMISSION,
    ): JobState.GENERATING,
    (JobState.GENERATING, JobEvent.GENERATION_TIMED_OUT): JobState.FAILED,
    (JobState.GENERATING, JobEvent.FAILURE_CONFIRMED): JobState.FAILED,
    (JobState.GENERATING, JobEvent.INPUT_BECAME_REQUIRED): JobState.INPUT_REQUIRED,
    (JobState.GENERATING, JobEvent.LOGIN_BECAME_REQUIRED): JobState.LOGIN_REQUIRED,
    (JobState.GENERATING, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (JobState.STABILIZING, JobEvent.RESPONSE_CHANGED): JobState.GENERATING,
    (JobState.STABILIZING, JobEvent.COMPLETION_CONFIRMED): JobState.COMPLETED,
    (
        JobState.STABILIZING,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCEL_REQUESTED,
    (
        JobState.STABILIZING,
        JobEvent.LEASE_LOST_AFTER_SUBMISSION,
    ): JobState.STABILIZING,
    (JobState.STABILIZING, JobEvent.GENERATION_TIMED_OUT): JobState.FAILED,
    (JobState.STABILIZING, JobEvent.FAILURE_CONFIRMED): JobState.FAILED,
    (
        JobState.STABILIZING,
        JobEvent.INPUT_BECAME_REQUIRED,
    ): JobState.INPUT_REQUIRED,
    (
        JobState.STABILIZING,
        JobEvent.LOGIN_BECAME_REQUIRED,
    ): JobState.LOGIN_REQUIRED,
    (JobState.STABILIZING, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (JobState.INPUT_REQUIRED, JobEvent.BLOCKER_RESOLVED): JobState.QUEUED,
    (
        JobState.INPUT_REQUIRED,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCELLED,
    (JobState.INPUT_REQUIRED, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (JobState.LOGIN_REQUIRED, JobEvent.BLOCKER_RESOLVED): JobState.QUEUED,
    (
        JobState.LOGIN_REQUIRED,
        JobEvent.CANCELLATION_REQUESTED,
    ): JobState.CANCELLED,
    (JobState.LOGIN_REQUIRED, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.COMPLETION_CONFIRMED,
    ): JobState.COMPLETED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
    ): JobState.COMPLETED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.RECONCILED_PROMPT_FOUND_GENERATING,
    ): JobState.CANCEL_REQUESTED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.RECONCILIATION_INCONCLUSIVE,
    ): JobState.CANCEL_REQUESTED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.RECONCILED_PROMPT_NOT_FOUND,
    ): JobState.CANCELLED,
    (
        JobState.CANCEL_REQUESTED,
        JobEvent.CANCELLATION_CONFIRMED,
    ): JobState.CANCELLED,
    (JobState.CANCEL_REQUESTED, JobEvent.JOB_EXPIRED): JobState.EXPIRED,
}


def _transition_job(state: JobState, event: JobEvent) -> JobTransition:
    """Apply one event or raise a specific invalid-transition exception."""
    if state.is_terminal:
        raise TerminalJobTransitionError(state, event)
    try:
        next_state: JobState = _TRANSITIONS[(state, event)]
    except KeyError as error:
        raise InvalidTransitionError(state, event) from error

    failure_code: JobFailureCode | None = None
    if event is JobEvent.GENERATION_TIMED_OUT:
        failure_code = JobFailureCode.GENERATION_TIMEOUT
    elif event is JobEvent.FAILURE_CONFIRMED:
        failure_code = JobFailureCode.FAILURE_CONFIRMED
    return JobTransition(
        previous_state=state,
        event=event,
        state=next_state,
        failure_code=failure_code,
    )


def transition(
    lifecycle: JobLifecycle,
    event: JobEvent,
    *,
    at: datetime,
) -> JobLifecycle:
    """Apply an authoritative event to immutable durable lifecycle data."""
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("at must be timezone-aware")
    terminal_result: JobLifecycle | None = _terminal_transition(lifecycle, event)
    if terminal_result is not None:
        return terminal_result

    state: JobState = lifecycle.state
    if event in {JobEvent.INPUT_BECAME_REQUIRED, JobEvent.LOGIN_BECAME_REQUIRED}:
        return _pause(lifecycle, event)
    if event is JobEvent.BLOCKER_RESOLVED:
        return _resume(lifecycle, event)
    if event is JobEvent.CANCELLATION_REQUESTED and state in {JobState.INPUT_REQUIRED, JobState.LOGIN_REQUIRED}:
        return _cancel_paused(lifecycle, at)
    if state is JobState.CANCEL_REQUESTED:
        return _cancel_requested_transition(lifecycle, event, at)

    result: JobTransition = _transition_job(state, event)
    return _replace(lifecycle, _lifecycle_updates(lifecycle, event, result, at))


def _terminal_transition(lifecycle: JobLifecycle, event: JobEvent) -> JobLifecycle | None:
    if not lifecycle.state.is_terminal:
        return None
    if event is JobEvent.CANCELLATION_REQUESTED:
        return lifecycle
    raise TerminalJobTransitionError(lifecycle.state, event)


def _pause(lifecycle: JobLifecycle, event: JobEvent) -> JobLifecycle:
    if lifecycle.state not in {JobState.LEASED, JobState.GENERATING, JobState.STABILIZING}:
        raise InvalidTransitionError(lifecycle.state, event)
    paused: JobState = JobState.INPUT_REQUIRED if event is JobEvent.INPUT_BECAME_REQUIRED else JobState.LOGIN_REQUIRED
    return _replace(lifecycle, {"state": paused, "resume_state": lifecycle.state})


def _resume(lifecycle: JobLifecycle, event: JobEvent) -> JobLifecycle:
    if lifecycle.state not in {JobState.INPUT_REQUIRED, JobState.LOGIN_REQUIRED}:
        raise InvalidTransitionError(lifecycle.state, event)
    resumed: JobState = JobState.GENERATING if lifecycle.submission_confirmed else JobState.QUEUED
    return _replace(lifecycle, {"state": resumed, "resume_state": None})


def _cancel_paused(lifecycle: JobLifecycle, at: datetime) -> JobLifecycle:
    source: JobState | None = lifecycle.resume_state
    if lifecycle.submission_confirmed or source is JobState.SUBMISSION_UNCERTAIN:
        return _replace(
            lifecycle, {"state": JobState.CANCEL_REQUESTED, "resume_state": source, "cancellation_requested_at": at}
        )
    return _replace(lifecycle, {"state": JobState.CANCELLED, "resume_state": None})


def _cancel_requested_transition(lifecycle: JobLifecycle, event: JobEvent, at: datetime) -> JobLifecycle:
    reconciliation_events: set[JobEvent] = {
        JobEvent.RECONCILED_PROMPT_FOUND_GENERATING,
        JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
        JobEvent.RECONCILED_PROMPT_NOT_FOUND,
        JobEvent.RECONCILIATION_INCONCLUSIVE,
    }
    if event in reconciliation_events and lifecycle.resume_state not in {
        JobState.SUBMITTING,
        JobState.SUBMISSION_UNCERTAIN,
    }:
        raise InvalidTransitionError(lifecycle.state, event)
    if event is JobEvent.CANCELLATION_CONFIRMED and lifecycle.resume_state not in {
        JobState.GENERATING,
        JobState.STABILIZING,
    }:
        raise InvalidTransitionError(lifecycle.state, event)
    if event is JobEvent.COMPLETION_CONFIRMED and lifecycle.resume_state not in {
        JobState.GENERATING,
        JobState.STABILIZING,
    }:
        raise InvalidTransitionError(lifecycle.state, event)
    result: JobTransition = _transition_job(lifecycle.state, event)
    updates: dict[str, object] = _lifecycle_updates(lifecycle, event, result, at)
    if event is JobEvent.RECONCILED_PROMPT_FOUND_GENERATING:
        updates["resume_state"] = JobState.GENERATING
    if result.state in {JobState.CANCELLED, JobState.COMPLETED, JobState.EXPIRED}:
        updates.update(resume_state=None, cancellation_requested_at=None)
    return _replace(lifecycle, updates)


def _replace(lifecycle: JobLifecycle, updates: dict[str, object]) -> JobLifecycle:
    values: dict[str, object] = lifecycle.model_dump()
    values.update(updates)
    return JobLifecycle.model_validate(values)


def _lifecycle_updates(
    lifecycle: JobLifecycle, event: JobEvent, result: JobTransition, at: datetime
) -> dict[str, object]:
    updates: dict[str, object] = {"state": result.state}
    if event in {
        JobEvent.GENERATION_OBSERVED,
        JobEvent.SUBMISSION_CONFIRMED,
        JobEvent.RECONCILED_PROMPT_FOUND_GENERATING,
        JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
    }:
        updates.update(submission_confirmed=True, generation_started_at=lifecycle.generation_started_at or at)
    elif event is JobEvent.CANCELLATION_REQUESTED and result.state is JobState.CANCEL_REQUESTED:
        updates.update(cancellation_requested_at=at, resume_state=lifecycle.state)
    if result.failure_code is not None:
        updates["failure_code"] = result.failure_code
    if result.state.is_terminal:
        updates.update(resume_state=None, cancellation_requested_at=None)
    return updates


class CompletionObservation(BaseModel):
    """Validated visible evidence used to decide response completion."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    observed_at: datetime
    expected_assistant_turn_exists: bool
    generation_active: bool
    visible_error: bool
    input_required: bool
    matches_expected_user_turn: bool
    response_fingerprint: str | None

    @field_validator("response_fingerprint")
    @classmethod
    def _reject_blank_fingerprint(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("response_fingerprint cannot be blank")
        return value

    @field_validator("observed_at")
    @classmethod
    def _require_aware_observed_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("observed_at must be timezone-aware")
        return value


class CompletionEvidence(BaseModel):
    """Immutable stabilization evidence carried between observations."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    fingerprint: str
    first_observed_at: datetime
    observations: int

    @field_validator("observations")
    @classmethod
    def _require_positive_observations(cls, value: int) -> int:
        if value < 1:
            raise ValueError("observations must be positive")
        return value

    @field_validator("first_observed_at")
    @classmethod
    def _require_aware_first_observed_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("first_observed_at must be timezone-aware")
        return value


class CompletionDecision(str, Enum):
    """Result of evaluating one visible response observation."""

    GENERATING = "GENERATING"
    STABILIZING = "STABILIZING"
    COMPLETE = "COMPLETE"
    INPUT_REQUIRED = "INPUT_REQUIRED"
    VISIBLE_ERROR = "VISIBLE_ERROR"


class CompletionEvaluation(BaseModel):
    """Immutable completion decision and evidence for the next observation."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    decision: CompletionDecision
    evidence: CompletionEvidence | None = None


def evaluate_completion(
    previous: CompletionEvidence | None,
    observation: CompletionObservation,
    stabilization_interval: timedelta,
) -> CompletionEvaluation:
    """Evaluate visible evidence without reading or mutating external state."""
    if stabilization_interval < timedelta(0):
        raise InvalidCompletionObservationError(
            "stabilization_interval cannot be negative",
        )
    if observation.visible_error:
        return CompletionEvaluation(decision=CompletionDecision.VISIBLE_ERROR)
    if observation.input_required:
        return CompletionEvaluation(decision=CompletionDecision.INPUT_REQUIRED)
    if (
        observation.generation_active
        or not observation.expected_assistant_turn_exists
        or not observation.matches_expected_user_turn
        or observation.response_fingerprint is None
    ):
        return CompletionEvaluation(decision=CompletionDecision.GENERATING)

    if (
        previous is None
        or previous.fingerprint != observation.response_fingerprint
        or observation.observed_at < previous.first_observed_at
    ):
        initial_evidence: CompletionEvidence = CompletionEvidence(
            fingerprint=observation.response_fingerprint,
            first_observed_at=observation.observed_at,
            observations=1,
        )
        return CompletionEvaluation(
            decision=CompletionDecision.STABILIZING,
            evidence=initial_evidence,
        )

    updated_evidence: CompletionEvidence = CompletionEvidence(
        fingerprint=previous.fingerprint,
        first_observed_at=previous.first_observed_at,
        observations=previous.observations + 1,
    )
    stable_for: timedelta = observation.observed_at - previous.first_observed_at
    if updated_evidence.observations >= 2 and stable_for >= stabilization_interval:
        return CompletionEvaluation(
            decision=CompletionDecision.COMPLETE,
            evidence=updated_evidence,
        )
    return CompletionEvaluation(
        decision=CompletionDecision.STABILIZING,
        evidence=updated_evidence,
    )


class ReconciliationOutcome(str, Enum):
    """Typed outcome of inspecting an uncertain prompt submission."""

    PROMPT_FOUND_GENERATING = "PROMPT_FOUND_GENERATING"
    PROMPT_FOUND_COMPLETE = "PROMPT_FOUND_COMPLETE"
    PROMPT_NOT_FOUND = "PROMPT_NOT_FOUND"
    INCONCLUSIVE = "INCONCLUSIVE"


def reconciliation_event(outcome: ReconciliationOutcome) -> JobEvent:
    """Map gateway reconciliation evidence to an authoritative job event."""
    return {
        ReconciliationOutcome.PROMPT_FOUND_GENERATING: (JobEvent.RECONCILED_PROMPT_FOUND_GENERATING),
        ReconciliationOutcome.PROMPT_FOUND_COMPLETE: (JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE),
        ReconciliationOutcome.PROMPT_NOT_FOUND: (JobEvent.RECONCILED_PROMPT_NOT_FOUND),
        ReconciliationOutcome.INCONCLUSIVE: JobEvent.RECONCILIATION_INCONCLUSIVE,
    }[outcome]
