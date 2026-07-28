"""Contract tests for prompt-job lifecycle rules."""

# pyright: reportPrivateUsage=false

from datetime import datetime
from datetime import timezone

import pytest
from pydantic import ValidationError

from chatgpt_ui_mcp.orchestration import InvalidTransitionError
from chatgpt_ui_mcp.orchestration import JobEvent
from chatgpt_ui_mcp.orchestration import JobFailureCode
from chatgpt_ui_mcp.orchestration import JobLifecycle
from chatgpt_ui_mcp.orchestration import JobState
from chatgpt_ui_mcp.orchestration import TerminalJobTransitionError
from chatgpt_ui_mcp.orchestration import transition
from chatgpt_ui_mcp.orchestration.jobs import _cancel_paused
from chatgpt_ui_mcp.orchestration.jobs import _cancel_requested_transition
from chatgpt_ui_mcp.orchestration.jobs import _lifecycle_updates
from chatgpt_ui_mcp.orchestration.jobs import _pause
from chatgpt_ui_mcp.orchestration.jobs import _replace
from chatgpt_ui_mcp.orchestration.jobs import _resume
from chatgpt_ui_mcp.orchestration.jobs import _terminal_transition
from chatgpt_ui_mcp.orchestration.jobs import _transition_job


_AT = datetime(2026, 7, 28, tzinfo=timezone.utc)
_TERMINAL = {JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED, JobState.EXPIRED}
_TERMINAL_STATES = [JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED, JobState.EXPIRED]


def _lifecycle(context: str) -> JobLifecycle:
    base: dict[str, object] = {"state": _CONTEXT_STATE[context]}
    if context in {"GENERATING", "STABILIZING"}:
        base.update(submission_confirmed=True, generation_started_at=_AT)
    if context in {"INPUT_REQUIRED_ACTIVE", "LOGIN_REQUIRED_ACTIVE"}:
        base.update(
            state=JobState[context.removesuffix("_ACTIVE")],
            resume_state=JobState.GENERATING,
            submission_confirmed=True,
            generation_started_at=_AT,
        )
    if context in {"INPUT_REQUIRED", "LOGIN_REQUIRED"}:
        base.update(state=JobState[context], resume_state=JobState.LEASED)
    if context == "CANCEL_REQUESTED_SUBMITTING":
        base.update(
            state=JobState.CANCEL_REQUESTED,
            resume_state=JobState.SUBMITTING,
            cancellation_requested_at=_AT,
        )
    if context == "CANCEL_REQUESTED_UNCERTAIN":
        base.update(
            state=JobState.CANCEL_REQUESTED,
            resume_state=JobState.SUBMISSION_UNCERTAIN,
            cancellation_requested_at=_AT,
        )
    if context == "CANCEL_REQUESTED_ACTIVE":
        base.update(
            state=JobState.CANCEL_REQUESTED,
            resume_state=JobState.GENERATING,
            submission_confirmed=True,
            generation_started_at=_AT,
            cancellation_requested_at=_AT,
        )
    return JobLifecycle.model_validate(base)


_CONTEXT_STATE = {
    "QUEUED": JobState.QUEUED,
    "LEASED": JobState.LEASED,
    "SUBMITTING": JobState.SUBMITTING,
    "SUBMISSION_UNCERTAIN": JobState.SUBMISSION_UNCERTAIN,
    "GENERATING": JobState.GENERATING,
    "STABILIZING": JobState.STABILIZING,
    "INPUT_REQUIRED": JobState.INPUT_REQUIRED,
    "LOGIN_REQUIRED": JobState.LOGIN_REQUIRED,
    "INPUT_REQUIRED_ACTIVE": JobState.INPUT_REQUIRED,
    "LOGIN_REQUIRED_ACTIVE": JobState.LOGIN_REQUIRED,
    "CANCEL_REQUESTED_SUBMITTING": JobState.CANCEL_REQUESTED,
    "CANCEL_REQUESTED_UNCERTAIN": JobState.CANCEL_REQUESTED,
    "CANCEL_REQUESTED_ACTIVE": JobState.CANCEL_REQUESTED,
}

# The table is deliberately explicit: it is the lifecycle contract, not an implementation mirror.
_ALLOWED: tuple[tuple[str, JobEvent, JobState], ...] = (
    ("QUEUED", JobEvent.LEASE_ACQUIRED, JobState.LEASED),
    ("QUEUED", JobEvent.CANCELLATION_REQUESTED, JobState.CANCELLED),
    ("QUEUED", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("LEASED", JobEvent.SUBMISSION_STARTED, JobState.SUBMITTING),
    ("LEASED", JobEvent.CANCELLATION_REQUESTED, JobState.CANCELLED),
    ("LEASED", JobEvent.LEASE_LOST_BEFORE_SUBMISSION, JobState.QUEUED),
    ("LEASED", JobEvent.LOGIN_BECAME_REQUIRED, JobState.LOGIN_REQUIRED),
    ("LEASED", JobEvent.INPUT_BECAME_REQUIRED, JobState.INPUT_REQUIRED),
    ("LEASED", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("SUBMITTING", JobEvent.SUBMISSION_BECAME_UNCERTAIN, JobState.SUBMISSION_UNCERTAIN),
    ("SUBMITTING", JobEvent.LEASE_LOST_DURING_SUBMISSION, JobState.SUBMISSION_UNCERTAIN),
    ("SUBMITTING", JobEvent.GENERATION_OBSERVED, JobState.GENERATING),
    ("SUBMITTING", JobEvent.SUBMISSION_CONFIRMED, JobState.GENERATING),
    ("SUBMITTING", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("SUBMITTING", JobEvent.FAILURE_CONFIRMED, JobState.FAILED),
    ("SUBMITTING", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("SUBMISSION_UNCERTAIN", JobEvent.RECONCILED_PROMPT_FOUND_GENERATING, JobState.GENERATING),
    ("SUBMISSION_UNCERTAIN", JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE, JobState.COMPLETED),
    ("SUBMISSION_UNCERTAIN", JobEvent.RECONCILED_PROMPT_NOT_FOUND, JobState.QUEUED),
    ("SUBMISSION_UNCERTAIN", JobEvent.RECONCILIATION_INCONCLUSIVE, JobState.SUBMISSION_UNCERTAIN),
    ("SUBMISSION_UNCERTAIN", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("SUBMISSION_UNCERTAIN", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("GENERATING", JobEvent.GENERATION_STOPPED, JobState.STABILIZING),
    ("GENERATING", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("GENERATING", JobEvent.LEASE_LOST_AFTER_SUBMISSION, JobState.GENERATING),
    ("GENERATING", JobEvent.GENERATION_TIMED_OUT, JobState.FAILED),
    ("GENERATING", JobEvent.FAILURE_CONFIRMED, JobState.FAILED),
    ("GENERATING", JobEvent.INPUT_BECAME_REQUIRED, JobState.INPUT_REQUIRED),
    ("GENERATING", JobEvent.LOGIN_BECAME_REQUIRED, JobState.LOGIN_REQUIRED),
    ("GENERATING", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("STABILIZING", JobEvent.RESPONSE_CHANGED, JobState.GENERATING),
    ("STABILIZING", JobEvent.COMPLETION_CONFIRMED, JobState.COMPLETED),
    ("STABILIZING", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("STABILIZING", JobEvent.LEASE_LOST_AFTER_SUBMISSION, JobState.STABILIZING),
    ("STABILIZING", JobEvent.GENERATION_TIMED_OUT, JobState.FAILED),
    ("STABILIZING", JobEvent.FAILURE_CONFIRMED, JobState.FAILED),
    ("STABILIZING", JobEvent.INPUT_BECAME_REQUIRED, JobState.INPUT_REQUIRED),
    ("STABILIZING", JobEvent.LOGIN_BECAME_REQUIRED, JobState.LOGIN_REQUIRED),
    ("STABILIZING", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("INPUT_REQUIRED", JobEvent.BLOCKER_RESOLVED, JobState.QUEUED),
    ("INPUT_REQUIRED", JobEvent.CANCELLATION_REQUESTED, JobState.CANCELLED),
    ("INPUT_REQUIRED", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("LOGIN_REQUIRED", JobEvent.BLOCKER_RESOLVED, JobState.QUEUED),
    ("LOGIN_REQUIRED", JobEvent.CANCELLATION_REQUESTED, JobState.CANCELLED),
    ("LOGIN_REQUIRED", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("INPUT_REQUIRED_ACTIVE", JobEvent.BLOCKER_RESOLVED, JobState.GENERATING),
    ("INPUT_REQUIRED_ACTIVE", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("INPUT_REQUIRED_ACTIVE", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("LOGIN_REQUIRED_ACTIVE", JobEvent.BLOCKER_RESOLVED, JobState.GENERATING),
    ("LOGIN_REQUIRED_ACTIVE", JobEvent.CANCELLATION_REQUESTED, JobState.CANCEL_REQUESTED),
    ("LOGIN_REQUIRED_ACTIVE", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("CANCEL_REQUESTED_SUBMITTING", JobEvent.RECONCILED_PROMPT_FOUND_GENERATING, JobState.CANCEL_REQUESTED),
    ("CANCEL_REQUESTED_SUBMITTING", JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE, JobState.COMPLETED),
    ("CANCEL_REQUESTED_SUBMITTING", JobEvent.RECONCILED_PROMPT_NOT_FOUND, JobState.CANCELLED),
    ("CANCEL_REQUESTED_SUBMITTING", JobEvent.RECONCILIATION_INCONCLUSIVE, JobState.CANCEL_REQUESTED),
    ("CANCEL_REQUESTED_SUBMITTING", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("CANCEL_REQUESTED_UNCERTAIN", JobEvent.RECONCILED_PROMPT_FOUND_GENERATING, JobState.CANCEL_REQUESTED),
    ("CANCEL_REQUESTED_UNCERTAIN", JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE, JobState.COMPLETED),
    ("CANCEL_REQUESTED_UNCERTAIN", JobEvent.RECONCILED_PROMPT_NOT_FOUND, JobState.CANCELLED),
    ("CANCEL_REQUESTED_UNCERTAIN", JobEvent.RECONCILIATION_INCONCLUSIVE, JobState.CANCEL_REQUESTED),
    ("CANCEL_REQUESTED_UNCERTAIN", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
    ("CANCEL_REQUESTED_ACTIVE", JobEvent.COMPLETION_CONFIRMED, JobState.COMPLETED),
    ("CANCEL_REQUESTED_ACTIVE", JobEvent.CANCELLATION_CONFIRMED, JobState.CANCELLED),
    ("CANCEL_REQUESTED_ACTIVE", JobEvent.JOB_EXPIRED, JobState.EXPIRED),
)
_ALLOWED_CONTEXT_EVENTS = {(context, event) for context, event, _ in _ALLOWED}
_INVALID_CONTEXT_EVENTS = [
    (context, event)
    for context in _CONTEXT_STATE
    for event in JobEvent
    if (context, event) not in _ALLOWED_CONTEXT_EVENTS
]


@pytest.mark.parametrize(("context", "event", "expected"), _ALLOWED)
def test_transition_with_allowed_context_event_returns_expected_state(
    context: str, event: JobEvent, expected: JobState
) -> None:
    assert transition(_lifecycle(context), event, at=_AT).state is expected


@pytest.mark.parametrize(("context", "event"), _INVALID_CONTEXT_EVENTS)
def test_transition_with_disallowed_context_event_raises_specific_error(context: str, event: JobEvent) -> None:
    with pytest.raises(InvalidTransitionError):
        _ = transition(_lifecycle(context), event, at=_AT)


@pytest.mark.parametrize("state", tuple(JobState))
def test_job_state_is_terminal_matches_terminal_set(state: JobState) -> None:
    assert state.is_terminal is (state in _TERMINAL)


@pytest.mark.parametrize("state", _TERMINAL_STATES)
def test_transition_with_terminal_state_and_cancellation_request_is_identity(state: JobState) -> None:
    lifecycle = JobLifecycle(
        state=state,
        submission_confirmed=state is JobState.COMPLETED,
        generation_started_at=_AT if state is JobState.COMPLETED else None,
        failure_code=JobFailureCode.FAILURE_CONFIRMED if state is JobState.FAILED else None,
    )
    assert transition(lifecycle, JobEvent.CANCELLATION_REQUESTED, at=_AT) is lifecycle


@pytest.mark.parametrize("state", _TERMINAL_STATES)
@pytest.mark.parametrize("event", [event for event in JobEvent if event is not JobEvent.CANCELLATION_REQUESTED])
def test_transition_with_terminal_state_and_other_event_raises_terminal_error(state: JobState, event: JobEvent) -> None:
    lifecycle = JobLifecycle(
        state=state,
        submission_confirmed=state is JobState.COMPLETED,
        generation_started_at=_AT if state is JobState.COMPLETED else None,
        failure_code=JobFailureCode.FAILURE_CONFIRMED if state is JobState.FAILED else None,
    )
    with pytest.raises(TerminalJobTransitionError) as captured:
        _ = transition(lifecycle, event, at=_AT)
    assert captured.value.state is state
    assert captured.value.event is event


@pytest.mark.parametrize("event", [JobEvent.GENERATION_OBSERVED, JobEvent.SUBMISSION_CONFIRMED])
def test_transition_with_submission_confirmation_records_generation_timestamp(event: JobEvent) -> None:
    result = transition(_lifecycle("SUBMITTING"), event, at=_AT)
    assert result.generation_started_at == _AT


@pytest.mark.parametrize("event", [JobEvent.GENERATION_TIMED_OUT, JobEvent.FAILURE_CONFIRMED])
def test_transition_with_failure_event_records_failure_code(event: JobEvent) -> None:
    result = transition(_lifecycle("GENERATING"), event, at=_AT)
    assert result.failure_code is (
        JobFailureCode.GENERATION_TIMEOUT
        if event is JobEvent.GENERATION_TIMED_OUT
        else JobFailureCode.FAILURE_CONFIRMED
    )


@pytest.mark.parametrize("context", ["SUBMITTING", "SUBMISSION_UNCERTAIN", "GENERATING", "STABILIZING"])
def test_transition_with_cancellation_request_retains_provenance(context: str) -> None:
    result = transition(_lifecycle(context), JobEvent.CANCELLATION_REQUESTED, at=_AT)
    assert result.resume_state is _CONTEXT_STATE[context]


@pytest.mark.parametrize("context", ["SUBMITTING", "SUBMISSION_UNCERTAIN", "GENERATING", "STABILIZING"])
def test_transition_with_cancellation_request_records_timestamp(context: str) -> None:
    assert transition(_lifecycle(context), JobEvent.CANCELLATION_REQUESTED, at=_AT).cancellation_requested_at == _AT


@pytest.mark.parametrize("context", ["INPUT_REQUIRED", "LOGIN_REQUIRED"])
def test_transition_with_pre_submission_paused_cancel_is_immediate(context: str) -> None:
    assert transition(_lifecycle(context), JobEvent.CANCELLATION_REQUESTED, at=_AT).state is JobState.CANCELLED


@pytest.mark.parametrize("context", ["INPUT_REQUIRED_ACTIVE", "LOGIN_REQUIRED_ACTIVE"])
def test_transition_with_post_submission_paused_cancel_requests_cancellation(context: str) -> None:
    assert transition(_lifecycle(context), JobEvent.CANCELLATION_REQUESTED, at=_AT).state is JobState.CANCEL_REQUESTED


@pytest.mark.parametrize("event", [JobEvent.CANCELLATION_CONFIRMED, JobEvent.RECONCILED_PROMPT_NOT_FOUND])
def test_transition_with_cancellation_terminal_result_clears_transient_fields(event: JobEvent) -> None:
    lifecycle = (
        _lifecycle("CANCEL_REQUESTED_ACTIVE")
        if event is JobEvent.CANCELLATION_CONFIRMED
        else _lifecycle("CANCEL_REQUESTED_SUBMITTING")
    )
    result = transition(lifecycle, event, at=_AT)
    assert result.resume_state is None


@pytest.mark.parametrize("event", [JobEvent.CANCELLATION_CONFIRMED, JobEvent.RECONCILED_PROMPT_NOT_FOUND])
def test_transition_with_cancellation_terminal_result_clears_timestamp(event: JobEvent) -> None:
    lifecycle = (
        _lifecycle("CANCEL_REQUESTED_ACTIVE")
        if event is JobEvent.CANCELLATION_CONFIRMED
        else _lifecycle("CANCEL_REQUESTED_SUBMITTING")
    )
    assert transition(lifecycle, event, at=_AT).cancellation_requested_at is None


@pytest.mark.parametrize("state", [JobState.QUEUED, JobState.GENERATING])
def test_transition_with_naive_timestamp_is_rejected(state: JobState) -> None:
    lifecycle = JobLifecycle(
        state=state,
        submission_confirmed=state is JobState.GENERATING,
        generation_started_at=_AT if state is JobState.GENERATING else None,
    )
    with pytest.raises(ValueError, match="at must be timezone-aware"):
        _ = transition(lifecycle, JobEvent.JOB_EXPIRED, at=datetime.fromisoformat("2026-07-28T00:00:00"))


@pytest.mark.parametrize(
    "values",
    [
        {"state": JobState.GENERATING},
        {"state": JobState.QUEUED, "resume_state": JobState.LEASED},
        {"state": JobState.LEASED, "submission_confirmed": True, "generation_started_at": _AT},
        {"state": JobState.FAILED},
        {"state": JobState.CANCEL_REQUESTED, "resume_state": JobState.SUBMITTING},
    ],
)
def test_job_lifecycle_with_inconsistent_provenance_is_rejected(values: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        _ = JobLifecycle.model_validate(values)


def test__transition_job_with_terminal_state_raises_terminal_error() -> None:
    with pytest.raises(TerminalJobTransitionError):
        _ = _transition_job(JobState.COMPLETED, JobEvent.JOB_EXPIRED)


def test__terminal_transition_with_nonterminal_returns_none() -> None:
    assert _terminal_transition(_lifecycle("QUEUED"), JobEvent.JOB_EXPIRED) is None


def test__pause_with_leased_state_retains_source() -> None:
    assert _pause(_lifecycle("LEASED"), JobEvent.INPUT_BECAME_REQUIRED).resume_state is JobState.LEASED


def test__pause_with_invalid_state_raises_invalid_transition_error() -> None:
    with pytest.raises(InvalidTransitionError):
        _ = _pause(_lifecycle("QUEUED"), JobEvent.INPUT_BECAME_REQUIRED)


def test__resume_with_pre_submission_pause_requeues() -> None:
    assert _resume(_lifecycle("INPUT_REQUIRED"), JobEvent.BLOCKER_RESOLVED).state is JobState.QUEUED


def test__resume_with_post_submission_pause_generates() -> None:
    assert _resume(_lifecycle("INPUT_REQUIRED_ACTIVE"), JobEvent.BLOCKER_RESOLVED).state is JobState.GENERATING


def test__cancel_paused_with_unconfirmed_source_cancels() -> None:
    assert _cancel_paused(_lifecycle("INPUT_REQUIRED"), _AT).state is JobState.CANCELLED


def test__cancel_paused_with_confirmed_source_requests_cancellation() -> None:
    assert _cancel_paused(_lifecycle("INPUT_REQUIRED_ACTIVE"), _AT).state is JobState.CANCEL_REQUESTED


def test__cancel_requested_transition_with_active_completion_completes() -> None:
    assert (
        _cancel_requested_transition(_lifecycle("CANCEL_REQUESTED_ACTIVE"), JobEvent.COMPLETION_CONFIRMED, _AT).state
        is JobState.COMPLETED
    )


def test__cancel_requested_transition_with_wrong_source_rejects_confirmation() -> None:
    with pytest.raises(InvalidTransitionError):
        _ = _cancel_requested_transition(
            _lifecycle("CANCEL_REQUESTED_SUBMITTING"), JobEvent.CANCELLATION_CONFIRMED, _AT
        )


def test__replace_with_state_update_returns_new_lifecycle() -> None:
    original = _lifecycle("QUEUED")
    assert _replace(original, {"state": JobState.LEASED}).state is JobState.LEASED


def test__lifecycle_updates_with_terminal_transition_clears_transient_fields() -> None:
    lifecycle = _lifecycle("CANCEL_REQUESTED_ACTIVE")
    result = _transition_job(JobState.CANCEL_REQUESTED, JobEvent.CANCELLATION_CONFIRMED)
    assert _lifecycle_updates(lifecycle, JobEvent.CANCELLATION_CONFIRMED, result, _AT)["resume_state"] is None
