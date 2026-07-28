"""Contract tests for completion and reconciliation policies."""

from datetime import datetime
from datetime import timedelta
from datetime import timezone

import pytest
from pydantic import ValidationError

from chatgpt_ui_mcp.orchestration import CompletionDecision
from chatgpt_ui_mcp.orchestration import CompletionEvidence
from chatgpt_ui_mcp.orchestration import CompletionObservation
from chatgpt_ui_mcp.orchestration import InvalidCompletionObservationError
from chatgpt_ui_mcp.orchestration import JobEvent
from chatgpt_ui_mcp.orchestration import ReconciliationOutcome
from chatgpt_ui_mcp.orchestration import evaluate_completion
from chatgpt_ui_mcp.orchestration import reconciliation_event


_AT = datetime(2026, 7, 28, tzinfo=timezone.utc)


def _observation(**updates: object) -> CompletionObservation:
    values: dict[str, object] = {
        "observed_at": _AT,
        "expected_assistant_turn_exists": True,
        "generation_active": False,
        "visible_error": False,
        "input_required": False,
        "matches_expected_user_turn": True,
        "response_fingerprint": "response",
    }
    values.update(updates)
    return CompletionObservation.model_validate(values)


def _evidence(**updates: object) -> CompletionEvidence:
    values: dict[str, object] = {"fingerprint": "response", "first_observed_at": _AT, "observations": 1}
    values.update(updates)
    return CompletionEvidence.model_validate(values)


@pytest.mark.parametrize(
    ("updates", "decision"),
    [
        ({"visible_error": True, "input_required": True}, CompletionDecision.VISIBLE_ERROR),
        ({"input_required": True}, CompletionDecision.INPUT_REQUIRED),
        ({"generation_active": True}, CompletionDecision.GENERATING),
        ({"expected_assistant_turn_exists": False}, CompletionDecision.GENERATING),
        ({"matches_expected_user_turn": False}, CompletionDecision.GENERATING),
        ({"response_fingerprint": None}, CompletionDecision.GENERATING),
    ],
)
def test_evaluate_completion_with_precedence_condition_returns_decision(
    updates: dict[str, object], decision: CompletionDecision
) -> None:
    assert evaluate_completion(None, _observation(**updates), timedelta(seconds=1)).decision is decision


def test_evaluate_completion_with_no_previous_evidence_stabilizes() -> None:
    assert evaluate_completion(None, _observation(), timedelta(seconds=1)).decision is CompletionDecision.STABILIZING


def test_evaluate_completion_with_changed_fingerprint_resets_evidence() -> None:
    result = evaluate_completion(_evidence(), _observation(response_fingerprint="changed"), timedelta(seconds=1))
    assert result.evidence == _evidence(fingerprint="changed")


def test_evaluate_completion_with_backdated_observation_resets_evidence() -> None:
    result = evaluate_completion(
        _evidence(), _observation(observed_at=_AT - timedelta(seconds=1)), timedelta(seconds=1)
    )
    assert result.evidence == _evidence(first_observed_at=_AT - timedelta(seconds=1))


def test_evaluate_completion_with_insufficient_interval_stabilizes() -> None:
    result = evaluate_completion(
        _evidence(), _observation(observed_at=_AT + timedelta(milliseconds=999)), timedelta(seconds=1)
    )
    assert result.decision is CompletionDecision.STABILIZING


def test_evaluate_completion_with_stable_second_observation_completes() -> None:
    result = evaluate_completion(
        _evidence(), _observation(observed_at=_AT + timedelta(seconds=1)), timedelta(seconds=1)
    )
    assert result.decision is CompletionDecision.COMPLETE


def test_evaluate_completion_with_stable_observation_increments_count() -> None:
    result = evaluate_completion(
        _evidence(observations=2), _observation(observed_at=_AT + timedelta(seconds=1)), timedelta(seconds=1)
    )
    assert result.evidence is not None
    assert result.evidence.observations == 3


def test_evaluate_completion_with_zero_interval_completes_on_second_observation() -> None:
    assert evaluate_completion(_evidence(), _observation(), timedelta()).decision is CompletionDecision.COMPLETE


def test_evaluate_completion_with_negative_interval_raises_specific_error() -> None:
    with pytest.raises(InvalidCompletionObservationError):
        _ = evaluate_completion(None, _observation(), -timedelta(seconds=1))


def test_completion_observation_with_blank_fingerprint_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ = _observation(response_fingerprint=" ")


def test_completion_observation_with_naive_datetime_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ = _observation(observed_at=datetime.fromisoformat("2026-07-28T00:00:00"))


def test_completion_evidence_with_zero_observations_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ = _evidence(observations=0)


@pytest.mark.parametrize(
    ("outcome", "event"),
    [
        (ReconciliationOutcome.PROMPT_FOUND_GENERATING, JobEvent.RECONCILED_PROMPT_FOUND_GENERATING),
        (ReconciliationOutcome.PROMPT_FOUND_COMPLETE, JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE),
        (ReconciliationOutcome.PROMPT_NOT_FOUND, JobEvent.RECONCILED_PROMPT_NOT_FOUND),
        (ReconciliationOutcome.INCONCLUSIVE, JobEvent.RECONCILIATION_INCONCLUSIVE),
    ],
)
def test_reconciliation_event_with_outcome_returns_event(outcome: ReconciliationOutcome, event: JobEvent) -> None:
    assert reconciliation_event(outcome) is event
