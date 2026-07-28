"""Contract tests for orchestration identifiers."""

from uuid import UUID
from uuid import uuid1
from uuid import uuid4

import pytest
from pydantic import ValidationError

from chatgpt_ui_mcp import orchestration
from chatgpt_ui_mcp.orchestration import ConversationId
from chatgpt_ui_mcp.orchestration import CorrelationId
from chatgpt_ui_mcp.orchestration import ExecutionId
from chatgpt_ui_mcp.orchestration import JobId
from chatgpt_ui_mcp.orchestration import LeaseId


@pytest.mark.parametrize(
    "identifier_type",
    [JobId, ConversationId, ExecutionId, LeaseId, CorrelationId],
)
def test_identifier_with_uuid4_preserves_value(identifier_type: type[JobId]) -> None:
    value = uuid4()
    identifier = identifier_type(value)
    assert identifier.root == value


@pytest.mark.parametrize(
    "identifier_type",
    [JobId, ConversationId, ExecutionId, LeaseId, CorrelationId],
)
def test_identifier_with_uuid4_serializes_to_json(identifier_type: type[JobId]) -> None:
    value = uuid4()
    assert identifier_type(value).model_dump_json() == f'"{value}"'


@pytest.mark.parametrize(
    "identifier_type",
    [JobId, ConversationId, ExecutionId, LeaseId, CorrelationId],
)
def test_identifier_with_same_type_and_value_is_equal(identifier_type: type[JobId]) -> None:
    value = uuid4()
    assert identifier_type(value) == identifier_type(value)


def test_identifier_with_different_type_and_value_is_not_equal() -> None:
    value = uuid4()
    assert JobId(value) != ConversationId(value)


@pytest.mark.parametrize(
    "identifier_type",
    [JobId, ConversationId, ExecutionId, LeaseId, CorrelationId],
)
def test_identifier_with_uuid1_is_rejected(identifier_type: type[JobId]) -> None:
    with pytest.raises(ValidationError):
        _ = identifier_type(uuid1())


@pytest.mark.parametrize(
    "identifier_type",
    [JobId, ConversationId, ExecutionId, LeaseId, CorrelationId],
)
def test_identifier_with_string_is_rejected_by_strict_boundary(identifier_type: type[JobId]) -> None:
    with pytest.raises(ValidationError):
        _ = identifier_type.model_validate(str(uuid4()))


def test_identifier_is_frozen() -> None:
    identifier = JobId(uuid4())
    with pytest.raises(ValidationError):
        identifier.root = uuid4()  # type: ignore[misc]


def test_identifier_string_representation_is_uuid() -> None:
    value = uuid4()
    assert str(JobId(value)) == str(value)


def test_identifier_uuid4_root_is_uuid_instance() -> None:
    assert isinstance(JobId(uuid4()).root, UUID)


def test_orchestration_exports_exact_public_contract() -> None:
    expected = {
        "CompletionDecision",
        "CompletionEvaluation",
        "CompletionEvidence",
        "CompletionObservation",
        "ConversationId",
        "ConversationWriteBusyError",
        "ConversationWriteLeaseConflictError",
        "ConversationWriteOwnership",
        "ConversationWriteOwnershipError",
        "CorrelationId",
        "ExecutionId",
        "InvalidCompletionObservationError",
        "InvalidTransitionError",
        "JobEvent",
        "JobFailureCode",
        "JobId",
        "JobLifecycle",
        "JobState",
        "JobTransition",
        "LeaseId",
        "OrchestrationError",
        "ReconciliationOutcome",
        "TerminalJobTransitionError",
        "evaluate_completion",
        "reconciliation_event",
        "transition",
    }
    assert set(orchestration.__all__) == expected
