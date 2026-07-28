"""Contract tests for orchestration exceptions."""

from uuid import uuid4

from chatgpt_ui_mcp.orchestration import ConversationWriteBusyError
from chatgpt_ui_mcp.orchestration import ConversationWriteLeaseConflictError
from chatgpt_ui_mcp.orchestration import ConversationWriteOwnershipError
from chatgpt_ui_mcp.orchestration import ExecutionId
from chatgpt_ui_mcp.orchestration import InvalidCompletionObservationError
from chatgpt_ui_mcp.orchestration import InvalidTransitionError
from chatgpt_ui_mcp.orchestration import JobEvent
from chatgpt_ui_mcp.orchestration import JobState
from chatgpt_ui_mcp.orchestration import LeaseId
from chatgpt_ui_mcp.orchestration import OrchestrationError
from chatgpt_ui_mcp.orchestration import TerminalJobTransitionError


def test_invalid_transition_error_is_orchestration_error() -> None:
    assert isinstance(InvalidTransitionError(JobState.QUEUED, JobEvent.GENERATION_STOPPED), OrchestrationError)


def test_invalid_transition_error_exposes_state() -> None:
    assert InvalidTransitionError(JobState.QUEUED, JobEvent.GENERATION_STOPPED).state is JobState.QUEUED


def test_invalid_transition_error_exposes_event() -> None:
    assert InvalidTransitionError(JobState.QUEUED, JobEvent.GENERATION_STOPPED).event is JobEvent.GENERATION_STOPPED


def test_terminal_transition_error_is_invalid_transition_error() -> None:
    assert isinstance(TerminalJobTransitionError(JobState.COMPLETED, JobEvent.JOB_EXPIRED), InvalidTransitionError)


def test_invalid_completion_observation_error_is_orchestration_error() -> None:
    assert isinstance(InvalidCompletionObservationError("invalid"), OrchestrationError)


def test_busy_error_retains_owner() -> None:
    owner = ExecutionId(uuid4())
    assert ConversationWriteBusyError(owner, ExecutionId(uuid4())).owner == owner


def test_busy_error_retains_requester() -> None:
    requester = ExecutionId(uuid4())
    assert ConversationWriteBusyError(ExecutionId(uuid4()), requester).requester == requester


def test_ownership_error_retains_none_owner() -> None:
    assert ConversationWriteOwnershipError(None, ExecutionId(uuid4())).owner is None


def test_lease_conflict_retains_active_lease() -> None:
    active = LeaseId(uuid4())
    error = ConversationWriteLeaseConflictError(ExecutionId(uuid4()), active, LeaseId(uuid4()))
    assert error.active_lease_id == active
