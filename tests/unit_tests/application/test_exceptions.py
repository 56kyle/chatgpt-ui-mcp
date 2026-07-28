from uuid import uuid4

import pytest

from chatgpt_ui_mcp.application.exceptions import ApplicationError
from chatgpt_ui_mcp.application.exceptions import ApplicationInvariantError
from chatgpt_ui_mcp.application.exceptions import CompletedResultMissingError
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import JobCancelledError
from chatgpt_ui_mcp.application.exceptions import JobExpiredError
from chatgpt_ui_mcp.application.exceptions import JobFailedError
from chatgpt_ui_mcp.application.exceptions import JobNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.exceptions import OptimisticConcurrencyError
from chatgpt_ui_mcp.application.exceptions import ResultNotReadyError
from chatgpt_ui_mcp.application.exceptions import TerminalJobError
from chatgpt_ui_mcp.application.exceptions import WaitTimeoutError
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobState


def test_not_found_exceptions_preserve_typed_identifier() -> None:
    job_id = JobId(uuid4())
    conversation_id = ConversationId(uuid4())
    job_error = JobNotFoundError(job_id)
    conversation_error = ConversationNotFoundError(conversation_id)
    assert job_error.job_id == job_id
    assert conversation_error.conversation_id == conversation_id
    assert isinstance(job_error, ApplicationError)
    assert isinstance(conversation_error, ApplicationError)


def test_idempotency_conflict_error_preserves_key() -> None:
    error = IdempotencyConflictError("request-1")
    assert error.idempotency_key == "request-1"
    assert str(error) == "the idempotency key belongs to a different command"


def test_result_not_ready_error_preserves_job_and_state() -> None:
    job_id = JobId(uuid4())
    error = ResultNotReadyError(job_id, JobState.GENERATING)
    assert error.job_id == job_id
    assert error.state is JobState.GENERATING


def test_optimistic_concurrency_error_preserves_versions() -> None:
    job_id = JobId(uuid4())
    error = OptimisticConcurrencyError(job_id, expected_version=2, actual_version=3)
    assert error.job_id == job_id
    assert error.expected_version == 2
    assert error.actual_version == 3


def test_lease_exceptions_preserve_ownership_context() -> None:
    lease_id = LeaseId(uuid4())
    execution_id = ExecutionId(uuid4())
    not_found = LeaseNotFoundError(lease_id)
    ownership = LeaseOwnershipError(lease_id, execution_id)
    assert not_found.lease_id == lease_id
    assert ownership.lease_id == lease_id
    assert ownership.execution_id == execution_id


def test_wait_timeout_error_preserves_last_known_job_state() -> None:
    job_id = JobId(uuid4())
    error = WaitTimeoutError(job_id, JobState.STABILIZING)
    assert error.job_id == job_id
    assert error.last_state is JobState.STABILIZING
    assert "cancel" not in str(error).lower()


def test_job_failed_error_preserves_failure_code_and_hierarchy() -> None:
    job_id = JobId(uuid4())
    error = JobFailedError(job_id, JobFailureCode.GENERATION_TIMEOUT)
    assert error.job_id == job_id
    assert error.failure_code is JobFailureCode.GENERATION_TIMEOUT
    assert isinstance(error, TerminalJobError)
    assert isinstance(error, ApplicationError)


@pytest.mark.parametrize("error_type", [JobCancelledError, JobExpiredError])
def test_other_terminal_job_errors_preserve_job_and_hierarchy(
    error_type: type[JobCancelledError] | type[JobExpiredError],
) -> None:
    job_id = JobId(uuid4())
    error = error_type(job_id)
    assert error.job_id == job_id
    assert isinstance(error, TerminalJobError)
    assert isinstance(error, ApplicationError)


def test_completed_result_missing_error_preserves_job_and_invariant_hierarchy() -> None:
    job_id = JobId(uuid4())
    error = CompletedResultMissingError(job_id)
    assert error.job_id == job_id
    assert isinstance(error, ApplicationInvariantError)
    assert isinstance(error, ApplicationError)
    assert str(error) == "the completed job has no durable result"
