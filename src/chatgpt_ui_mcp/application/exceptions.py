"""Module containing application exceptions for the chatgpt_ui_mcp package."""

from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobState


class ApplicationError(Exception):
    """Base exception for application use-case failures."""


class ApplicationInvariantError(ApplicationError):
    """Base exception for impossible application persistence states."""


class JobNotFoundError(ApplicationError):
    """Raised when a requested job does not exist."""

    job_id: JobId

    def __init__(self, job_id: JobId) -> None:
        self.job_id = job_id
        super().__init__("the requested job does not exist")


class ConversationNotFoundError(ApplicationError):
    """Raised when a requested conversation does not exist."""

    conversation_id: ConversationId

    def __init__(self, conversation_id: ConversationId) -> None:
        self.conversation_id = conversation_id
        super().__init__("the requested conversation does not exist")


class IdempotencyConflictError(ApplicationError):
    """Raised when an idempotency key is reused for different command content."""

    idempotency_key: str

    def __init__(self, idempotency_key: str) -> None:
        self.idempotency_key = idempotency_key
        super().__init__("the idempotency key belongs to a different command")


class ResultNotReadyError(ApplicationError):
    """Raised when a job does not yet have a completed result."""

    job_id: JobId
    state: JobState

    def __init__(self, job_id: JobId, state: JobState) -> None:
        self.job_id = job_id
        self.state = state
        super().__init__("the requested job result is not ready")


class OptimisticConcurrencyError(ApplicationError):
    """Raised when a job changed after an application read."""

    job_id: JobId
    expected_version: int
    actual_version: int

    def __init__(
        self,
        job_id: JobId,
        expected_version: int,
        actual_version: int,
    ) -> None:
        self.job_id = job_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__("the job changed before the operation could be applied")


class LeaseNotFoundError(ApplicationError):
    """Raised when a requested job lease does not exist."""

    lease_id: LeaseId

    def __init__(self, lease_id: LeaseId) -> None:
        self.lease_id = lease_id
        super().__init__("the requested job lease does not exist")


class LeaseOwnershipError(ApplicationError):
    """Raised when an execution attempts to use another execution's lease."""

    lease_id: LeaseId
    execution_id: ExecutionId

    def __init__(self, lease_id: LeaseId, execution_id: ExecutionId) -> None:
        self.lease_id = lease_id
        self.execution_id = execution_id
        super().__init__("the execution does not own the requested job lease")


class WaitTimeoutError(ApplicationError):
    """Raised when a caller wait ends before its durable job."""

    job_id: JobId
    last_state: JobState

    def __init__(self, job_id: JobId, last_state: JobState) -> None:
        self.job_id = job_id
        self.last_state = last_state
        super().__init__("the caller wait ended before the job completed")


class TerminalJobError(ApplicationError):
    """Base exception for a terminal job without a result."""

    job_id: JobId

    def __init__(self, job_id: JobId, message: str) -> None:
        self.job_id = job_id
        super().__init__(message)


class JobFailedError(TerminalJobError):
    """Raised when waiting or result retrieval reaches a failed job."""

    failure_code: JobFailureCode

    def __init__(self, job_id: JobId, failure_code: JobFailureCode) -> None:
        self.failure_code = failure_code
        super().__init__(job_id, "the job failed before producing a result")


class JobCancelledError(TerminalJobError):
    """Raised when waiting or result retrieval reaches a cancelled job."""

    def __init__(self, job_id: JobId) -> None:
        super().__init__(job_id, "the job was cancelled before producing a result")


class JobExpiredError(TerminalJobError):
    """Raised when waiting or result retrieval reaches an expired job."""

    def __init__(self, job_id: JobId) -> None:
        super().__init__(job_id, "the job expired before producing a result")


class CompletedResultMissingError(ApplicationInvariantError):
    """Raised when a completed job has no durable result."""

    job_id: JobId

    def __init__(self, job_id: JobId) -> None:
        self.job_id = job_id
        super().__init__("the completed job has no durable result")
