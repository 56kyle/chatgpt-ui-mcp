"""Module containing public SDK exceptions for the chatgpt_ui_mcp package."""

from typing import ClassVar

from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode


class ChatGPTUIError(Exception):
    """Base exception for controlled SDK failures."""

    error_code: ClassVar[PublicErrorCode | None] = None

    def __init__(self, error: PublicError) -> None:
        if self.error_code is not None and error.code is not self.error_code:
            raise ValueError(f"{type(self).__name__} requires {self.error_code.value}, not {error.code.value}")
        self._error: PublicError = error
        super().__init__(error.message)

    @property
    def error(self) -> PublicError:
        """Return immutable controlled failure details."""
        return self._error


class InvalidRequestError(ChatGPTUIError):
    """The caller supplied an invalid request."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.INVALID_REQUEST


class ClientLifecycleError(ChatGPTUIError):
    """The requested operation is invalid for the SDK client lifecycle."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.INVALID_REQUEST


class ClientNotStartedError(ClientLifecycleError):
    """SDK services were accessed before client startup."""


class ClientAlreadyStartedError(ClientLifecycleError):
    """The SDK client is already starting or started."""


class ClientClosedError(ClientLifecycleError):
    """The SDK client is permanently closed."""


class NotFoundError(ChatGPTUIError):
    """The requested object does not exist."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.NOT_FOUND


class IdempotencyConflictError(ChatGPTUIError):
    """An idempotency key was reused for different command content."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.IDEMPOTENCY_CONFLICT


class ResultNotReadyError(ChatGPTUIError):
    """The requested job has no completed result."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.RESULT_NOT_READY


class WaitTimeoutError(ChatGPTUIError):
    """The caller wait ended before the durable job completed."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.WAIT_TIMEOUT


class JobFailedError(ChatGPTUIError):
    """The durable job reached a confirmed failure."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.JOB_FAILED


class JobCancelledError(ChatGPTUIError):
    """The durable job was cancelled."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.JOB_CANCELLED


class JobExpiredError(ChatGPTUIError):
    """The durable job exceeded its lifetime."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.JOB_EXPIRED


class ConversationBusyError(ChatGPTUIError):
    """Conversation ownership prevented the requested operation."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.CONVERSATION_BUSY


class LoginRequiredError(ChatGPTUIError):
    """The browser session requires user authentication."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.LOGIN_REQUIRED


class InputRequiredError(ChatGPTUIError):
    """Visible UI input is required before work can continue."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.INPUT_REQUIRED


class SubmissionUncertainError(ChatGPTUIError):
    """Prompt submission must be reconciled before any retry."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.SUBMISSION_UNCERTAIN


class GenerationTimeoutError(ChatGPTUIError):
    """Visible response generation exceeded its configured limit."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.GENERATION_TIMEOUT


class UIContractChangedError(ChatGPTUIError):
    """The visible UI no longer satisfies the gateway contract."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.UI_CONTRACT_CHANGED


class WorkerUnavailableError(ChatGPTUIError):
    """No worker can currently accept the requested work."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.WORKER_UNAVAILABLE


class DependencyUnavailableError(ChatGPTUIError):
    """A required local dependency is unavailable."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.DEPENDENCY_UNAVAILABLE


class InternalError(ChatGPTUIError):
    """An unexpected internal failure reached the public boundary."""

    error_code: ClassVar[PublicErrorCode | None] = PublicErrorCode.INTERNAL_ERROR
