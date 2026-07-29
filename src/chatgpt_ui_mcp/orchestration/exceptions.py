"""Module containing orchestration exceptions for the chatgpt_ui_mcp package."""

from __future__ import annotations

from typing import Protocol

from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId  # noqa: TC001


class _NamedValue(Protocol):
    @property
    def value(self) -> str: ...


class OrchestrationError(Exception):
    """Base exception for invalid orchestration operations."""


class InvalidTransitionError(OrchestrationError):
    """Raised when an event is not valid for the current job state."""

    def __init__(self, state: _NamedValue, event: _NamedValue) -> None:
        self.state: _NamedValue = state
        self.event: _NamedValue = event
        super().__init__(f"{event.value} is not valid while a job is {state.value}")


class TerminalJobTransitionError(InvalidTransitionError):
    """Raised when an event attempts to change a terminal job."""


class InvalidCompletionObservationError(OrchestrationError):
    """Raised when completion evidence violates the observation contract."""


class ConversationWriteBusyError(OrchestrationError):
    """Raised when another execution owns a conversation write."""

    def __init__(self, owner: ExecutionId, requester: ExecutionId) -> None:
        self.owner: ExecutionId = owner
        self.requester: ExecutionId = requester
        super().__init__("another execution owns the conversation write")


class ConversationWriteOwnershipError(OrchestrationError):
    """Raised when a non-owner attempts to release conversation ownership."""

    def __init__(
        self,
        owner: ExecutionId | None,
        requester: ExecutionId,
    ) -> None:
        self.owner: ExecutionId | None = owner
        self.requester: ExecutionId = requester
        super().__init__("the execution does not own the conversation write")


class ConversationWriteLeaseConflictError(OrchestrationError):
    """Raised when an execution uses a lease other than its active lease."""

    def __init__(self, owner: ExecutionId, active_lease_id: LeaseId, requested_lease_id: LeaseId) -> None:
        self.owner: ExecutionId = owner
        self.active_lease_id: LeaseId = active_lease_id
        self.requested_lease_id: LeaseId = requested_lease_id
        super().__init__("the execution does not own the conversation write lease")
