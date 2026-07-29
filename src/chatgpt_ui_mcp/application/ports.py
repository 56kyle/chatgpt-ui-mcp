"""Module containing application ports for the chatgpt_ui_mcp package."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Protocol


if TYPE_CHECKING:
    from datetime import datetime
    from datetime import timedelta

    from chatgpt_ui_mcp.application.models import ClaimedJob
    from chatgpt_ui_mcp.application.models import Conversation
    from chatgpt_ui_mcp.application.models import CreateJobResult
    from chatgpt_ui_mcp.application.models import GatewayObservation
    from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
    from chatgpt_ui_mcp.application.models import JobLease
    from chatgpt_ui_mcp.application.models import JobRecord
    from chatgpt_ui_mcp.application.models import JobSnapshot
    from chatgpt_ui_mcp.application.models import PromptCommand
    from chatgpt_ui_mcp.application.models import PromptResult
    from chatgpt_ui_mcp.application.models import ReconciliationResult
    from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
    from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
    from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
    from chatgpt_ui_mcp.orchestration.identifiers import JobId
    from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
    from chatgpt_ui_mcp.orchestration.jobs import JobEvent


class Clock(Protocol):
    """Provide controllable time to application and runtime services."""

    def now(self) -> datetime:
        """Return the current timezone-aware UTC instant."""
        ...

    async def sleep(self, duration: timedelta) -> None:
        """Yield until the requested duration has elapsed."""
        ...


class SubmissionReadiness(Protocol):
    """Confirm that new prompt submissions can be accepted."""

    async def ensure_ready(self) -> None:
        """Return when submission is ready or raise a controlled dependency error."""
        ...


class IdentifierFactory(Protocol):
    """Create non-interchangeable application identifiers."""

    def new_job_id(self) -> JobId:
        """Return a new job identifier."""
        ...

    def new_conversation_id(self) -> ConversationId:
        """Return a new conversation identifier."""
        ...

    def new_execution_id(self) -> ExecutionId:
        """Return a new execution identifier."""
        ...

    def new_lease_id(self) -> LeaseId:
        """Return a new lease identifier."""
        ...

    def new_correlation_id(self) -> CorrelationId:
        """Return a new correlation identifier."""
        ...


class ChatGPTConversationGateway(Protocol):
    """Perform typed operations against one visible ChatGPT conversation."""

    async def open_conversation(self, conversation_id: ConversationId) -> None:
        """Open or create the named conversation work context."""
        ...

    async def submit_prompt(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> GatewaySubmissionOutcome:
        """Submit one prompt and report whether the action was confirmed."""
        ...

    async def observe_response(
        self,
        conversation_id: ConversationId,
    ) -> GatewayObservation:
        """Return current visible completion evidence."""
        ...

    async def reconcile_prompt(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> ReconciliationResult:
        """Determine whether an uncertain prompt reached the conversation."""
        ...

    async def stop_generation(self, conversation_id: ConversationId) -> None:
        """Request that active visible generation stop."""
        ...

    async def close_conversation(self, conversation_id: ConversationId) -> None:
        """Close the gateway resources owned for a conversation."""
        ...


class OrchestrationStore(Protocol):
    """Persist orchestration use cases as atomic operations."""

    async def open(self) -> None:
        """Open the store without starting application workers."""
        ...

    async def close(self) -> None:
        """Close resources owned by the store."""
        ...

    async def migrate(self) -> None:
        """Apply and verify the store schema."""
        ...

    async def create_conversation(
        self,
        conversation_id: ConversationId,
        *,
        at: datetime,
    ) -> Conversation:
        """Create one managed conversation atomically."""
        ...

    async def get_conversation(
        self,
        conversation_id: ConversationId,
    ) -> Conversation | None:
        """Return a conversation when it exists."""
        ...

    async def create_or_get_job(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None,
        new_conversation_id: ConversationId | None,
        job_id: JobId,
        correlation_id: CorrelationId,
        created_at: datetime,
        expires_at: datetime,
    ) -> CreateJobResult:
        """Create or return a job with exactly one conversation ID mode.

        An explicit conversation must exist. An implicit new conversation is
        created atomically only for a new idempotency key; replay returns the
        original snapshot without consuming the proposed new conversation ID.
        """
        ...

    async def get_job(self, job_id: JobId) -> JobSnapshot | None:
        """Return the application job snapshot when it exists."""
        ...

    async def get_job_record(self, job_id: JobId) -> JobRecord | None:
        """Return application-owned durable job data when it exists."""
        ...

    async def get_result(self, job_id: JobId) -> PromptResult | None:
        """Return a completed result when one exists."""
        ...

    async def transition_job(
        self,
        job_id: JobId,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        expected_version: int,
        event: JobEvent,
        at: datetime,
    ) -> JobSnapshot:
        """Transition under the exact active lease and conversation ownership.

        The store atomically verifies that the lease is unexpired and belongs to
        the execution, and that the same execution and lease own the conversation.
        """
        ...

    async def request_cancellation(
        self,
        job_id: JobId,
        *,
        at: datetime,
    ) -> JobSnapshot:
        """Record an unfenced caller cancellation request atomically."""
        ...

    async def claim_next_eligible_job(
        self,
        *,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        at: datetime,
        lease_duration: timedelta,
        max_active_leases: int,
    ) -> ClaimedJob | None:
        """Claim a job, its lease, and conversation ownership atomically."""
        ...

    async def renew_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
        lease_duration: timedelta,
    ) -> JobLease:
        """Renew a lease only for its owning execution."""
        ...

    async def release_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
    ) -> None:
        """Release a job lease and conversation ownership atomically."""
        ...

    async def complete_job(
        self,
        job_id: JobId,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        event: JobEvent,
        expected_version: int,
        response: str,
        response_fingerprint: str,
        at: datetime,
    ) -> PromptResult:
        """Transition and store completion under one fenced transaction.

        The event must be COMPLETION_CONFIRMED or
        RECONCILED_PROMPT_FOUND_COMPLETE. The store validates that orchestration
        transition while storing the result and releasing lease and conversation
        ownership atomically.
        """
        ...

    async def expire_due_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Expire unleased due jobs atomically in durable queue order.

        Leased due jobs remain fenced for worker or expired-lease recovery.
        """
        ...

    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Recover expired leases and return affected job identifiers."""
        ...

    async def resume_login_required_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Resume all jobs blocked only by authentication."""
        ...
