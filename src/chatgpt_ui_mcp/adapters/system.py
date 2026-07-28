"""Module containing system-backed utility adapters for the chatgpt_ui_mcp package."""

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from uuid import uuid4

from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId


class NegativeSleepDurationError(ValueError):
    """Raised when a system clock is asked to sleep for a negative duration."""


class SystemClock:
    """Provide real UTC time and event-loop sleeping."""

    def now(self) -> datetime:
        """Return the current timezone-aware UTC instant."""
        return datetime.now(timezone.utc)

    async def sleep(self, duration: timedelta) -> None:
        """Yield until a nonnegative duration has elapsed."""
        if duration < timedelta(0):
            raise NegativeSleepDurationError
        await asyncio.sleep(duration.total_seconds())


class UUIDIdentifierFactory:
    """Create non-interchangeable identifiers backed by random UUID4 values."""

    def new_job_id(self) -> JobId:
        """Return a new job identifier."""
        return JobId(uuid4())

    def new_conversation_id(self) -> ConversationId:
        """Return a new conversation identifier."""
        return ConversationId(uuid4())

    def new_execution_id(self) -> ExecutionId:
        """Return a new execution identifier."""
        return ExecutionId(uuid4())

    def new_lease_id(self) -> LeaseId:
        """Return a new lease identifier."""
        return LeaseId(uuid4())

    def new_correlation_id(self) -> CorrelationId:
        """Return a new correlation identifier."""
        return CorrelationId(uuid4())
