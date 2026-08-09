"""Module containing deterministic test adapters for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from enum import Enum
from typing import TYPE_CHECKING
from typing import TypeVar

from chatgpt_ui_mcp.application.models import GatewayObservation
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.application.models import ReconciliationResult
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId


if TYPE_CHECKING:
    from collections.abc import Iterable
    from uuid import UUID

    from chatgpt_ui_mcp.application.ports import ConversationSession


_Identifier = TypeVar(
    "_Identifier",
    JobId,
    ConversationId,
    ExecutionId,
    LeaseId,
    CorrelationId,
)
_ScriptedResult = TypeVar(
    "_ScriptedResult",
    GatewaySubmissionOutcome,
    GatewayObservation,
    ReconciliationResult,
)


class InvalidClockInstantError(ValueError):
    """Raised when a deterministic clock receives an instant outside UTC."""


class NegativeDurationError(ValueError):
    """Raised when deterministic time is asked to move backwards."""


class IdentifierSequenceExhaustedError(LookupError):
    """Raised when a deterministic identifier sequence has no next value."""

    def __init__(self, identifier_kind: str) -> None:
        """Initialize the error with its exhausted identifier kind."""
        self.identifier_kind: str = identifier_kind
        super().__init__(f"identifier sequence exhausted for {identifier_kind}")


class GatewayScriptExhaustedError(LookupError):
    """Raised when a scripted gateway result is not available."""

    def __init__(
        self,
        method: GatewayMethod,
        conversation_id: ConversationId,
    ) -> None:
        """Initialize the error with its missing scripted operation."""
        self.method: GatewayMethod = method
        self.conversation_id: ConversationId = conversation_id
        super().__init__(f"{method.value} script exhausted for {conversation_id}")


@dataclass
class _ClockWaiter:
    deadline: datetime
    sequence: int
    future: asyncio.Future[None]


class DeterministicClock:
    """Provide manually advanced UTC time and deterministic async sleepers."""

    def __init__(self, now: datetime) -> None:
        """Initialize the clock at a timezone-aware UTC instant."""
        if now.tzinfo is None or now.utcoffset() is None or now.utcoffset() != timedelta(0):
            raise InvalidClockInstantError
        self._now: datetime = now.astimezone(timezone.utc)
        self._waiters: list[_ClockWaiter] = []
        self._next_sequence: int = 0

    def now(self) -> datetime:
        """Return the current deterministic UTC instant."""
        return self._now

    async def sleep(self, duration: timedelta) -> None:
        """Wait until manual advancement reaches the requested duration."""
        if duration < timedelta(0):
            raise NegativeDurationError
        if duration == timedelta(0):
            return
        loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        waiter: _ClockWaiter = _ClockWaiter(
            deadline=self._now + duration,
            sequence=self._next_sequence,
            future=future,
        )
        self._next_sequence += 1
        self._waiters.append(waiter)
        try:
            await future
        finally:
            if not future.done():
                _ = future.cancel()
            self._waiters = [item for item in self._waiters if item is not waiter]

    def advance(self, duration: timedelta) -> None:
        """Advance by a nonnegative duration and release due sleepers in order."""
        if duration < timedelta(0):
            raise NegativeDurationError
        self._now += duration
        due_waiters: list[_ClockWaiter] = sorted(
            (waiter for waiter in self._waiters if waiter.deadline <= self._now and not waiter.future.done()),
            key=lambda waiter: (waiter.deadline, waiter.sequence),
        )
        for waiter in due_waiters:
            waiter.future.set_result(None)


class SequenceIdentifierFactory:
    """Return identifiers from separate caller-provided deterministic sequences."""

    def __init__(
        self,
        *,
        job_ids: Iterable[JobId] = (),
        conversation_ids: Iterable[ConversationId] = (),
        execution_ids: Iterable[ExecutionId] = (),
        lease_ids: Iterable[LeaseId] = (),
        correlation_ids: Iterable[CorrelationId] = (),
    ) -> None:
        """Initialize separate queues for each non-interchangeable identifier."""
        self._job_ids: deque[JobId] = deque(job_ids)
        self._conversation_ids: deque[ConversationId] = deque(conversation_ids)
        self._execution_ids: deque[ExecutionId] = deque(execution_ids)
        self._lease_ids: deque[LeaseId] = deque(lease_ids)
        self._correlation_ids: deque[CorrelationId] = deque(correlation_ids)

    def new_job_id(self) -> JobId:
        """Return the next scripted job identifier."""
        return self._next(self._job_ids, identifier_kind="job")

    def new_conversation_id(self) -> ConversationId:
        """Return the next scripted conversation identifier."""
        return self._next(self._conversation_ids, identifier_kind="conversation")

    def new_execution_id(self) -> ExecutionId:
        """Return the next scripted execution identifier."""
        return self._next(self._execution_ids, identifier_kind="execution")

    def new_lease_id(self) -> LeaseId:
        """Return the next scripted lease identifier."""
        return self._next(self._lease_ids, identifier_kind="lease")

    def new_correlation_id(self) -> CorrelationId:
        """Return the next scripted correlation identifier."""
        return self._next(self._correlation_ids, identifier_kind="correlation")

    @staticmethod
    def _next(
        sequence: deque[_Identifier],
        *,
        identifier_kind: str,
    ) -> _Identifier:
        try:
            return sequence.popleft()
        except IndexError as error:
            raise IdentifierSequenceExhaustedError(identifier_kind) from error


class GatewayMethod(str, Enum):
    """Name one operation in the scripted conversation gateway."""

    OPEN_CONVERSATION = "open_conversation"
    SUBMIT_PROMPT = "submit_prompt"
    OBSERVE_RESPONSE = "observe_response"
    RECONCILE_PROMPT = "reconcile_prompt"
    STOP_GENERATION = "stop_generation"
    CLOSE_CONVERSATION = "close_conversation"


@dataclass(frozen=True, slots=True)
class GatewayCallKey:
    """Identify a gateway operation for one conversation."""

    method: GatewayMethod
    conversation_id: ConversationId


@dataclass(frozen=True, slots=True)
class GatewayCall:
    """Record one gateway operation and its prompt argument when present."""

    method: GatewayMethod
    conversation_id: ConversationId
    prompt: str | None = None


class AsyncCallBarrier:
    """Pause a scripted async call until a test explicitly releases it."""

    def __init__(self) -> None:
        """Initialize an unreached and unreleased barrier."""
        self._entered: asyncio.Event = asyncio.Event()
        self._released: asyncio.Event = asyncio.Event()

    async def wait_until_entered(self) -> None:
        """Wait until a gateway call reaches this barrier."""
        _ = await self._entered.wait()

    async def pause(self) -> None:
        """Mark the barrier entered and wait for release."""
        _ = self._entered.set()
        _ = await self._released.wait()

    def release(self) -> None:
        """Release the paused gateway call."""
        _ = self._released.set()


class ScriptedConversationGateway:
    """Run per-conversation scripts while recording calls and concurrency."""

    def __init__(
        self,
        *,
        observations: Iterable[tuple[ConversationId, Iterable[GatewayObservation]]] | None = None,
        submissions: Iterable[tuple[ConversationId, Iterable[GatewaySubmissionOutcome]]] | None = None,
        reconciliations: Iterable[tuple[ConversationId, Iterable[ReconciliationResult]]] | None = None,
        barriers: Iterable[tuple[GatewayCallKey, AsyncCallBarrier]] | None = None,
    ) -> None:
        """Initialize independent scripts and optional per-call barriers."""
        self._observations: dict[UUID, deque[GatewayObservation]] = {
            conversation_id.root: deque(results) for conversation_id, results in observations or ()
        }
        self._submissions: dict[UUID, deque[GatewaySubmissionOutcome]] = {
            conversation_id.root: deque(results) for conversation_id, results in submissions or ()
        }
        self._reconciliations: dict[UUID, deque[ReconciliationResult]] = {
            conversation_id.root: deque(results) for conversation_id, results in reconciliations or ()
        }
        self._barriers: dict[tuple[GatewayMethod, UUID], AsyncCallBarrier] = {
            (key.method, key.conversation_id.root): barrier for key, barrier in barriers or ()
        }
        self._calls: list[GatewayCall] = []
        self._active_calls: int = 0
        self._max_active_calls: int = 0
        self._active_calls_by_conversation: dict[UUID, int] = {}
        self._max_active_calls_by_conversation: dict[UUID, int] = {}

    @property
    def calls(self) -> tuple[GatewayCall, ...]:
        """Return an immutable snapshot of recorded calls."""
        return tuple(self._calls)

    @property
    def active_calls(self) -> int:
        """Return the number of gateway operations currently active."""
        return self._active_calls

    @property
    def max_active_calls(self) -> int:
        """Return the greatest observed global concurrency."""
        return self._max_active_calls

    def active_calls_for(self, conversation_id: ConversationId) -> int:
        """Return current concurrency for one conversation."""
        return self._active_calls_by_conversation.get(conversation_id.root, 0)

    def max_active_calls_for(self, conversation_id: ConversationId) -> int:
        """Return peak concurrency for one conversation."""
        return self._max_active_calls_by_conversation.get(conversation_id.root, 0)

    async def open_conversation(
        self,
        conversation_id: ConversationId,
    ) -> ConversationSession:
        """Record opening a named conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.OPEN_CONVERSATION,
                conversation_id=conversation_id,
            )
        )
        return ScriptedConversationSession(self, conversation_id)

    async def submit_prompt_for_session(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> GatewaySubmissionOutcome:
        """Return the next submission outcome scripted for a conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.SUBMIT_PROMPT,
                conversation_id=conversation_id,
                prompt=prompt,
            )
        )
        return self._next_scripted(
            self._submissions,
            method=GatewayMethod.SUBMIT_PROMPT,
            conversation_id=conversation_id,
        )

    async def observe_response_for_session(
        self,
        conversation_id: ConversationId,
    ) -> GatewayObservation:
        """Return the next observation scripted for a conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.OBSERVE_RESPONSE,
                conversation_id=conversation_id,
            )
        )
        return self._next_scripted(
            self._observations,
            method=GatewayMethod.OBSERVE_RESPONSE,
            conversation_id=conversation_id,
        )

    async def reconcile_prompt_for_session(
        self,
        conversation_id: ConversationId,
        prompt: str,
    ) -> ReconciliationResult:
        """Return the next reconciliation scripted for a conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.RECONCILE_PROMPT,
                conversation_id=conversation_id,
                prompt=prompt,
            )
        )
        return self._next_scripted(
            self._reconciliations,
            method=GatewayMethod.RECONCILE_PROMPT,
            conversation_id=conversation_id,
        )

    async def request_cancellation_for_session(self, conversation_id: ConversationId) -> None:
        """Record stopping active generation for a conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.STOP_GENERATION,
                conversation_id=conversation_id,
            )
        )

    async def close_session(self, conversation_id: ConversationId) -> None:
        """Record closing a named conversation."""
        await self._run(
            GatewayCall(
                method=GatewayMethod.CLOSE_CONVERSATION,
                conversation_id=conversation_id,
            )
        )

    async def _run(self, call: GatewayCall) -> None:
        self._calls.append(call)
        conversation_id: ConversationId = call.conversation_id
        conversation_key: UUID = conversation_id.root
        self._active_calls += 1
        active_for_conversation: int = self._active_calls_by_conversation.get(conversation_key, 0) + 1
        self._active_calls_by_conversation[conversation_key] = active_for_conversation
        self._max_active_calls = max(self._max_active_calls, self._active_calls)
        self._max_active_calls_by_conversation[conversation_key] = max(
            self._max_active_calls_by_conversation.get(conversation_key, 0),
            active_for_conversation,
        )
        try:
            barrier: AsyncCallBarrier | None = self._barriers.get((call.method, conversation_key))
            if barrier is not None:
                await barrier.pause()
        finally:
            self._active_calls -= 1
            self._active_calls_by_conversation[conversation_key] -= 1
            if self._active_calls_by_conversation[conversation_key] == 0:
                del self._active_calls_by_conversation[conversation_key]

    @staticmethod
    def _next_scripted(
        scripts: dict[UUID, deque[_ScriptedResult]],
        *,
        method: GatewayMethod,
        conversation_id: ConversationId,
    ) -> _ScriptedResult:
        try:
            return scripts[conversation_id.root].popleft()
        except (KeyError, IndexError) as error:
            raise GatewayScriptExhaustedError(method, conversation_id) from error


class ScriptedConversationSession:
    """Operate on one exact session opened by a scripted gateway."""

    def __init__(
        self,
        gateway: ScriptedConversationGateway,
        conversation_id: ConversationId,
    ) -> None:
        """Retain the gateway and conversation identity for this session."""
        self._gateway: ScriptedConversationGateway = gateway
        self._conversation_id: ConversationId = conversation_id

    async def submit_prompt(self, prompt: str) -> GatewaySubmissionOutcome:
        """Submit a prompt through this session."""
        return await self._gateway.submit_prompt_for_session(self._conversation_id, prompt)

    async def observe_response(self) -> GatewayObservation:
        """Observe a response through this session."""
        return await self._gateway.observe_response_for_session(self._conversation_id)

    async def reconcile_prompt(self, prompt: str) -> ReconciliationResult:
        """Reconcile a prompt through this session."""
        return await self._gateway.reconcile_prompt_for_session(self._conversation_id, prompt)

    async def request_cancellation(self) -> None:
        """Request cancellation through this session."""
        await self._gateway.request_cancellation_for_session(self._conversation_id)

    async def close(self) -> None:
        """Close this exact session."""
        await self._gateway.close_session(self._conversation_id)
