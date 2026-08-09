from __future__ import annotations

import asyncio
from dataclasses import fields
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from uuid import UUID

import pytest

from chatgpt_ui_mcp.application.models import GatewayObservation
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.application.models import ReconciliationResult
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import CompletionObservation
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome
from tests.support.fakes import AsyncCallBarrier
from tests.support.fakes import DeterministicClock
from tests.support.fakes import GatewayCall
from tests.support.fakes import GatewayCallKey
from tests.support.fakes import GatewayMethod
from tests.support.fakes import GatewayScriptExhaustedError
from tests.support.fakes import IdentifierSequenceExhaustedError
from tests.support.fakes import InvalidClockInstantError
from tests.support.fakes import NegativeDurationError
from tests.support.fakes import ScriptedConversationGateway
from tests.support.fakes import SequenceIdentifierFactory


if TYPE_CHECKING:
    from collections.abc import Callable


_START = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)


def _uuid4(value: int) -> UUID:
    return UUID(f"00000000-0000-4000-8000-{value:012d}")


def _conversation_id(value: int = 1) -> ConversationId:
    return ConversationId(_uuid4(value))


def _observation() -> GatewayObservation:
    return GatewayObservation(
        completion=CompletionObservation(
            observed_at=_START,
            expected_assistant_turn_exists=True,
            generation_active=False,
            visible_error=False,
            input_required=False,
            matches_expected_user_turn=True,
            response_fingerprint="fingerprint",
        ),
        response="response",
    )


def _reconciliation() -> ReconciliationResult:
    return ReconciliationResult(
        outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
        observation=_observation(),
    )


def test_deterministic_clock_with_utc_instant_preserves_now() -> None:
    clock = DeterministicClock(_START)

    assert clock.now() == _START


@pytest.mark.parametrize(
    "instant",
    [
        datetime(2026, 7, 28, 12),  # noqa: DTZ001
        datetime(2026, 7, 28, 12, tzinfo=timezone(timedelta(hours=1))),
    ],
)
def test_deterministic_clock_with_non_utc_instant_is_rejected(
    instant: datetime,
) -> None:
    with pytest.raises(InvalidClockInstantError):
        _ = DeterministicClock(instant)


def test_sleep_with_advance_releases_only_due_waiters_in_deadline_order() -> None:
    async def exercise() -> None:
        clock = DeterministicClock(_START)
        released: list[str] = []

        async def wait(name: str, duration: timedelta) -> None:
            await clock.sleep(duration)
            released.append(name)

        late = asyncio.create_task(wait("late", timedelta(seconds=2)))
        first = asyncio.create_task(wait("first", timedelta(seconds=1)))
        second = asyncio.create_task(wait("second", timedelta(seconds=1)))
        await asyncio.sleep(0)

        clock.advance(timedelta(seconds=1))
        await asyncio.sleep(0)
        assert released == ["first", "second"]
        assert not late.done()

        clock.advance(timedelta(seconds=1))
        _ = await asyncio.gather(late, first, second)
        assert released == ["first", "second", "late"]

    asyncio.run(exercise())


def test_sleep_with_zero_duration_returns_without_advancement() -> None:
    async def exercise() -> None:
        clock = DeterministicClock(_START)

        await clock.sleep(timedelta(0))

        assert clock.now() == _START

    asyncio.run(exercise())


def test_sleep_with_negative_duration_is_rejected() -> None:
    async def exercise() -> None:
        clock = DeterministicClock(_START)

        with pytest.raises(NegativeDurationError):
            await clock.sleep(timedelta(microseconds=-1))

    asyncio.run(exercise())


def test_advance_with_negative_duration_is_rejected() -> None:
    clock = DeterministicClock(_START)

    with pytest.raises(NegativeDurationError):
        clock.advance(timedelta(microseconds=-1))


def test_sequence_identifier_factory_returns_each_sequence_in_order() -> None:
    job_ids = [JobId(_uuid4(1)), JobId(_uuid4(2))]
    conversation_id = ConversationId(_uuid4(3))
    execution_id = ExecutionId(_uuid4(4))
    lease_id = LeaseId(_uuid4(5))
    correlation_id = CorrelationId(_uuid4(6))
    factory = SequenceIdentifierFactory(
        job_ids=job_ids,
        conversation_ids=[conversation_id],
        execution_ids=[execution_id],
        lease_ids=[lease_id],
        correlation_ids=[correlation_id],
    )

    assert factory.new_job_id() == job_ids[0]
    assert factory.new_conversation_id() == conversation_id
    assert factory.new_execution_id() == execution_id
    assert factory.new_lease_id() == lease_id
    assert factory.new_correlation_id() == correlation_id
    assert factory.new_job_id() == job_ids[1]


@pytest.mark.parametrize(
    ("get_identifier", "identifier_kind"),
    [
        (SequenceIdentifierFactory.new_job_id, "job"),
        (SequenceIdentifierFactory.new_conversation_id, "conversation"),
        (SequenceIdentifierFactory.new_execution_id, "execution"),
        (SequenceIdentifierFactory.new_lease_id, "lease"),
        (SequenceIdentifierFactory.new_correlation_id, "correlation"),
    ],
)
def test_sequence_identifier_factory_with_exhausted_sequence_fails_loudly(
    get_identifier: Callable[[SequenceIdentifierFactory], object],
    identifier_kind: str,
) -> None:
    factory = SequenceIdentifierFactory()

    with pytest.raises(IdentifierSequenceExhaustedError) as raised:
        _ = get_identifier(factory)

    assert raised.value.identifier_kind == identifier_kind


def test_open_conversation_records_operation() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway()

        session = await gateway.open_conversation(conversation_id)

        assert gateway.calls == (GatewayCall(GatewayMethod.OPEN_CONVERSATION, conversation_id),)
        assert session is not None

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "outcome",
    [
        GatewaySubmissionOutcome.CONFIRMED,
        GatewaySubmissionOutcome.UNCERTAIN,
    ],
)
def test_submit_prompt_returns_scripted_outcome(
    outcome: GatewaySubmissionOutcome,
) -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway(
            submissions=[(conversation_id, [outcome])],
        )

        session = await gateway.open_conversation(conversation_id)
        assert await session.submit_prompt("prompt") is outcome

    asyncio.run(exercise())


def test_submit_prompt_records_preserved_prompt() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        prompt = "  preserve\nthis prompt exactly  "
        gateway = ScriptedConversationGateway(
            submissions=[
                (conversation_id, [GatewaySubmissionOutcome.CONFIRMED]),
            ],
        )

        session = await gateway.open_conversation(conversation_id)
        _ = await session.submit_prompt(prompt)

        assert gateway.calls[-1] == GatewayCall(GatewayMethod.SUBMIT_PROMPT, conversation_id, prompt)

    asyncio.run(exercise())


def test_observe_response_returns_scripted_observation() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        observation = _observation()
        gateway = ScriptedConversationGateway(
            observations=[(conversation_id, [observation])],
        )

        session = await gateway.open_conversation(conversation_id)
        assert await session.observe_response() == observation

    asyncio.run(exercise())


def test_observe_response_records_operation() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway(
            observations=[(conversation_id, [_observation()])],
        )

        session = await gateway.open_conversation(conversation_id)
        _ = await session.observe_response()

        assert gateway.calls[-1] == GatewayCall(GatewayMethod.OBSERVE_RESPONSE, conversation_id)

    asyncio.run(exercise())


def test_reconcile_prompt_returns_scripted_result() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        reconciliation = _reconciliation()
        gateway = ScriptedConversationGateway(
            reconciliations=[(conversation_id, [reconciliation])],
        )

        session = await gateway.open_conversation(conversation_id)
        assert await session.reconcile_prompt("prompt") == reconciliation

    asyncio.run(exercise())


def test_reconcile_prompt_records_preserved_prompt() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        prompt = "  preserve\nthis uncertain prompt exactly  "
        gateway = ScriptedConversationGateway(
            reconciliations=[(conversation_id, [_reconciliation()])],
        )

        session = await gateway.open_conversation(conversation_id)
        _ = await session.reconcile_prompt(prompt)

        assert gateway.calls[-1] == GatewayCall(GatewayMethod.RECONCILE_PROMPT, conversation_id, prompt)

    asyncio.run(exercise())


def test_stop_generation_records_operation() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway()

        session = await gateway.open_conversation(conversation_id)
        await session.request_cancellation()

        assert gateway.calls[-1] == GatewayCall(GatewayMethod.STOP_GENERATION, conversation_id)

    asyncio.run(exercise())


def test_close_conversation_records_operation() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway()

        session = await gateway.open_conversation(conversation_id)
        await session.close()

        assert gateway.calls[-1] == GatewayCall(GatewayMethod.CLOSE_CONVERSATION, conversation_id)

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "method",
    [
        GatewayMethod.SUBMIT_PROMPT,
        GatewayMethod.OBSERVE_RESPONSE,
        GatewayMethod.RECONCILE_PROMPT,
    ],
)
def test_scripted_conversation_gateway_with_exhausted_script_fails_loudly(
    method: GatewayMethod,
) -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        gateway = ScriptedConversationGateway()

        with pytest.raises(GatewayScriptExhaustedError) as raised:
            _ = await _invoke_scripted_method(gateway, method, conversation_id)

        assert raised.value.method is method
        assert raised.value.conversation_id == conversation_id

    asyncio.run(exercise())


async def _invoke_scripted_method(
    gateway: ScriptedConversationGateway,
    method: GatewayMethod,
    conversation_id: ConversationId,
) -> object:
    session = await gateway.open_conversation(conversation_id)
    if method is GatewayMethod.RECONCILE_PROMPT:
        return await session.reconcile_prompt("prompt")
    if method is GatewayMethod.SUBMIT_PROMPT:
        return await session.submit_prompt("prompt")
    return await session.observe_response()


def test_scripted_conversation_gateway_tracks_global_and_conversation_concurrency() -> None:
    async def exercise() -> None:
        first_id = _conversation_id(1)
        second_id = _conversation_id(2)
        first_barrier = AsyncCallBarrier()
        second_barrier = AsyncCallBarrier()
        gateway = ScriptedConversationGateway(
            submissions=[
                (first_id, [GatewaySubmissionOutcome.CONFIRMED]),
                (second_id, [GatewaySubmissionOutcome.CONFIRMED]),
            ],
            barriers=[
                (
                    GatewayCallKey(GatewayMethod.SUBMIT_PROMPT, first_id),
                    first_barrier,
                ),
                (
                    GatewayCallKey(GatewayMethod.SUBMIT_PROMPT, second_id),
                    second_barrier,
                ),
            ],
        )

        first_session = await gateway.open_conversation(first_id)
        second_session = await gateway.open_conversation(second_id)
        first_call = asyncio.create_task(first_session.submit_prompt("first"))
        second_call = asyncio.create_task(second_session.submit_prompt("second"))
        await first_barrier.wait_until_entered()
        await second_barrier.wait_until_entered()

        assert gateway.active_calls == 2
        assert gateway.max_active_calls == 2
        assert gateway.active_calls_for(first_id) == 1
        assert gateway.active_calls_for(second_id) == 1
        assert gateway.max_active_calls_for(first_id) == 1
        assert gateway.max_active_calls_for(second_id) == 1

        first_barrier.release()
        second_barrier.release()
        _ = await asyncio.gather(first_call, second_call)
        assert gateway.active_calls == 0
        assert gateway.active_calls_for(first_id) == 0
        assert gateway.active_calls_for(second_id) == 0

    asyncio.run(exercise())


def test_scripted_conversation_gateway_tracks_same_conversation_concurrency() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        barrier = AsyncCallBarrier()
        gateway = ScriptedConversationGateway(
            submissions=[
                (
                    conversation_id,
                    [
                        GatewaySubmissionOutcome.CONFIRMED,
                        GatewaySubmissionOutcome.CONFIRMED,
                    ],
                )
            ],
            barriers=[
                (
                    GatewayCallKey(
                        GatewayMethod.SUBMIT_PROMPT,
                        conversation_id,
                    ),
                    barrier,
                )
            ],
        )

        first_session = await gateway.open_conversation(conversation_id)
        second_session = await gateway.open_conversation(conversation_id)
        first_call = asyncio.create_task(first_session.submit_prompt("first"))
        second_call = asyncio.create_task(second_session.submit_prompt("second"))
        await barrier.wait_until_entered()
        await asyncio.sleep(0)

        assert gateway.active_calls == 2
        assert gateway.max_active_calls_for(conversation_id) == 2

        barrier.release()
        _ = await asyncio.gather(first_call, second_call)

    asyncio.run(exercise())


def test_scripted_conversation_gateway_with_cancelled_barrier_restores_counters() -> None:
    async def exercise() -> None:
        conversation_id = _conversation_id()
        barrier = AsyncCallBarrier()
        gateway = ScriptedConversationGateway(
            submissions=[
                (
                    conversation_id,
                    [GatewaySubmissionOutcome.CONFIRMED],
                )
            ],
            barriers=[
                (
                    GatewayCallKey(
                        GatewayMethod.SUBMIT_PROMPT,
                        conversation_id,
                    ),
                    barrier,
                )
            ],
        )
        session = await gateway.open_conversation(conversation_id)
        paused_call = asyncio.create_task(session.submit_prompt("cancelled"))
        await barrier.wait_until_entered()

        assert paused_call.cancel()
        with pytest.raises(asyncio.CancelledError):
            _ = await paused_call

        assert gateway.active_calls == 0
        assert gateway.active_calls_for(conversation_id) == 0
        assert (
            conversation_id.root not in gateway._active_calls_by_conversation  # pyright: ignore[reportPrivateUsage]
        )
        assert gateway.max_active_calls == 1
        assert gateway.max_active_calls_for(conversation_id) == 1

        barrier.release()
        retry_session = await gateway.open_conversation(conversation_id)
        outcome = await retry_session.submit_prompt("retried")

        assert outcome is GatewaySubmissionOutcome.CONFIRMED

    asyncio.run(exercise())


def test_fake_adapter_schema_contains_no_raw_credential_like_fields() -> None:
    forbidden_fragments = {
        "authorization",
        "cookie",
        "credential",
        "password",
        "secret",
        "token",
    }
    field_names = {field.name.casefold() for model in (GatewayCall, GatewayCallKey) for field in fields(model)}
    public_names = {name.casefold() for name in vars(ScriptedConversationGateway) if not name.startswith("_")}

    assert not any(fragment in name for fragment in forbidden_fragments for name in field_names | public_names)
