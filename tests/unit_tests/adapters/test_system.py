from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from chatgpt_ui_mcp.adapters.system import NegativeSleepDurationError
from chatgpt_ui_mcp.adapters.system import SystemClock
from chatgpt_ui_mcp.adapters.system import UUIDIdentifierFactory
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId


def test_system_clock_now_returns_timezone_aware_utc() -> None:
    instant = SystemClock().now()

    assert instant.tzinfo is not None
    assert instant.utcoffset() == timedelta(0)


def test_system_clock_sleep_with_negative_duration_is_rejected() -> None:
    async def exercise() -> None:
        with pytest.raises(NegativeSleepDurationError):
            await SystemClock().sleep(timedelta(microseconds=-1))

    asyncio.run(exercise())


def test_system_clock_sleep_with_zero_duration_yields_without_elapsed_wait() -> None:
    async def exercise() -> list[str]:
        sequence: list[str] = []

        async def sleep_zero() -> None:
            sequence.append("before")
            await SystemClock().sleep(timedelta(0))
            sequence.append("after")

        async def record_yield() -> None:
            sequence.append("yielded")

        sleeper = asyncio.create_task(sleep_zero())
        observer = asyncio.create_task(record_yield())
        _ = await asyncio.gather(sleeper, observer)
        return sequence

    assert asyncio.run(exercise()) == ["before", "yielded", "after"]


def test_uuid_identifier_factory_returns_typed_distinct_uuid4_values() -> None:
    factory = UUIDIdentifierFactory()
    identifiers = (
        factory.new_job_id(),
        factory.new_conversation_id(),
        factory.new_execution_id(),
        factory.new_lease_id(),
        factory.new_correlation_id(),
    )

    assert isinstance(identifiers[0], JobId)
    assert isinstance(identifiers[1], ConversationId)
    assert isinstance(identifiers[2], ExecutionId)
    assert isinstance(identifiers[3], LeaseId)
    assert isinstance(identifiers[4], CorrelationId)
    assert all(identifier.root.version == 4 for identifier in identifiers)
    assert len({identifier.root for identifier in identifiers}) == len(identifiers)
