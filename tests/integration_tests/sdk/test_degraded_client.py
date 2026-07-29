"""Integration tests for the default persistence-capable degraded SDK client."""

from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from chatgpt_ui_mcp import ChatGPTUI
from chatgpt_ui_mcp import ChatGPTUIConfig
from chatgpt_ui_mcp import ConversationId
from chatgpt_ui_mcp import CorrelationId
from chatgpt_ui_mcp import JobId
from chatgpt_ui_mcp import JobState
from chatgpt_ui_mcp.adapters.persistence import SQLiteOrchestrationStore
from chatgpt_ui_mcp.sdk import DependencyUnavailableError
from chatgpt_ui_mcp.sdk import PromptCommand
from chatgpt_ui_mcp.sdk import PublicErrorCode


if TYPE_CHECKING:
    from pathlib import Path

    from chatgpt_ui_mcp.application.models import JobSnapshot


_NAMESPACE = "degraded-client-tests"
_NOW = datetime(2026, 7, 29, tzinfo=timezone.utc)
_EXPECTED_TABLES = {
    "schema_migrations",
    "conversations",
    "jobs",
    "leases",
    "executions",
    "results",
}


def _config(path: Path) -> ChatGPTUIConfig:
    return ChatGPTUIConfig.local(
        state_path=path,
        namespace=_NAMESPACE,
    )


def _durable_records(path: Path) -> tuple[str, ...]:
    with closing(sqlite3.connect(path)) as connection:
        return tuple(
            statement
            for statement in connection.iterdump()
            if statement.startswith(
                ('INSERT INTO "conversations"', 'INSERT INTO "jobs"'),
            )
        )


async def _seed_queued_job(path: Path) -> JobSnapshot:
    store = SQLiteOrchestrationStore(path, namespace=_NAMESPACE)
    conversation_id = ConversationId(uuid4())
    job_id = JobId(uuid4())
    await store.open()
    try:
        await store.migrate()
        _ = await store.create_conversation(conversation_id, at=_NOW)
        created = await store.create_or_get_job(
            PromptCommand(
                prompt="Persist this queued prompt.",
                idempotency_key="seeded-job",
            ),
            conversation_id=conversation_id,
            new_conversation_id=None,
            job_id=job_id,
            correlation_id=CorrelationId(uuid4()),
            created_at=_NOW,
            expires_at=_NOW + timedelta(minutes=15),
        )
    finally:
        await store.close()
    assert created.created
    return created.snapshot


def test_chatgpt_ui_initializes_default_degraded_sqlite_store(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        state_path = tmp_path / "degraded.db"

        async with ChatGPTUI(_config(state_path)):
            pass

        with closing(sqlite3.connect(state_path)) as connection:
            dump = "\n".join(connection.iterdump())
        assert all(f"CREATE TABLE {table}" in dump for table in _EXPECTED_TABLES)

    asyncio.run(exercise())


def test_conversations_create_and_get_locally(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with ChatGPTUI(_config(tmp_path / "conversations.db")) as client:
            created = await client.conversations.create()

            assert await client.conversations.get(created.id) == created

    asyncio.run(exercise())


def test_conversation_survives_client_reopen(tmp_path: Path) -> None:
    async def exercise() -> None:
        config = _config(tmp_path / "reopen.db")
        async with ChatGPTUI(config) as first_client:
            created = await first_client.conversations.create()

        async with ChatGPTUI(config) as reopened_client:
            persisted = await reopened_client.conversations.get(created.id)

        assert persisted == created

    asyncio.run(exercise())


def test_prompt_start_is_controlled_dependency_rejection(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        async with ChatGPTUI(_config(tmp_path / "rejection.db")) as client:
            with pytest.raises(DependencyUnavailableError) as raised:
                _ = await client.prompts.start(
                    PromptCommand(
                        prompt="This cannot run in degraded mode.",
                        idempotency_key="degraded-rejection",
                    ),
                )

        assert raised.value.error.code is PublicErrorCode.DEPENDENCY_UNAVAILABLE

    asyncio.run(exercise())


def test_rejected_prompt_does_not_mutate_durable_state(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        state_path = tmp_path / "no-mutation.db"
        async with ChatGPTUI(_config(state_path)) as client:
            _ = await client.conversations.create()
            before = _durable_records(state_path)

            with pytest.raises(DependencyUnavailableError):
                _ = await client.prompts.start(
                    PromptCommand(
                        prompt="Do not persist this prompt.",
                        idempotency_key="no-mutation",
                    ),
                )

            assert _durable_records(state_path) == before

    asyncio.run(exercise())


def test_jobs_get_reads_existing_durable_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        state_path = tmp_path / "get-job.db"
        seeded = await _seed_queued_job(state_path)

        async with ChatGPTUI(_config(state_path)) as client:
            found = await client.jobs.get(seeded.id)

        assert found.id == seeded.id
        assert found.state is JobState.QUEUED

    asyncio.run(exercise())


def test_jobs_cancel_cancels_existing_queued_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        state_path = tmp_path / "cancel-job.db"
        seeded = await _seed_queued_job(state_path)

        async with ChatGPTUI(_config(state_path)) as client:
            cancelled = await client.jobs.cancel(seeded.id)

        assert cancelled.id == seeded.id
        assert cancelled.state is JobState.CANCELLED

    asyncio.run(exercise())
