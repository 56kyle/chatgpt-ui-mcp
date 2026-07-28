"""Integration tests for the SQLite orchestration store."""

from __future__ import annotations

import asyncio
import importlib.resources
import sqlite3
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import cast
from uuid import uuid4

import pytest

from chatgpt_ui_mcp.adapters.persistence import InvalidCompletionEventError
from chatgpt_ui_mcp.adapters.persistence import InvalidConversationModeError
from chatgpt_ui_mcp.adapters.persistence import LeaseHeartbeatRegressionError
from chatgpt_ui_mcp.adapters.persistence import MigrationError
from chatgpt_ui_mcp.adapters.persistence import SQLiteOrchestrationStore
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.exceptions import OptimisticConcurrencyError
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobEvent
from chatgpt_ui_mcp.orchestration.jobs import JobState


if TYPE_CHECKING:
    from pathlib import Path


_NOW = datetime(2026, 7, 28, tzinfo=timezone.utc)
_LEASE_DURATION = timedelta(seconds=30)


def _store(path: Path, namespace: str = "tests") -> SQLiteOrchestrationStore:
    return SQLiteOrchestrationStore(path, namespace=namespace)


def _query_rows(
    path: Path,
    sql: str,
    parameters: tuple[object, ...] = (),
) -> list[tuple[object, ...]]:
    with sqlite3.connect(path) as connection:
        rows = connection.execute(sql, parameters).fetchall()
    return cast("list[tuple[object, ...]]", rows)


async def _open_store(path: Path, namespace: str = "tests") -> SQLiteOrchestrationStore:
    store = _store(path, namespace)
    await store.open()
    await store.migrate()
    return store


async def _create_job(
    store: SQLiteOrchestrationStore,
    *,
    conversation_id: ConversationId,
    key: str,
    prompt: str = "hello",
    expires_at: datetime | None = None,
) -> JobId:
    job_id = JobId(uuid4())
    result = await store.create_or_get_job(
        PromptCommand(prompt=prompt, idempotency_key=key),
        conversation_id=conversation_id,
        new_conversation_id=None,
        job_id=job_id,
        correlation_id=CorrelationId(uuid4()),
        created_at=_NOW,
        expires_at=expires_at or _NOW + timedelta(minutes=15),
    )
    assert result.created
    return job_id


async def _claim(
    store: SQLiteOrchestrationStore,
    *,
    at: datetime = _NOW,
    max_active_leases: int = 1,
) -> tuple[ExecutionId, LeaseId]:
    execution_id = ExecutionId(uuid4())
    lease_id = LeaseId(uuid4())
    claimed = await store.claim_next_eligible_job(
        execution_id=execution_id,
        lease_id=lease_id,
        at=at,
        lease_duration=_LEASE_DURATION,
        max_active_leases=max_active_leases,
    )
    assert claimed is not None
    assert claimed.ownership.owner == execution_id
    assert claimed.ownership.lease_id == lease_id
    return execution_id, lease_id


def test_migrate_is_repeatable_and_data_survives_reopen(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "store.db"
        conversation_id = ConversationId(uuid4())
        first = await _open_store(path)
        await first.migrate()
        created = await first.create_conversation(conversation_id, at=_NOW)
        await first.close()
        tables = {
            row[0]
            for row in _query_rows(
                path,
                "SELECT name FROM sqlite_master WHERE type = 'table'",
            )
        }
        assert {
            "schema_migrations",
            "conversations",
            "jobs",
            "leases",
            "executions",
            "results",
        } <= tables

        second = await _open_store(path)
        assert await second.get_conversation(conversation_id) == created
        await second.close()

    asyncio.run(exercise())


def test_embedded_migration_is_discoverable_as_package_resource() -> None:
    migration = importlib.resources.files("chatgpt_ui_mcp.adapters.persistence.migrations").joinpath("0001_initial.sql")
    assert migration.is_file()


@pytest.mark.parametrize("damage", ["checksum", "future", "gap"])
def test_migrate_rejects_incompatible_history(tmp_path: Path, damage: str) -> None:
    async def initialize(path: Path) -> None:
        store = await _open_store(path)
        await store.close()

    path = tmp_path / f"{damage}.db"
    asyncio.run(initialize(path))
    with sqlite3.connect(path) as connection:
        if damage == "checksum":
            _ = connection.execute("UPDATE schema_migrations SET checksum = 'changed'")
        else:
            _ = connection.execute(
                """
                INSERT INTO schema_migrations (version, name, checksum, applied_at)
                VALUES (2, '0002_future.sql', 'future', ?)
                """,
                (_NOW.isoformat(),),
            )
            if damage == "gap":
                _ = connection.execute("DELETE FROM schema_migrations WHERE version = 1")

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(MigrationError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())


def test_failed_migration_rolls_back_all_migration_changes(tmp_path: Path) -> None:
    path = tmp_path / "failed-migration.db"
    with sqlite3.connect(path) as connection:
        _ = connection.execute("CREATE TABLE conversations (bad TEXT)")

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(MigrationError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())
    tables = {
        row[0]
        for row in _query_rows(
            path,
            "SELECT name FROM sqlite_master WHERE type = 'table'",
        )
    }
    assert tables == {"conversations"}


def test_timestamp_roundtrip_preserves_utc_microseconds(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "microseconds.db"
        timestamp = _NOW + timedelta(microseconds=654321)
        conversation_id = ConversationId(uuid4())
        store = await _open_store(path)
        created = await store.create_conversation(conversation_id, at=timestamp)
        await store.close()
        reopened = await _open_store(path)
        assert await reopened.get_conversation(conversation_id) == created
        await reopened.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "stored_timestamp",
    [
        "not-a-timestamp",
        "2026-07-28T00:00:00.123456",
        "2026-07-28T01:00:00.123456+01:00",
    ],
)
def test_read_rejects_non_utc_stored_timestamp(
    tmp_path: Path,
    stored_timestamp: str,
) -> None:
    async def initialize(path: Path, conversation_id: ConversationId) -> None:
        store = await _open_store(path)
        _ = await store.create_conversation(conversation_id, at=_NOW)
        await store.close()

    path = tmp_path / "corrupt-time.db"
    conversation_id = ConversationId(uuid4())
    asyncio.run(initialize(path, conversation_id))
    with sqlite3.connect(path) as connection:
        _ = connection.execute(
            "UPDATE conversations SET created_at = ? WHERE id = ?",
            (stored_timestamp, str(conversation_id)),
        )

    async def verify() -> None:
        store = await _open_store(path)
        with pytest.raises(RuntimeError):
            _ = await store.get_conversation(conversation_id)
        await store.close()

    asyncio.run(verify())


def test_create_or_get_job_is_atomic_across_connections(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "race.db"
        first = await _open_store(path)
        second = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await first.create_conversation(conversation_id, at=_NOW)
        command = PromptCommand(prompt="exact\r\ntext", idempotency_key="request-1")

        async def create(
            store: SQLiteOrchestrationStore,
            job_id: JobId,
        ) -> tuple[JobId, bool]:
            result = await store.create_or_get_job(
                command,
                conversation_id=conversation_id,
                new_conversation_id=None,
                job_id=job_id,
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
            return result.snapshot.id, result.created

        results = await asyncio.gather(
            create(first, JobId(uuid4())),
            create(second, JobId(uuid4())),
        )
        assert results[0][0] == results[1][0]
        assert sorted(created for _, created in results) == [False, True]
        with pytest.raises(IdempotencyConflictError):
            _ = await first.create_or_get_job(
                PromptCommand(prompt="exact\ntext", idempotency_key="request-1"),
                conversation_id=conversation_id,
                new_conversation_id=None,
                job_id=JobId(uuid4()),
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
        await first.close()
        await second.close()

    asyncio.run(exercise())


def test_implicit_conversation_is_atomic_and_replay_creates_no_orphan(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        path = tmp_path / "implicit.db"
        first = await _open_store(path)
        second = await _open_store(path)
        first_proposal = ConversationId(uuid4())
        second_proposal = ConversationId(uuid4())
        command = PromptCommand(prompt="hello", idempotency_key="implicit-1")

        async def create(
            store: SQLiteOrchestrationStore,
            proposed_conversation_id: ConversationId,
        ) -> tuple[ConversationId, bool]:
            result = await store.create_or_get_job(
                command,
                conversation_id=None,
                new_conversation_id=proposed_conversation_id,
                job_id=JobId(uuid4()),
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
            return result.snapshot.conversation_id, result.created

        results = await asyncio.gather(
            create(first, first_proposal),
            create(second, second_proposal),
        )
        winning_conversation = results[0][0]
        assert results[1][0] == winning_conversation
        assert sorted(created for _, created in results) == [False, True]
        losing_conversation = second_proposal if winning_conversation == first_proposal else first_proposal
        assert await first.get_conversation(winning_conversation) is not None
        assert await first.get_conversation(losing_conversation) is None

        await first.close()
        await second.close()
        reopened = await _open_store(path)
        replay_proposal = ConversationId(uuid4())
        replay = await reopened.create_or_get_job(
            command,
            conversation_id=None,
            new_conversation_id=replay_proposal,
            job_id=JobId(uuid4()),
            correlation_id=CorrelationId(uuid4()),
            created_at=_NOW,
            expires_at=_NOW + timedelta(minutes=15),
        )
        assert not replay.created
        assert replay.snapshot.conversation_id == winning_conversation
        assert await reopened.get_conversation(replay_proposal) is None

        with pytest.raises(IdempotencyConflictError):
            _ = await reopened.create_or_get_job(
                command,
                conversation_id=winning_conversation,
                new_conversation_id=None,
                job_id=JobId(uuid4()),
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
        await reopened.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("conversation_id", "new_conversation_id"),
    [
        (None, None),
        (ConversationId(uuid4()), ConversationId(uuid4())),
    ],
)
def test_create_or_get_job_requires_exactly_one_conversation_mode(
    tmp_path: Path,
    conversation_id: ConversationId | None,
    new_conversation_id: ConversationId | None,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "mode.db")
        with pytest.raises(InvalidConversationModeError):
            _ = await store.create_or_get_job(
                PromptCommand(prompt="hello", idempotency_key="one"),
                conversation_id=conversation_id,
                new_conversation_id=new_conversation_id,
                job_id=JobId(uuid4()),
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
        await store.close()

    asyncio.run(exercise())


def test_claim_uses_fifo_and_skips_owned_conversation(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "fifo.db")
        conversation_a = ConversationId(uuid4())
        conversation_b = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_a, at=_NOW)
        _ = await store.create_conversation(conversation_b, at=_NOW)
        job_a1 = await _create_job(store, conversation_id=conversation_a, key="a1")
        _ = await _create_job(store, conversation_id=conversation_a, key="a2")
        job_b1 = await _create_job(store, conversation_id=conversation_b, key="b1")

        first_execution = ExecutionId(uuid4())
        first = await store.claim_next_eligible_job(
            execution_id=first_execution,
            lease_id=LeaseId(uuid4()),
            at=_NOW,
            lease_duration=_LEASE_DURATION,
            max_active_leases=2,
        )
        assert first is not None
        assert first.record.snapshot.id == job_a1
        second = await store.claim_next_eligible_job(
            execution_id=ExecutionId(uuid4()),
            lease_id=LeaseId(uuid4()),
            at=_NOW,
            lease_duration=_LEASE_DURATION,
            max_active_leases=2,
        )
        assert second is not None
        assert second.record.snapshot.id == job_b1
        assert (
            await store.claim_next_eligible_job(
                execution_id=ExecutionId(uuid4()),
                lease_id=LeaseId(uuid4()),
                at=_NOW,
                lease_duration=_LEASE_DURATION,
                max_active_leases=2,
            )
            is None
        )
        await store.close()

    asyncio.run(exercise())


def test_competing_claims_observe_global_cap(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "claims.db"
        first = await _open_store(path)
        second = await _open_store(path)
        first_conversation_id = ConversationId(uuid4())
        second_conversation_id = ConversationId(uuid4())
        _ = await first.create_conversation(first_conversation_id, at=_NOW)
        _ = await first.create_conversation(second_conversation_id, at=_NOW)
        job_ids = (
            await _create_job(
                first,
                conversation_id=first_conversation_id,
                key="one",
            ),
            await _create_job(
                first,
                conversation_id=second_conversation_id,
                key="two",
            ),
        )

        async def claim(store: SQLiteOrchestrationStore) -> JobId | None:
            result = await store.claim_next_eligible_job(
                execution_id=ExecutionId(uuid4()),
                lease_id=LeaseId(uuid4()),
                at=_NOW,
                lease_duration=_LEASE_DURATION,
                max_active_leases=1,
            )
            return None if result is None else result.record.snapshot.id

        claims = await asyncio.gather(claim(first), claim(second))
        assert sum(claimed in job_ids for claimed in claims) == 1
        assert claims.count(None) == 1
        await first.close()
        await second.close()

    asyncio.run(exercise())


def test_same_conversation_claim_race_has_one_owner(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "conversation-race.db"
        first = await _open_store(path)
        second = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await first.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(first, conversation_id=conversation_id, key="one")
        _ = await _create_job(first, conversation_id=conversation_id, key="two")

        async def claim(store: SQLiteOrchestrationStore) -> bool:
            result = await store.claim_next_eligible_job(
                execution_id=ExecutionId(uuid4()),
                lease_id=LeaseId(uuid4()),
                at=_NOW,
                lease_duration=_LEASE_DURATION,
                max_active_leases=2,
            )
            return result is not None

        claims = await asyncio.gather(claim(first), claim(second))
        assert sorted(claims) == [False, True]
        await first.close()
        await second.close()

    asyncio.run(exercise())


def test_renew_and_release_preserve_finished_execution_history(tmp_path: Path) -> None:
    async def exercise(path: Path) -> tuple[ExecutionId, LeaseId]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        renewed_at = _NOW + timedelta(seconds=5, microseconds=321)
        renewed = await store.renew_lease(
            lease_id,
            execution_id=execution_id,
            at=renewed_at,
            lease_duration=_LEASE_DURATION,
        )
        assert renewed.heartbeat_at == renewed_at
        with pytest.raises(LeaseHeartbeatRegressionError):
            _ = await store.renew_lease(
                lease_id,
                execution_id=execution_id,
                at=_NOW + timedelta(seconds=4),
                lease_duration=_LEASE_DURATION,
            )
        await store.release_lease(
            lease_id,
            execution_id=execution_id,
            at=_NOW + timedelta(seconds=6),
        )
        await store.close()
        return execution_id, lease_id

    path = tmp_path / "history.db"
    execution_id, lease_id = asyncio.run(exercise(path))
    rows = _query_rows(
        path,
        """
        SELECT heartbeat_at, finished_at, outcome
        FROM executions
        WHERE execution_id = ? AND lease_id = ?
        """,
        (str(execution_id), str(lease_id)),
    )
    assert len(rows) == 1
    row = rows[0]
    assert row[0] == (_NOW + timedelta(seconds=6)).isoformat(timespec="microseconds")
    assert row[1] == row[0]
    assert row[2] == "RELEASED"


@pytest.mark.parametrize("fault", ["expired", "backdated"])
def test_release_lease_failure_preserves_active_claim_for_recovery(
    tmp_path: Path,
    fault: str,
) -> None:
    async def exercise(
        path: Path,
    ) -> tuple[JobId, ConversationId, ExecutionId, LeaseId, datetime]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        heartbeat_at = _NOW
        if fault == "backdated":
            heartbeat_at = _NOW + timedelta(seconds=5)
            _ = await store.renew_lease(
                lease_id,
                execution_id=execution_id,
                at=heartbeat_at,
                lease_duration=_LEASE_DURATION,
            )
        release_at = _NOW + _LEASE_DURATION if fault == "expired" else _NOW + timedelta(seconds=4)
        expected_error = LeaseNotFoundError if fault == "expired" else LeaseHeartbeatRegressionError
        with pytest.raises(expected_error):
            await store.release_lease(
                lease_id,
                execution_id=execution_id,
                at=release_at,
            )
        snapshot = await store.get_job(job_id)
        assert snapshot is not None
        assert snapshot.state is JobState.LEASED
        await store.close()
        return job_id, conversation_id, execution_id, lease_id, heartbeat_at

    path = tmp_path / f"release-{fault}.db"
    job_id, conversation_id, execution_id, lease_id, heartbeat_at = asyncio.run(exercise(path))
    heartbeat_text = heartbeat_at.isoformat(timespec="microseconds")
    assert _query_rows(
        path,
        "SELECT heartbeat_at FROM leases WHERE id = ? AND job_id = ?",
        (str(lease_id), str(job_id)),
    ) == [(heartbeat_text,)]
    assert _query_rows(
        path,
        """
        SELECT owner_execution_id, owner_lease_id
        FROM conversations WHERE id = ?
        """,
        (str(conversation_id),),
    ) == [(str(execution_id), str(lease_id))]
    assert _query_rows(
        path,
        """
        SELECT heartbeat_at, outcome, finished_at
        FROM executions WHERE execution_id = ?
        """,
        (str(execution_id),),
    ) == [(heartbeat_text, "ACTIVE", None)]

    if fault == "expired":

        async def recover() -> None:
            store = await _open_store(path)
            recovered = await store.recover_expired_leases(at=_NOW + _LEASE_DURATION)
            assert recovered == (job_id,)
            snapshot = await store.get_job(job_id)
            assert snapshot is not None
            assert snapshot.state is JobState.QUEUED
            await store.close()

        asyncio.run(recover())


def test_transition_is_optimistic_and_cancellation_is_idempotent(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "optimistic.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        with pytest.raises(OptimisticConcurrencyError):
            _ = await store.transition_job(
                job_id,
                lease_id=lease_id,
                execution_id=execution_id,
                expected_version=0,
                event=JobEvent.SUBMISSION_STARTED,
                at=_NOW,
            )
        await store.release_lease(
            lease_id,
            execution_id=execution_id,
            at=_NOW,
        )
        second_job_id = await _create_job(
            store,
            conversation_id=conversation_id,
            key="two",
        )
        cancelled = await store.request_cancellation(second_job_id, at=_NOW)
        assert cancelled.state is JobState.CANCELLED
        assert await store.request_cancellation(second_job_id, at=_NOW) == cancelled
        await store.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "fault",
    ["wrong-execution", "expired", "conversation-ownership"],
)
def test_transition_requires_complete_active_fence(
    tmp_path: Path,
    fault: str,
) -> None:
    async def initialize(
        path: Path,
    ) -> tuple[
        JobId,
        ConversationId,
        ExecutionId,
        LeaseId,
    ]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        await store.close()
        return job_id, conversation_id, execution_id, lease_id

    path = tmp_path / f"transition-fence-{fault}.db"
    job_id, conversation_id, execution_id, lease_id = asyncio.run(initialize(path))
    if fault == "conversation-ownership":
        with sqlite3.connect(path) as connection:
            _ = connection.execute(
                """
                UPDATE conversations
                SET owner_execution_id = NULL, owner_lease_id = NULL
                WHERE id = ?
                """,
                (str(conversation_id),),
            )

    async def verify() -> None:
        store = await _open_store(path)
        requested_execution_id = ExecutionId(uuid4()) if fault == "wrong-execution" else execution_id
        transition_at = _NOW + _LEASE_DURATION if fault == "expired" else _NOW
        expected_error = LeaseNotFoundError if fault == "expired" else LeaseOwnershipError
        with pytest.raises(expected_error):
            _ = await store.transition_job(
                job_id,
                lease_id=lease_id,
                execution_id=requested_execution_id,
                expected_version=1,
                event=JobEvent.SUBMISSION_STARTED,
                at=transition_at,
            )
        snapshot = await store.get_job(job_id)
        assert snapshot is not None
        assert snapshot.state is JobState.LEASED
        await store.close()

    asyncio.run(verify())


def test_lease_fencing_and_atomic_completion_release_ownership(tmp_path: Path) -> None:
    async def exercise() -> None:
        path = tmp_path / "complete.db"
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="first")
        execution_id, lease_id = await _claim(store)
        with pytest.raises(LeaseOwnershipError):
            _ = await store.renew_lease(
                lease_id,
                execution_id=ExecutionId(uuid4()),
                at=_NOW + timedelta(seconds=1),
                lease_duration=_LEASE_DURATION,
            )

        snapshot = await store.transition_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            expected_version=1,
            event=JobEvent.SUBMISSION_STARTED,
            at=_NOW,
        )
        snapshot = await store.transition_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            expected_version=2,
            event=JobEvent.SUBMISSION_CONFIRMED,
            at=_NOW,
        )
        snapshot = await store.transition_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            expected_version=3,
            event=JobEvent.GENERATION_STOPPED,
            at=_NOW,
        )
        assert snapshot.state is JobState.STABILIZING
        result = await store.complete_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            event=JobEvent.COMPLETION_CONFIRMED,
            expected_version=4,
            response="answer",
            response_fingerprint="answer-hash",
            at=_NOW + timedelta(seconds=2),
        )
        assert await store.get_result(job_id) == result
        completed = await store.get_job(job_id)
        assert completed is not None
        assert completed.state is JobState.COMPLETED

        next_job = await _create_job(store, conversation_id=conversation_id, key="second")
        next_claim = await store.claim_next_eligible_job(
            execution_id=ExecutionId(uuid4()),
            lease_id=LeaseId(uuid4()),
            at=_NOW + timedelta(seconds=3),
            lease_duration=_LEASE_DURATION,
            max_active_leases=1,
        )
        assert next_claim is not None
        assert next_claim.record.snapshot.id == next_job
        await store.close()
        rows = _query_rows(
            path,
            """
            SELECT outcome, finished_at FROM executions
            WHERE execution_id = ?
            """,
            (str(execution_id),),
        )
        assert len(rows) == 1
        history = rows[0]
        assert history[0] == "COMPLETED"
        assert history[1] is not None

    asyncio.run(exercise())


def test_complete_job_accepts_reconciled_completion_event(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "reconciled-completion.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        _ = await store.transition_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            expected_version=1,
            event=JobEvent.SUBMISSION_STARTED,
            at=_NOW,
        )
        uncertain = await store.transition_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            expected_version=2,
            event=JobEvent.SUBMISSION_BECAME_UNCERTAIN,
            at=_NOW,
        )
        assert uncertain.state is JobState.SUBMISSION_UNCERTAIN
        result = await store.complete_job(
            job_id,
            lease_id=lease_id,
            execution_id=execution_id,
            event=JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
            expected_version=3,
            response="reconciled answer",
            response_fingerprint="reconciled-hash",
            at=_NOW + timedelta(seconds=1),
        )
        assert await store.get_result(job_id) == result
        snapshot = await store.get_job(job_id)
        assert snapshot is not None
        assert snapshot.state is JobState.COMPLETED
        await store.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "fault",
    ["stale", "expired", "wrong-owner", "invalid-event", "backdated"],
)
def test_complete_job_rolls_back_every_side_effect(
    tmp_path: Path,
    fault: str,
) -> None:
    async def exercise(
        path: Path,
    ) -> tuple[
        JobId,
        ConversationId,
        ExecutionId,
        LeaseId,
    ]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        execution_id, lease_id = await _claim(store)
        version = 1
        for event in (
            JobEvent.SUBMISSION_STARTED,
            JobEvent.SUBMISSION_CONFIRMED,
            JobEvent.GENERATION_STOPPED,
        ):
            _ = await store.transition_job(
                job_id,
                lease_id=lease_id,
                execution_id=execution_id,
                expected_version=version,
                event=event,
                at=_NOW,
            )
            version += 1
        if fault == "backdated":
            _ = await store.renew_lease(
                lease_id,
                execution_id=execution_id,
                at=_NOW + timedelta(seconds=5),
                lease_duration=_LEASE_DURATION,
            )

        requested_execution_id = ExecutionId(uuid4()) if fault == "wrong-owner" else execution_id
        completion_at = (
            _NOW + _LEASE_DURATION
            if fault == "expired"
            else _NOW + timedelta(seconds=4)
            if fault == "backdated"
            else _NOW
        )
        expected_version = 3 if fault == "stale" else 4
        expected_error = (
            OptimisticConcurrencyError
            if fault == "stale"
            else LeaseNotFoundError
            if fault == "expired"
            else InvalidCompletionEventError
            if fault == "invalid-event"
            else LeaseHeartbeatRegressionError
            if fault == "backdated"
            else LeaseOwnershipError
        )
        with pytest.raises(expected_error):
            _ = await store.complete_job(
                job_id,
                lease_id=lease_id,
                execution_id=requested_execution_id,
                event=(JobEvent.GENERATION_STOPPED if fault == "invalid-event" else JobEvent.COMPLETION_CONFIRMED),
                expected_version=expected_version,
                response="answer",
                response_fingerprint="answer-hash",
                at=completion_at,
            )
        snapshot = await store.get_job(job_id)
        assert snapshot is not None
        assert snapshot.state is JobState.STABILIZING
        assert await store.get_result(job_id) is None
        await store.close()
        return job_id, conversation_id, execution_id, lease_id

    path = tmp_path / f"rollback-{fault}.db"
    job_id, conversation_id, execution_id, lease_id = asyncio.run(exercise(path))
    lease_count = _query_rows(
        path,
        "SELECT COUNT(*) FROM leases WHERE id = ? AND job_id = ?",
        (str(lease_id), str(job_id)),
    )
    ownership = _query_rows(
        path,
        """
        SELECT owner_execution_id, owner_lease_id
        FROM conversations WHERE id = ?
        """,
        (str(conversation_id),),
    )
    execution = _query_rows(
        path,
        "SELECT outcome, finished_at FROM executions WHERE execution_id = ?",
        (str(execution_id),),
    )
    assert lease_count == [(1,)]
    assert ownership == [(str(execution_id), str(lease_id))]
    assert execution == [("ACTIVE", None)]


def test_expire_due_jobs_skips_leased_and_terminal_jobs_in_queue_order(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "expiry.db")
        conversations = [ConversationId(uuid4()) for _ in range(4)]
        for conversation_id in conversations:
            _ = await store.create_conversation(conversation_id, at=_NOW)
        due_at = _NOW + timedelta(seconds=1)
        first_due = await _create_job(
            store,
            conversation_id=conversations[0],
            key="first",
            expires_at=due_at,
        )
        second_due = await _create_job(
            store,
            conversation_id=conversations[1],
            key="second",
            expires_at=due_at,
        )
        leased_due = await _create_job(
            store,
            conversation_id=conversations[2],
            key="leased",
            expires_at=due_at,
        )
        terminal_due = await _create_job(
            store,
            conversation_id=conversations[3],
            key="terminal",
            expires_at=due_at,
        )
        claimed = await store.claim_next_eligible_job(
            execution_id=ExecutionId(uuid4()),
            lease_id=LeaseId(uuid4()),
            at=_NOW,
            lease_duration=_LEASE_DURATION,
            max_active_leases=1,
        )
        assert claimed is not None
        assert claimed.record.snapshot.id == first_due
        # The oldest due job is leased, so the later unleased jobs can expire.
        cancelled = await store.request_cancellation(terminal_due, at=_NOW)
        assert cancelled.state is JobState.CANCELLED
        expired = await store.expire_due_jobs(at=due_at)
        assert expired == (second_due, leased_due)
        first_snapshot = await store.get_job(first_due)
        assert first_snapshot is not None
        assert first_snapshot.state is JobState.LEASED
        terminal_snapshot = await store.get_job(terminal_due)
        assert terminal_snapshot is not None
        assert terminal_snapshot.state is JobState.CANCELLED
        await store.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("events", "expected"),
    [
        ((), JobState.QUEUED),
        ((JobEvent.SUBMISSION_STARTED,), JobState.SUBMISSION_UNCERTAIN),
        (
            (JobEvent.SUBMISSION_STARTED, JobEvent.SUBMISSION_CONFIRMED),
            JobState.GENERATING,
        ),
    ],
)
def test_recover_expired_lease_uses_submission_stage(
    tmp_path: Path,
    events: tuple[JobEvent, ...],
    expected: JobState,
) -> None:
    async def exercise() -> None:
        path = tmp_path / f"recover-{expected.value}.db"
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(store, conversation_id=conversation_id, key="one")
        expired_execution_id, expired_lease_id = await _claim(store)
        version = 1
        for event in events:
            _ = await store.transition_job(
                job_id,
                lease_id=expired_lease_id,
                execution_id=expired_execution_id,
                expected_version=version,
                event=event,
                at=_NOW,
            )
            version += 1
        recovered = await store.recover_expired_leases(
            at=_NOW + _LEASE_DURATION,
        )
        assert recovered == (job_id,)
        snapshot = await store.get_job(job_id)
        assert snapshot is not None
        assert snapshot.state is expected
        execution_id = ExecutionId(uuid4())
        lease_id = LeaseId(uuid4())
        resumed = await store.claim_next_eligible_job(
            execution_id=execution_id,
            lease_id=lease_id,
            at=_NOW + _LEASE_DURATION,
            lease_duration=_LEASE_DURATION,
            max_active_leases=1,
        )
        assert resumed is not None
        resumed_state = JobState.LEASED if expected is JobState.QUEUED else expected
        assert resumed.record.snapshot.state is resumed_state
        await store.release_lease(
            lease_id,
            execution_id=execution_id,
            at=_NOW + _LEASE_DURATION,
        )
        await store.close()
        history = _query_rows(
            path,
            """
            SELECT attempt, outcome, finished_at FROM executions
            WHERE job_id = ? ORDER BY attempt
            """,
            (str(job_id),),
        )
        assert [(row[0], row[1]) for row in history] == [
            (1, "LEASE_EXPIRED"),
            (2, "RELEASED"),
        ]
        assert all(row[2] is not None for row in history)

    asyncio.run(exercise())
