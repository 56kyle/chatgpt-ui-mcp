"""Integration tests for the SQLite orchestration store."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import importlib.resources
import sqlite3
from contextlib import closing
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import Literal
from typing import cast
from uuid import uuid4

import aiosqlite
import pytest

from chatgpt_ui_mcp.adapters.persistence import InvalidCompletionEventError
from chatgpt_ui_mcp.adapters.persistence import InvalidConversationModeError
from chatgpt_ui_mcp.adapters.persistence import LeaseHeartbeatRegressionError
from chatgpt_ui_mcp.adapters.persistence import MigrationError
from chatgpt_ui_mcp.adapters.persistence import SQLiteOrchestrationStore
from chatgpt_ui_mcp.adapters.persistence.exceptions import IncompatibleMigrationHistoryError
from chatgpt_ui_mcp.adapters.persistence.exceptions import MigrationExecutionError
from chatgpt_ui_mcp.adapters.persistence.exceptions import StorageUnavailableError
from chatgpt_ui_mcp.adapters.persistence.sqlite import _decode_utc_timestamp
from chatgpt_ui_mcp.adapters.persistence.sqlite import _encode_utc_timestamp
from chatgpt_ui_mcp.adapters.persistence.sqlite import _job_id
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.exceptions import OptimisticConcurrencyError
from chatgpt_ui_mcp.application.models import ClaimedJob
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.application.models import command_fingerprint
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
_TIMESTAMP_AWARE_ERROR = "timestamps must be timezone-aware"
_TIMESTAMP_UTC_ERROR = "timestamps must use UTC"
_CONVERSATION_COLLISION_ERROR = "new_conversation_id already identifies a conversation"
_ExpectedExecutionOutcome = Literal["RELEASED"]
_EXPECTED_RELEASED_EXECUTION_OUTCOME: _ExpectedExecutionOutcome = "RELEASED"


def _store(path: Path, namespace: str = "tests") -> SQLiteOrchestrationStore:
    return SQLiteOrchestrationStore(path, namespace=namespace)


def _query_rows(
    path: Path,
    sql: str,
    parameters: tuple[object, ...] = (),
) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(path)) as connection:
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
    claimed = await _claim_job(
        store,
        at=at,
        max_active_leases=max_active_leases,
    )
    return claimed.lease.execution_id, claimed.lease.id


async def _claim_job(
    store: SQLiteOrchestrationStore,
    *,
    at: datetime = _NOW,
    max_active_leases: int = 1,
) -> ClaimedJob:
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
    return claimed


async def _open_store_with_claim(
    path: Path,
) -> tuple[SQLiteOrchestrationStore, ConversationId, ClaimedJob]:
    store = await _open_store(path)
    conversation_id = ConversationId(uuid4())
    _ = await store.create_conversation(conversation_id, at=_NOW)
    _ = await _create_job(store, conversation_id=conversation_id, key="one")
    claimed = await _claim_job(store)
    return store, conversation_id, claimed


async def _create_login_required_job(
    store: SQLiteOrchestrationStore,
    *,
    conversation_id: ConversationId,
    key: str,
    after_submission: bool,
) -> JobId:
    job_id: JobId = await _create_job(
        store,
        conversation_id=conversation_id,
        key=key,
    )
    claimed: ClaimedJob = await _claim_job(store)
    snapshot = claimed.record.snapshot
    if after_submission:
        snapshot = await store.transition_job(
            job_id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=claimed.record.version,
            event=JobEvent.SUBMISSION_STARTED,
            at=_NOW,
        )
        snapshot = await store.transition_job(
            job_id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=claimed.record.version + 1,
            event=JobEvent.SUBMISSION_CONFIRMED,
            at=_NOW,
        )
    snapshot = await store.transition_job(
        job_id,
        lease_id=claimed.lease.id,
        execution_id=claimed.lease.execution_id,
        expected_version=claimed.record.version + (2 if after_submission else 0),
        event=JobEvent.LOGIN_BECAME_REQUIRED,
        at=_NOW,
    )
    assert snapshot.state is JobState.LOGIN_REQUIRED
    await store.release_lease(
        claimed.lease.id,
        execution_id=claimed.lease.execution_id,
        at=_NOW,
    )
    return job_id


class _RollbackProbeError(Exception):
    """Force rollback after direct assertions about an intermediate helper."""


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
    with closing(sqlite3.connect(path)) as connection, connection:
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
        with pytest.raises(IncompatibleMigrationHistoryError) as captured:
            await store.migrate()
        assert isinstance(captured.value, MigrationError)
        await store.close()

    asyncio.run(verify())


def test_transient_database_lock_maps_to_migration_execution_error(tmp_path: Path) -> None:
    path = tmp_path / "locked-migration.db"

    async def verify() -> None:
        store = SQLiteOrchestrationStore(
            path,
            namespace="tests",
            busy_timeout=timedelta(0),
        )
        await store.open()
        with closing(sqlite3.connect(path, timeout=0)) as blocker:
            _ = blocker.execute("BEGIN EXCLUSIVE")
            with pytest.raises(MigrationExecutionError) as captured:
                await store.migrate()
            assert isinstance(captured.value, MigrationError)
            assert isinstance(captured.value.__cause__, aiosqlite.Error)
            blocker.rollback()
        await store.close()

    asyncio.run(verify())

def test_migrate_rejects_managed_tables_without_history(tmp_path: Path) -> None:
    path = tmp_path / "managed-without-history.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute("CREATE TABLE conversations (value TEXT)")

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())


def test_migrate_rejects_reserved_index_name_without_history(tmp_path: Path) -> None:
    path = tmp_path / "reserved-index-without-history.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute("CREATE TABLE unrelated_index_owner (value TEXT)")
        _ = connection.execute(
            "CREATE INDEX jobs_eligible_queue ON unrelated_index_owner (value)"
        )

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())

@pytest.mark.parametrize(
    "history_sql",
    [
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT, checksum TEXT)",
        (
            "CREATE TABLE schema_migrations ("
            "id INTEGER PRIMARY KEY, version INTEGER, name TEXT, checksum TEXT, applied_at TEXT)"
        ),
    ],
)
def test_migrate_rejects_malformed_history_shape(
    tmp_path: Path,
    history_sql: str,
) -> None:
    path = tmp_path / "malformed-history.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(history_sql)

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())


def test_migrate_rejects_empty_preexisting_history(tmp_path: Path) -> None:
    path = tmp_path / "empty-history.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            """
            CREATE TABLE schema_migrations (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                applied_at TEXT NOT NULL
            )
            """
        )

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())


def test_migrate_rejects_invalid_stored_history_value_types(tmp_path: Path) -> None:
    path = tmp_path / "invalid-history-values.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            """
            CREATE TABLE schema_migrations (
                version TEXT PRIMARY KEY,
                name TEXT,
                checksum TEXT,
                applied_at TEXT
            )
            """
        )
        _ = connection.execute(
            "INSERT INTO schema_migrations VALUES ('one', '0001_initial.sql', 'checksum', 'now')"
        )

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())


@pytest.mark.parametrize("damage", ["missing-table", "colliding-index"])
def test_migrate_rejects_applied_history_with_invalid_managed_schema(
    tmp_path: Path,
    damage: str,
) -> None:
    path = tmp_path / f"invalid-managed-schema-{damage}.db"

    async def initialize() -> None:
        store = await _open_store(path)
        await store.close()

    asyncio.run(initialize())
    with closing(sqlite3.connect(path)) as connection, connection:
        if damage == "missing-table":
            _ = connection.execute("DROP TABLE leases")
        else:
            _ = connection.execute("DROP INDEX jobs_eligible_queue")
            _ = connection.execute("CREATE TABLE unrelated_index_owner (value TEXT)")
            _ = connection.execute(
                "CREATE INDEX jobs_eligible_queue ON unrelated_index_owner (value)"
            )

    async def verify() -> None:
        store = _store(path)
        await store.open()
        with pytest.raises(IncompatibleMigrationHistoryError):
            await store.migrate()
        await store.close()

    asyncio.run(verify())

def test_migrate_allows_unrelated_tables_and_extra_history_fields(tmp_path: Path) -> None:
    path = tmp_path / "compatible-extras.db"
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute("CREATE TABLE unrelated (value TEXT)")
        _ = connection.execute("CREATE INDEX unrelated_lookup ON unrelated (value)")

    async def verify() -> None:
        store = await _open_store(path)
        await store.close()
        with closing(sqlite3.connect(path)) as connection, connection:
            _ = connection.execute("ALTER TABLE schema_migrations ADD COLUMN note TEXT")
        reopened = await _open_store(path)
        await reopened.close()

    asyncio.run(verify())
    assert {row[0] for row in _query_rows(path, "SELECT value FROM unrelated")} == set()


def test_open_wraps_known_filesystem_failure(tmp_path: Path) -> None:
    blocker = tmp_path / "not-a-directory"
    _ = blocker.write_text("blocked", encoding="utf-8")
    store = _store(blocker / "state.db")

    with pytest.raises(StorageUnavailableError) as captured:
        asyncio.run(store.open())

    assert isinstance(captured.value.__cause__, OSError)


def test_recovery_wraps_transient_database_lock(tmp_path: Path) -> None:
    path = tmp_path / "locked-recovery.db"

    async def verify() -> None:
        initialized = await _open_store(path)
        await initialized.close()
        store = SQLiteOrchestrationStore(
            path,
            namespace="tests",
            busy_timeout=timedelta(0),
        )
        await store.open()
        with closing(sqlite3.connect(path, timeout=0)) as blocker:
            _ = blocker.execute("BEGIN EXCLUSIVE")
            with pytest.raises(StorageUnavailableError) as captured:
                _ = await store.recover_expired_leases(at=_NOW)
            assert isinstance(captured.value.__cause__, aiosqlite.Error)
            blocker.rollback()
        await store.close()

    asyncio.run(verify())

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


def test__encode_utc_timestamp_preserves_microseconds() -> None:
    timestamp = _NOW + timedelta(microseconds=654321)

    assert _encode_utc_timestamp(timestamp) == timestamp.isoformat(timespec="microseconds")


def test__decode_utc_timestamp_preserves_microseconds() -> None:
    timestamp = _NOW + timedelta(microseconds=654321)

    assert _decode_utc_timestamp(timestamp.isoformat(timespec="microseconds")) == timestamp


def test__decode_utc_timestamp_preserves_none() -> None:
    assert _decode_utc_timestamp(None) is None


@pytest.mark.parametrize(
    ("timestamp", "expected_message"),
    [
        (_NOW.replace(tzinfo=None), _TIMESTAMP_AWARE_ERROR),
        (
            datetime(2026, 7, 28, tzinfo=timezone(timedelta(hours=1))),
            _TIMESTAMP_UTC_ERROR,
        ),
    ],
)
def test__encode_utc_timestamp_rejects_naive_and_non_utc_values(
    timestamp: datetime,
    expected_message: str,
) -> None:
    with pytest.raises(ValueError, match=expected_message):
        _ = _encode_utc_timestamp(timestamp)


@pytest.mark.parametrize(
    "stored_timestamp",
    [
        "not-a-timestamp",
        "2026-07-28T00:00:00.123456",
        "2026-07-28T01:00:00.123456+01:00",
    ],
)
def test__decode_utc_timestamp_rejects_invalid_naive_and_non_utc_text(
    stored_timestamp: str,
) -> None:
    with pytest.raises(RuntimeError):
        _ = _decode_utc_timestamp(stored_timestamp)


def test__job_id_parses_stored_uuid_text() -> None:
    expected = JobId(uuid4())

    assert _job_id(str(expected)) == expected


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
    with closing(sqlite3.connect(path)) as connection, connection:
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


def test__find_idempotent_job_returns_none_when_absent(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "idempotency-absent.db")
        conversation_id = ConversationId(uuid4())
        command = PromptCommand(prompt="hello", idempotency_key="request-1")
        fingerprint = command_fingerprint(command, conversation_id)
        async with store._transaction() as connection:
            assert (
                await store._find_idempotent_job(
                    connection,
                    command=command,
                    fingerprint=fingerprint,
                )
                is None
            )
        await store.close()

    asyncio.run(exercise())


def test__find_idempotent_job_returns_matching_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "idempotency-match.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        command = PromptCommand(prompt="hello", idempotency_key="request-1")
        fingerprint = command_fingerprint(command, conversation_id)
        job_id = await _create_job(
            store,
            conversation_id=conversation_id,
            key=command.idempotency_key,
            prompt=command.prompt,
        )
        async with store._transaction() as connection:
            matched = await store._find_idempotent_job(
                connection,
                command=command,
                fingerprint=fingerprint,
            )
            assert matched is not None
            assert not matched.created
            assert matched.snapshot.id == job_id
        await store.close()

    asyncio.run(exercise())


def test__find_idempotent_job_rejects_conflicting_fingerprint(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "idempotency-conflict.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        command = PromptCommand(prompt="hello", idempotency_key="request-1")
        _ = await _create_job(
            store,
            conversation_id=conversation_id,
            key=command.idempotency_key,
            prompt=command.prompt,
        )
        async with store._transaction() as connection:
            with pytest.raises(IdempotencyConflictError):
                _ = await store._find_idempotent_job(
                    connection,
                    command=command,
                    fingerprint="different-command",
                )
        await store.close()

    asyncio.run(exercise())


def test__hydrate_job_creation_returns_inserted_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "hydrate-created.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(
            store,
            conversation_id=conversation_id,
            key="one",
        )
        async with store._transaction() as connection:
            result = await store._hydrate_job_creation(connection, job_id)
            assert result.created
            assert result.snapshot.id == job_id
        await store.close()

    asyncio.run(exercise())


def test__hydrate_job_creation_rejects_missing_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "hydrate-missing.db")
        with pytest.raises(RuntimeError):
            async with store._transaction() as connection:
                _ = await store._hydrate_job_creation(
                    connection,
                    JobId(uuid4()),
                )
        await store.close()

    asyncio.run(exercise())


def test_idempotency_conflict_precedes_existing_conversation_validation(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "idempotency-order.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(
            store,
            conversation_id=conversation_id,
            key="request-1",
        )
        with pytest.raises(IdempotencyConflictError):
            _ = await store.create_or_get_job(
                PromptCommand(
                    prompt="changed",
                    idempotency_key="request-1",
                ),
                conversation_id=ConversationId(uuid4()),
                new_conversation_id=None,
                job_id=JobId(uuid4()),
                correlation_id=CorrelationId(uuid4()),
                created_at=_NOW,
                expires_at=_NOW + timedelta(minutes=15),
            )
        await store.close()

    asyncio.run(exercise())


def test__resolve_or_create_job_conversation_returns_existing_conversation(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "conversation-existing.db")
        existing_id = ConversationId(uuid4())
        _ = await store.create_conversation(existing_id, at=_NOW)
        async with store._transaction() as connection:
            resolved = await store._resolve_or_create_job_conversation(
                connection,
                conversation_id=existing_id,
                new_conversation_id=None,
                created_at=_NOW,
            )
            assert resolved == existing_id
        await store.close()

    asyncio.run(exercise())


def test__resolve_or_create_job_conversation_rejects_missing_conversation(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "conversation-missing.db")
        missing_id = ConversationId(uuid4())
        with pytest.raises(ConversationNotFoundError):
            async with store._transaction() as connection:
                _ = await store._resolve_or_create_job_conversation(
                    connection,
                    conversation_id=missing_id,
                    new_conversation_id=None,
                    created_at=_NOW,
                )
        await store.close()

    asyncio.run(exercise())


def test__resolve_or_create_job_conversation_creates_implicit_conversation(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "conversation-implicit.db")
        implicit_id = ConversationId(uuid4())
        async with store._transaction() as connection:
            resolved = await store._resolve_or_create_job_conversation(
                connection,
                conversation_id=None,
                new_conversation_id=implicit_id,
                created_at=_NOW,
            )
            assert resolved == implicit_id
        assert await store.get_conversation(implicit_id) is not None
        await store.close()

    asyncio.run(exercise())


def test__resolve_or_create_job_conversation_rejects_implicit_collision(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "conversation-collision.db")
        existing_id = ConversationId(uuid4())
        _ = await store.create_conversation(existing_id, at=_NOW)
        with pytest.raises(ValueError, match=_CONVERSATION_COLLISION_ERROR):
            async with store._transaction() as connection:
                _ = await store._resolve_or_create_job_conversation(
                    connection,
                    conversation_id=None,
                    new_conversation_id=existing_id,
                    created_at=_NOW,
                )
        await store.close()

    asyncio.run(exercise())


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


def test__has_reached_active_lease_capacity_distinguishes_below_and_at_cap(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "capacity-helper.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(
            store,
            conversation_id=conversation_id,
            key="one",
        )
        async with store._transaction() as connection:
            assert not await store._has_reached_active_lease_capacity(
                connection,
                at=_NOW,
                max_active_leases=1,
            )
        _ = await _claim_job(store)
        async with store._transaction() as connection:
            assert await store._has_reached_active_lease_capacity(
                connection,
                at=_NOW,
                max_active_leases=1,
            )
            assert not await store._has_reached_active_lease_capacity(
                connection,
                at=_NOW,
                max_active_leases=2,
            )
        await store.close()

    asyncio.run(exercise())


def test__select_eligible_job_returns_none_then_fifo_while_skipping_owner(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "candidate-helper.db")
        async with store._transaction() as connection:
            assert await store._select_eligible_job(connection, at=_NOW) is None

        conversation_a = ConversationId(uuid4())
        conversation_b = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_a, at=_NOW)
        _ = await store.create_conversation(conversation_b, at=_NOW)
        first_job = await _create_job(
            store,
            conversation_id=conversation_a,
            key="a1",
        )
        _ = await _create_job(
            store,
            conversation_id=conversation_a,
            key="a2",
        )
        first_free_job = await _create_job(
            store,
            conversation_id=conversation_b,
            key="b1",
        )
        claimed = await _claim_job(store, max_active_leases=2)
        assert claimed.record.snapshot.id == first_job
        async with store._transaction() as connection:
            candidate = await store._select_eligible_job(connection, at=_NOW)
            assert candidate is not None
            assert candidate.snapshot.id == first_free_job
        await store.close()

    asyncio.run(exercise())


def test__prepare_claim_lifecycle_transitions_queued_and_retains_recovery(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "lifecycle-helper.db")
        queued_conversation = ConversationId(uuid4())
        _ = await store.create_conversation(queued_conversation, at=_NOW)
        queued_job_id = await _create_job(
            store,
            conversation_id=queued_conversation,
            key="queued",
        )
        queued = await store.get_job_record(queued_job_id)
        assert queued is not None
        try:
            async with store._transaction() as connection:
                prepared = await store._prepare_claim_lifecycle(
                    connection,
                    queued,
                    at=_NOW,
                )
                assert prepared.lifecycle.state is JobState.LEASED
                assert prepared.version == queued.version + 1
                raise _RollbackProbeError
        except _RollbackProbeError:
            pass
        still_queued = await store.get_job_record(queued_job_id)
        assert still_queued is not None
        assert still_queued.lifecycle.state is JobState.QUEUED
        _ = await store.request_cancellation(queued_job_id, at=_NOW)

        recovery_conversation = ConversationId(uuid4())
        _ = await store.create_conversation(recovery_conversation, at=_NOW)
        recovery_job_id = await _create_job(
            store,
            conversation_id=recovery_conversation,
            key="recovery",
        )
        claimed = await _claim_job(store)
        _ = await store.transition_job(
            recovery_job_id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=1,
            event=JobEvent.SUBMISSION_STARTED,
            at=_NOW,
        )
        _ = await store.transition_job(
            recovery_job_id,
            lease_id=claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            expected_version=2,
            event=JobEvent.SUBMISSION_BECAME_UNCERTAIN,
            at=_NOW,
        )
        await store.release_lease(
            claimed.lease.id,
            execution_id=claimed.lease.execution_id,
            at=_NOW,
        )
        recovery = await store.get_job_record(recovery_job_id)
        assert recovery is not None
        async with store._transaction() as connection:
            prepared = await store._prepare_claim_lifecycle(
                connection,
                recovery,
                at=_NOW,
            )
            assert prepared == recovery
        await store.close()

    asyncio.run(exercise())


def test__acquire_conversation_ownership_succeeds_once_and_rejects_conflict(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "ownership-helper.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        job_id = await _create_job(
            store,
            conversation_id=conversation_id,
            key="one",
        )
        record = await store.get_job_record(job_id)
        assert record is not None
        execution_id = ExecutionId(uuid4())
        lease_id = LeaseId(uuid4())
        try:
            async with store._transaction() as connection:
                await store._acquire_conversation_ownership(
                    connection,
                    record=record,
                    execution_id=execution_id,
                    lease_id=lease_id,
                    at=_NOW,
                )
                with pytest.raises(RuntimeError):
                    await store._acquire_conversation_ownership(
                        connection,
                        record=record,
                        execution_id=ExecutionId(uuid4()),
                        lease_id=LeaseId(uuid4()),
                        at=_NOW,
                    )
                raise _RollbackProbeError
        except _RollbackProbeError:
            pass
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


def test__require_renewable_lease_returns_active_owned_lease(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / "renewable-success.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(store, conversation_id=conversation_id, key="one")
        claimed = await _claim_job(store)
        async with store._transaction() as connection:
            lease = await store._require_renewable_lease(
                connection,
                lease_id=claimed.lease.id,
                execution_id=claimed.lease.execution_id,
                at=_NOW + timedelta(seconds=1),
            )
            assert lease == claimed.lease
        await store.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("fault", "expected_error"),
    [
        ("wrong-owner", LeaseOwnershipError),
        ("expired", LeaseNotFoundError),
        ("backdated", LeaseHeartbeatRegressionError),
    ],
)
def test__require_renewable_lease_rejects_invalid_fence(
    tmp_path: Path,
    fault: str,
    expected_error: type[Exception],
) -> None:
    async def exercise() -> None:
        store = await _open_store(tmp_path / f"renewable-{fault}.db")
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(store, conversation_id=conversation_id, key="one")
        claimed = await _claim_job(store)
        execution_id = ExecutionId(uuid4()) if fault == "wrong-owner" else claimed.lease.execution_id
        renewal_at = (
            _NOW + _LEASE_DURATION
            if fault == "expired"
            else _NOW - timedelta(microseconds=1)
            if fault == "backdated"
            else _NOW
        )
        with pytest.raises(expected_error):
            async with store._transaction() as connection:
                _ = await store._require_renewable_lease(
                    connection,
                    lease_id=claimed.lease.id,
                    execution_id=execution_id,
                    at=renewal_at,
                )
        await store.close()

    asyncio.run(exercise())


def test__store_lease_renewal_updates_lease_and_execution_atomically(
    tmp_path: Path,
) -> None:
    async def exercise(path: Path) -> ClaimedJob:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(store, conversation_id=conversation_id, key="one")
        claimed = await _claim_job(store)
        heartbeat_at = _NOW + timedelta(seconds=1)
        async with store._transaction() as connection:
            await store._store_lease_renewal(
                connection,
                lease=claimed.lease,
                heartbeat_at=heartbeat_at,
                expires_at=heartbeat_at + _LEASE_DURATION,
            )
        await store.close()
        return claimed

    path = tmp_path / "store-renewal-success.db"
    claimed = asyncio.run(exercise(path))
    heartbeat_text = (_NOW + timedelta(seconds=1)).isoformat(timespec="microseconds")

    assert _query_rows(
        path,
        "SELECT heartbeat_at FROM leases WHERE id = ?",
        (str(claimed.lease.id),),
    ) == [(heartbeat_text,)]
    assert _query_rows(
        path,
        "SELECT heartbeat_at FROM executions WHERE execution_id = ?",
        (str(claimed.lease.execution_id),),
    ) == [(heartbeat_text,)]


def test__store_lease_renewal_rolls_back_when_execution_is_missing(
    tmp_path: Path,
) -> None:
    async def initialize(path: Path) -> ClaimedJob:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(store, conversation_id=conversation_id, key="one")
        claimed = await _claim_job(store)
        await store.close()
        return claimed

    path = tmp_path / "store-renewal-rollback.db"
    claimed = asyncio.run(initialize(path))
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            "DELETE FROM executions WHERE execution_id = ?",
            (str(claimed.lease.execution_id),),
        )

    async def renew() -> None:
        store = await _open_store(path)
        with pytest.raises(LeaseOwnershipError):
            async with store._transaction() as connection:
                await store._store_lease_renewal(
                    connection,
                    lease=claimed.lease,
                    heartbeat_at=_NOW + timedelta(seconds=1),
                    expires_at=_NOW + _LEASE_DURATION,
                )
        await store.close()

    asyncio.run(renew())

    assert _query_rows(
        path,
        "SELECT heartbeat_at FROM leases WHERE id = ?",
        (str(claimed.lease.id),),
    ) == [(_NOW.isoformat(timespec="microseconds"),)]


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
    assert row[2] == _EXPECTED_RELEASED_EXECUTION_OUTCOME


def test__release_conversation_ownership_releases_owned_claim(
    tmp_path: Path,
) -> None:
    async def exercise(path: Path) -> tuple[ConversationId, ClaimedJob]:
        store, conversation_id, claimed = await _open_store_with_claim(path)
        async with store._transaction() as connection:
            await store._release_conversation_ownership(
                connection,
                lease=claimed.lease,
                at=_NOW + timedelta(seconds=1),
            )
        await store.close()
        return conversation_id, claimed

    path = tmp_path / "release-ownership-success.db"
    conversation_id, _ = asyncio.run(exercise(path))

    assert _query_rows(
        path,
        """
        SELECT owner_execution_id, owner_lease_id
        FROM conversations WHERE id = ?
        """,
        (str(conversation_id),),
    ) == [(None, None)]


def test__release_conversation_ownership_rejects_missing_ownership(
    tmp_path: Path,
) -> None:
    async def initialize(path: Path) -> tuple[ConversationId, ClaimedJob]:
        store, conversation_id, claimed = await _open_store_with_claim(path)
        await store.close()
        return conversation_id, claimed

    path = tmp_path / "release-ownership-conflict.db"
    conversation_id, claimed = asyncio.run(initialize(path))
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            """
            UPDATE conversations
            SET owner_execution_id = NULL, owner_lease_id = NULL
            WHERE id = ?
            """,
            (str(conversation_id),),
        )

    async def release() -> None:
        store = await _open_store(path)
        with pytest.raises(LeaseOwnershipError):
            async with store._transaction() as connection:
                await store._release_conversation_ownership(
                    connection,
                    lease=claimed.lease,
                    at=_NOW + timedelta(seconds=1),
                )
        await store.close()

    asyncio.run(release())


def test__finish_execution_stores_terminal_outcome(tmp_path: Path) -> None:
    async def exercise(path: Path) -> ClaimedJob:
        store, _, claimed = await _open_store_with_claim(path)
        async with store._transaction() as connection:
            await store._finish_execution(
                connection,
                lease=claimed.lease,
                at=_NOW + timedelta(seconds=1),
                execution_outcome=_EXPECTED_RELEASED_EXECUTION_OUTCOME,
            )
        await store.close()
        return claimed

    path = tmp_path / "finish-execution-success.db"
    claimed = asyncio.run(exercise(path))

    assert _query_rows(
        path,
        "SELECT outcome, finished_at FROM executions WHERE execution_id = ?",
        (str(claimed.lease.execution_id),),
    ) == [
        (
            _EXPECTED_RELEASED_EXECUTION_OUTCOME,
            (_NOW + timedelta(seconds=1)).isoformat(timespec="microseconds"),
        ),
    ]


def test__finish_execution_rejects_missing_active_execution(
    tmp_path: Path,
) -> None:
    async def initialize(path: Path) -> ClaimedJob:
        store, _, claimed = await _open_store_with_claim(path)
        await store.close()
        return claimed

    path = tmp_path / "finish-execution-missing.db"
    claimed = asyncio.run(initialize(path))
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            "DELETE FROM executions WHERE execution_id = ?",
            (str(claimed.lease.execution_id),),
        )

    async def finish() -> None:
        store = await _open_store(path)
        with pytest.raises(LeaseOwnershipError):
            async with store._transaction() as connection:
                await store._finish_execution(
                    connection,
                    lease=claimed.lease,
                    at=_NOW + timedelta(seconds=1),
                    execution_outcome=_EXPECTED_RELEASED_EXECUTION_OUTCOME,
                )
        await store.close()

    asyncio.run(finish())


def test__delete_finalized_lease_deletes_owned_lease(tmp_path: Path) -> None:
    async def exercise(path: Path) -> ClaimedJob:
        store, _, claimed = await _open_store_with_claim(path)
        async with store._transaction() as connection:
            await store._delete_finalized_lease(connection, claimed.lease)
        await store.close()
        return claimed

    path = tmp_path / "delete-lease-success.db"
    claimed = asyncio.run(exercise(path))

    assert _query_rows(
        path,
        "SELECT COUNT(*) FROM leases WHERE id = ?",
        (str(claimed.lease.id),),
    ) == [(0,)]


def test__delete_finalized_lease_rejects_missing_lease(tmp_path: Path) -> None:
    async def initialize(path: Path) -> ClaimedJob:
        store, _, claimed = await _open_store_with_claim(path)
        await store.close()
        return claimed

    path = tmp_path / "delete-lease-missing.db"
    claimed = asyncio.run(initialize(path))
    with closing(sqlite3.connect(path)) as connection, connection:
        _ = connection.execute(
            "DELETE FROM leases WHERE id = ?",
            (str(claimed.lease.id),),
        )

    async def delete() -> None:
        store = await _open_store(path)
        with pytest.raises(LeaseNotFoundError):
            async with store._transaction() as connection:
                await store._delete_finalized_lease(
                    connection,
                    claimed.lease,
                )
        await store.close()

    asyncio.run(delete())


def test__finalize_execution_and_release_claim_commits_all_effects(
    tmp_path: Path,
) -> None:
    async def exercise(path: Path) -> tuple[ConversationId, ClaimedJob]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(
            store,
            conversation_id=conversation_id,
            key="one",
        )
        claimed = await _claim_job(store)
        async with store._transaction() as connection:
            await store._finalize_execution_and_release_claim(
                connection,
                claimed.lease,
                _NOW + timedelta(seconds=1),
                execution_outcome=_EXPECTED_RELEASED_EXECUTION_OUTCOME,
            )
        await store.close()
        return conversation_id, claimed

    path = tmp_path / "finalize-helper.db"
    conversation_id, claimed = asyncio.run(exercise(path))

    assert _query_rows(
        path,
        "SELECT COUNT(*) FROM leases WHERE id = ?",
        (str(claimed.lease.id),),
    ) == [(0,)]
    assert _query_rows(
        path,
        """
        SELECT owner_execution_id, owner_lease_id
        FROM conversations WHERE id = ?
        """,
        (str(conversation_id),),
    ) == [(None, None)]
    assert _query_rows(
        path,
        "SELECT outcome, finished_at FROM executions WHERE execution_id = ?",
        (str(claimed.lease.execution_id),),
    ) == [
        (
            _EXPECTED_RELEASED_EXECUTION_OUTCOME,
            (_NOW + timedelta(seconds=1)).isoformat(timespec="microseconds"),
        )
    ]


@pytest.mark.parametrize(
    "fault",
    ["backdated", "missing-ownership", "missing-execution", "missing-lease"],
)
def test__finalize_execution_and_release_claim_rolls_back_partial_effects(
    tmp_path: Path,
    fault: str,
) -> None:
    async def initialize(path: Path) -> tuple[ConversationId, ClaimedJob]:
        store = await _open_store(path)
        conversation_id = ConversationId(uuid4())
        _ = await store.create_conversation(conversation_id, at=_NOW)
        _ = await _create_job(
            store,
            conversation_id=conversation_id,
            key="one",
        )
        claimed = await _claim_job(store)
        if fault == "backdated":
            _ = await store.renew_lease(
                claimed.lease.id,
                execution_id=claimed.lease.execution_id,
                at=_NOW + timedelta(seconds=5),
                lease_duration=_LEASE_DURATION,
            )
            renewed = claimed.lease.model_copy(
                update={"heartbeat_at": _NOW + timedelta(seconds=5)},
            )
            claimed = claimed.model_copy(update={"lease": renewed})
        await store.close()
        return conversation_id, claimed

    path = tmp_path / f"finalize-{fault}.db"
    conversation_id, claimed = asyncio.run(initialize(path))
    with closing(sqlite3.connect(path)) as connection, connection:
        if fault == "missing-ownership":
            _ = connection.execute(
                """
                UPDATE conversations
                SET owner_execution_id = NULL, owner_lease_id = NULL
                WHERE id = ?
                """,
                (str(conversation_id),),
            )
        elif fault == "missing-execution":
            _ = connection.execute(
                "DELETE FROM executions WHERE execution_id = ?",
                (str(claimed.lease.execution_id),),
            )
        elif fault == "missing-lease":
            _ = connection.execute(
                "DELETE FROM leases WHERE id = ?",
                (str(claimed.lease.id),),
            )

    async def finalize() -> None:
        store = await _open_store(path)
        expected_error = (
            LeaseHeartbeatRegressionError
            if fault == "backdated"
            else LeaseNotFoundError
            if fault == "missing-lease"
            else LeaseOwnershipError
        )
        with pytest.raises(expected_error):
            async with store._transaction() as connection:
                await store._finalize_execution_and_release_claim(
                    connection,
                    claimed.lease,
                    _NOW + timedelta(seconds=4),
                    execution_outcome=_EXPECTED_RELEASED_EXECUTION_OUTCOME,
                )
        await store.close()

    asyncio.run(finalize())

    ownership = _query_rows(
        path,
        """
        SELECT owner_execution_id, owner_lease_id
        FROM conversations WHERE id = ?
        """,
        (str(conversation_id),),
    )
    if fault == "missing-ownership":
        assert ownership == [(None, None)]
    else:
        assert ownership == [
            (str(claimed.lease.execution_id), str(claimed.lease.id)),
        ]
    execution = _query_rows(
        path,
        "SELECT outcome, finished_at FROM executions WHERE execution_id = ?",
        (str(claimed.lease.execution_id),),
    )
    if fault == "missing-execution":
        assert execution == []
    else:
        assert execution == [("ACTIVE", None)]
    lease_count = _query_rows(
        path,
        "SELECT COUNT(*) FROM leases WHERE id = ?",
        (str(claimed.lease.id),),
    )
    assert lease_count == ([(0,)] if fault == "missing-lease" else [(1,)])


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
        with closing(sqlite3.connect(path)) as connection, connection:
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
            (2, _EXPECTED_RELEASED_EXECUTION_OUTCOME),
        ]
        assert all(row[2] is not None for row in history)

    asyncio.run(exercise())


def test_resume_login_required_jobs_restores_provenance_in_queue_order(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        path: Path = tmp_path / "resume.db"
        store: SQLiteOrchestrationStore = await _open_store(path)
        first_conversation: ConversationId = ConversationId(uuid4())
        second_conversation: ConversationId = ConversationId(uuid4())
        _ = await store.create_conversation(first_conversation, at=_NOW)
        _ = await store.create_conversation(second_conversation, at=_NOW)
        first: JobId = await _create_login_required_job(
            store,
            conversation_id=first_conversation,
            key="first",
            after_submission=False,
        )
        second: JobId = await _create_login_required_job(
            store,
            conversation_id=second_conversation,
            key="second",
            after_submission=True,
        )
        resumed_at: datetime = _NOW + timedelta(seconds=1)

        resumed: tuple[JobId, ...] = await store.resume_login_required_jobs(at=resumed_at)

        assert resumed == (first, second)
        first_record = await store.get_job_record(first)
        second_record = await store.get_job_record(second)
        assert first_record is not None
        assert second_record is not None
        assert first_record.snapshot.state is JobState.QUEUED
        assert second_record.snapshot.state is JobState.GENERATING
        assert first_record.lifecycle.resume_state is None
        assert second_record.lifecycle.resume_state is None
        assert first_record.snapshot.updated_at == resumed_at
        assert second_record.snapshot.updated_at == resumed_at
        await store.close()

    asyncio.run(exercise())


def test_resume_login_required_jobs_is_namespaced_and_skips_other_states(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        path: Path = tmp_path / "namespaces.db"
        selected: SQLiteOrchestrationStore = await _open_store(path, "selected")
        other: SQLiteOrchestrationStore = await _open_store(path, "other")
        selected_conversation: ConversationId = ConversationId(uuid4())
        other_conversation: ConversationId = ConversationId(uuid4())
        _ = await selected.create_conversation(selected_conversation, at=_NOW)
        _ = await other.create_conversation(other_conversation, at=_NOW)
        queued: JobId = await _create_job(
            selected,
            conversation_id=selected_conversation,
            key="queued",
        )
        blocked: JobId = await _create_login_required_job(
            other,
            conversation_id=other_conversation,
            key="blocked",
            after_submission=False,
        )

        assert await selected.resume_login_required_jobs(at=_NOW + timedelta(seconds=1)) == ()
        queued_snapshot = await selected.get_job(queued)
        blocked_snapshot = await other.get_job(blocked)
        assert queued_snapshot is not None
        assert blocked_snapshot is not None
        assert queued_snapshot.state is JobState.QUEUED
        assert blocked_snapshot.state is JobState.LOGIN_REQUIRED
        await selected.close()
        await other.close()

    asyncio.run(exercise())


def test_resume_login_required_jobs_rolls_back_all_updates(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        path: Path = tmp_path / "rollback.db"
        store: SQLiteOrchestrationStore = await _open_store(path)
        conversation_ids: tuple[ConversationId, ConversationId] = (
            ConversationId(uuid4()),
            ConversationId(uuid4()),
        )
        for conversation_id in conversation_ids:
            _ = await store.create_conversation(conversation_id, at=_NOW)
        first: JobId = await _create_login_required_job(
            store,
            conversation_id=conversation_ids[0],
            key="first",
            after_submission=False,
        )
        second: JobId = await _create_login_required_job(
            store,
            conversation_id=conversation_ids[1],
            key="second",
            after_submission=False,
        )
        with closing(sqlite3.connect(path)) as connection:
            _ = connection.execute(
                f"""
                CREATE TRIGGER reject_second_resume
                BEFORE UPDATE ON jobs
                WHEN OLD.id = '{second}' AND OLD.state = 'LOGIN_REQUIRED'
                BEGIN
                    SELECT RAISE(ABORT, 'forced resume failure');
                END
                """
            )
            connection.commit()

        with pytest.raises(aiosqlite.Error):
            _ = await store.resume_login_required_jobs(at=_NOW + timedelta(seconds=1))

        first_snapshot = await store.get_job(first)
        second_snapshot = await store.get_job(second)
        assert first_snapshot is not None
        assert second_snapshot is not None
        assert first_snapshot.state is JobState.LOGIN_REQUIRED
        assert second_snapshot.state is JobState.LOGIN_REQUIRED
        await store.close()

    asyncio.run(exercise())


def test_resume_login_required_jobs_is_atomic_across_connections(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        path: Path = tmp_path / "concurrent-resume.db"
        first_store: SQLiteOrchestrationStore = await _open_store(path)
        second_store: SQLiteOrchestrationStore = await _open_store(path)
        conversation_ids: tuple[ConversationId, ConversationId] = (
            ConversationId(uuid4()),
            ConversationId(uuid4()),
        )
        for conversation_id in conversation_ids:
            _ = await first_store.create_conversation(conversation_id, at=_NOW)
        expected: tuple[JobId, JobId] = (
            await _create_login_required_job(
                first_store,
                conversation_id=conversation_ids[0],
                key="first",
                after_submission=False,
            ),
            await _create_login_required_job(
                first_store,
                conversation_id=conversation_ids[1],
                key="second",
                after_submission=False,
            ),
        )

        outcomes: list[tuple[JobId, ...]] = list(
            await asyncio.gather(
                first_store.resume_login_required_jobs(at=_NOW + timedelta(seconds=1)),
                second_store.resume_login_required_jobs(at=_NOW + timedelta(seconds=1)),
            )
        )

        assert sorted(outcomes, key=len) == [(), expected]
        await first_store.close()
        await second_store.close()

    asyncio.run(exercise())
