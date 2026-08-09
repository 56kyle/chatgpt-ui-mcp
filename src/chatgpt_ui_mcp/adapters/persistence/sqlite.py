"""Module containing SQLite orchestration persistence for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import asynccontextmanager
from contextlib import suppress
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import Literal
from typing import cast
from typing import final
from uuid import UUID

import aiosqlite

from chatgpt_ui_mcp.adapters.persistence.exceptions import IncompatibleMigrationHistoryError
from chatgpt_ui_mcp.adapters.persistence.exceptions import InvalidCompletionEventError
from chatgpt_ui_mcp.adapters.persistence.exceptions import InvalidConversationModeError
from chatgpt_ui_mcp.adapters.persistence.exceptions import LeaseHeartbeatRegressionError
from chatgpt_ui_mcp.adapters.persistence.exceptions import MigrationError
from chatgpt_ui_mcp.adapters.persistence.exceptions import MigrationExecutionError
from chatgpt_ui_mcp.adapters.persistence.exceptions import StorageUnavailableError
from chatgpt_ui_mcp.adapters.persistence.exceptions import StoreNotOpenError
from chatgpt_ui_mcp.application.exceptions import ConversationNotFoundError
from chatgpt_ui_mcp.application.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.application.exceptions import JobNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseNotFoundError
from chatgpt_ui_mcp.application.exceptions import LeaseOwnershipError
from chatgpt_ui_mcp.application.exceptions import OptimisticConcurrencyError
from chatgpt_ui_mcp.application.models import ClaimedJob
from chatgpt_ui_mcp.application.models import Conversation
from chatgpt_ui_mcp.application.models import CreateJobResult
from chatgpt_ui_mcp.application.models import JobLease
from chatgpt_ui_mcp.application.models import JobRecord
from chatgpt_ui_mcp.application.models import JobSnapshot
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.application.models import PromptResult
from chatgpt_ui_mcp.application.models import command_fingerprint
from chatgpt_ui_mcp.orchestration.conversations import ConversationWriteOwnership
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import JobEvent
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.orchestration.jobs import transition


if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from collections.abc import Sequence
    from sqlite3 import Row
    from types import TracebackType

    from typing_extensions import Self


_MIGRATIONS_DIRECTORY = Path(__file__).parent / "migrations"
_MIGRATION_SUFFIX = ".sql"
_MANAGED_TABLE_NAMES: frozenset[str] = frozenset(
    {"schema_migrations", "conversations", "jobs", "leases", "executions", "results"}
)
_REQUIRED_MIGRATION_HISTORY_COLUMNS: frozenset[str] = frozenset({"version", "name", "checksum", "applied_at"})
_REQUIRED_VERSION_ONE_TABLE_COLUMNS: MappingProxyType[str, frozenset[str]] = MappingProxyType(
    {
        "schema_migrations": frozenset({"version", "name", "checksum", "applied_at"}),
        "conversations": frozenset(
            {"namespace", "id", "created_at", "updated_at", "version", "owner_execution_id", "owner_lease_id"}
        ),
        "jobs": frozenset(
            {
                "queue_sequence",
                "namespace",
                "id",
                "conversation_id",
                "correlation_id",
                "prompt",
                "idempotency_key",
                "command_fingerprint",
                "state",
                "resume_state",
                "submission_confirmed",
                "generation_started_at",
                "cancellation_requested_at",
                "failure_code",
                "created_at",
                "updated_at",
                "expires_at",
                "version",
            }
        ),
        "leases": frozenset(
            {"namespace", "id", "job_id", "execution_id", "acquired_at", "heartbeat_at", "expires_at"}
        ),
        "executions": frozenset(
            {
                "namespace",
                "execution_id",
                "job_id",
                "lease_id",
                "attempt",
                "started_at",
                "heartbeat_at",
                "finished_at",
                "outcome",
            }
        ),
        "results": frozenset(
            {"namespace", "job_id", "conversation_id", "response", "response_fingerprint", "completed_at"}
        ),
    }
)
_REQUIRED_VERSION_ONE_PRIMARY_KEYS: MappingProxyType[str, tuple[str, ...]] = MappingProxyType(
    {
        "schema_migrations": ("version",),
        "conversations": ("namespace", "id"),
        "jobs": ("queue_sequence",),
        "leases": ("namespace", "id"),
        "executions": ("namespace", "execution_id"),
        "results": ("namespace", "job_id"),
    }
)
_REQUIRED_VERSION_ONE_INDEXES: MappingProxyType[str, tuple[str, tuple[str, ...]]] = MappingProxyType(
    {
        "jobs_eligible_queue": ("jobs", ("namespace", "state", "queue_sequence")),
        "jobs_conversation_queue": ("jobs", ("namespace", "conversation_id", "queue_sequence")),
        "leases_expiry": ("leases", ("namespace", "expires_at")),
        "executions_job_history": ("executions", ("namespace", "job_id", "attempt")),
    }
)
_DEFAULT_BUSY_TIMEOUT = timedelta(seconds=5)
_CLAIMABLE_RECOVERY_STATES = (
    JobState.LEASED,
    JobState.SUBMISSION_UNCERTAIN,
    JobState.GENERATING,
    JobState.STABILIZING,
    JobState.CANCEL_REQUESTED,
)
_ExecutionOutcome = Literal["RELEASED", "COMPLETED", "LEASE_EXPIRED"]
_RELEASED_EXECUTION_OUTCOME: _ExecutionOutcome = "RELEASED"
_COMPLETED_EXECUTION_OUTCOME: _ExecutionOutcome = "COMPLETED"
_EXPIRED_EXECUTION_OUTCOME: _ExecutionOutcome = "LEASE_EXPIRED"


def _encode_utc_timestamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    if value.utcoffset() != timedelta(0):
        raise ValueError("timestamps must use UTC")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _decode_utc_timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed: datetime = datetime.fromisoformat(value)
    except ValueError as error:
        raise RuntimeError("stored timestamp is not valid ISO 8601 text") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RuntimeError("stored timestamps must be timezone-aware")
    if parsed.utcoffset() != timedelta(0):
        raise RuntimeError("stored timestamps must use UTC")
    return parsed.astimezone(timezone.utc)


def _job_id(value: str) -> JobId:
    return JobId(UUID(value))


def _conversation_id(value: str) -> ConversationId:
    return ConversationId(UUID(value))


def _execution_id(value: str) -> ExecutionId:
    return ExecutionId(UUID(value))


def _lease_id(value: str) -> LeaseId:
    return LeaseId(UUID(value))


def _correlation_id(value: str) -> CorrelationId:
    return CorrelationId(UUID(value))


def _row_value(row: Row, column: str) -> object:
    return cast("object", row[column])


def _row_text(row: Row, column: str) -> str:
    value: object = _row_value(row, column)
    if not isinstance(value, str):
        raise RuntimeError(f"stored {column} must be text")
    return value


def _row_optional_text(row: Row, column: str) -> str | None:
    value: object = _row_value(row, column)
    if value is None or isinstance(value, str):
        return value
    raise RuntimeError(f"stored {column} must be text or null")


def _row_integer(row: Row, column: str) -> int:
    value: object = _row_value(row, column)
    if not isinstance(value, int):
        raise RuntimeError(f"stored {column} must be an integer")
    return value


async def _fetch_all(
    connection: aiosqlite.Connection,
    sql: str,
    parameters: tuple[object, ...] = (),
) -> list[Row]:
    return list(await connection.execute_fetchall(sql, parameters))


@final
class SQLiteOrchestrationStore:
    """Persist orchestration operations in one namespaced SQLite database."""

    def __init__(
        self,
        path: Path,
        *,
        namespace: str,
        busy_timeout: timedelta = _DEFAULT_BUSY_TIMEOUT,
    ) -> None:
        """Configure one namespaced database without opening it."""
        if not namespace.strip():
            raise ValueError("namespace cannot be blank")
        if busy_timeout < timedelta(0):
            raise ValueError("busy_timeout cannot be negative")
        self._path: Path = path
        self._namespace: str = namespace
        self._busy_timeout: timedelta = busy_timeout
        self._connection: aiosqlite.Connection | None = None
        self._operation_lock: asyncio.Lock = asyncio.Lock()

    async def __aenter__(self) -> Self:
        """Open and return this store."""
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close this store after context-manager use."""
        await self.close()

    async def open(self) -> None:
        """Open the database and configure connection-local safety settings."""
        async with self._operation_lock:
            if self._connection is not None:
                return
            connection: aiosqlite.Connection | None = None
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                connection = await aiosqlite.connect(
                    self._path,
                    isolation_level=None,
                )
                connection.row_factory = aiosqlite.Row
                _ = await connection.execute("PRAGMA foreign_keys = ON")
                _ = await connection.execute("PRAGMA journal_mode = WAL")
                timeout_ms: int = int(self._busy_timeout.total_seconds() * 1000)
                _ = await connection.execute(f"PRAGMA busy_timeout = {timeout_ms:d}")
            except (OSError, aiosqlite.Error) as error:
                if connection is not None:
                    with suppress(OSError, aiosqlite.Error):
                        await connection.close()
                raise StorageUnavailableError("local SQLite storage could not be opened") from error
            except BaseException:
                if connection is not None:
                    await connection.close()
                raise
            self._connection = connection
    async def close(self) -> None:
        """Close the owned database connection idempotently."""
        async with self._operation_lock:
            connection: aiosqlite.Connection | None = self._connection
            self._connection = None
            if connection is not None:
                await connection.close()

    async def migrate(self) -> None:
        """Apply the contiguous embedded migration set transactionally."""
        try:
            migrations: list[tuple[int, str, str, str]] = self._load_migrations()
            async with self._transaction() as connection:
                applied: list[Row] = await self._read_validated_migration_history(connection)
                self._verify_applied_migrations(applied, migrations)
                applied_count: int = len(applied)
                await self._validate_applied_managed_schema(connection, applied_count=applied_count)
                for version, name, checksum, sql in migrations[applied_count:]:
                    for statement in _sql_statements(sql):
                        _ = await connection.execute(statement)
                    _ = await connection.execute(
                        """
                        INSERT INTO schema_migrations (version, name, checksum, applied_at)
                        VALUES (?, ?, ?, ?)
                        """,
                        (version, name, checksum, _encode_utc_timestamp(datetime.now(timezone.utc))),
                    )
        except MigrationError:
            raise
        except (OSError, aiosqlite.Error) as error:
            raise MigrationExecutionError("SQLite schema migration failed") from error

    async def create_conversation(
        self,
        conversation_id: ConversationId,
        *,
        at: datetime,
    ) -> Conversation:
        """Create one conversation, returning the existing value idempotently."""
        timestamp: str = _encode_utc_timestamp(at)
        async with self._transaction() as connection:
            _ = await connection.execute(
                """
                INSERT INTO conversations (namespace, id, created_at, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (namespace, id) DO NOTHING
                """,
                (self._namespace, str(conversation_id), timestamp, timestamp),
            )
            row: Row | None = await self._conversation_row(connection, conversation_id)
            if row is None:
                raise RuntimeError("conversation insert did not produce a row")
            return self._conversation_from_row(row)

    async def get_conversation(
        self,
        conversation_id: ConversationId,
    ) -> Conversation | None:
        """Return a conversation when it exists."""
        async with self._read_connection() as connection:
            row: Row | None = await self._conversation_row(connection, conversation_id)
            return None if row is None else self._conversation_from_row(row)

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
        """Create a job or return the matching idempotent job atomically."""
        if (conversation_id is None) == (new_conversation_id is None):
            raise InvalidConversationModeError("exactly one of conversation_id or new_conversation_id is required")
        fingerprint: str = command_fingerprint(command, conversation_id)
        async with self._transaction() as connection:
            existing: CreateJobResult | None = await self._find_idempotent_job(
                connection,
                command=command,
                fingerprint=fingerprint,
            )
            if existing is not None:
                return existing
            resolved_conversation_id: ConversationId = await self._resolve_or_create_job_conversation(
                connection,
                conversation_id=conversation_id,
                new_conversation_id=new_conversation_id,
                created_at=created_at,
            )
            await self._insert_job(
                connection,
                command=command,
                conversation_id=resolved_conversation_id,
                job_id=job_id,
                correlation_id=correlation_id,
                fingerprint=fingerprint,
                created_at=created_at,
                expires_at=expires_at,
            )
            return await self._hydrate_job_creation(connection, job_id)

    async def get_job(self, job_id: JobId) -> JobSnapshot | None:
        """Return the public view for an existing job."""
        record: JobRecord | None = await self.get_job_record(job_id)
        return None if record is None else record.snapshot

    async def get_job_record(self, job_id: JobId) -> JobRecord | None:
        """Return validated durable job data."""
        async with self._read_connection() as connection:
            row: Row | None = await self._job_row(connection, job_id)
            return None if row is None else self._job_record_from_row(row)

    async def get_result(self, job_id: JobId) -> PromptResult | None:
        """Return a completed result when stored."""
        async with self._read_connection() as connection:
            rows: list[Row] = await _fetch_all(
                connection,
                "SELECT * FROM results WHERE namespace = ? AND job_id = ?",
                (self._namespace, str(job_id)),
            )
            return None if not rows else self._result_from_row(rows[0])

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
        """Apply one authoritative optimistic job transition."""
        async with self._transaction() as connection:
            _ = await self._require_active_fence(
                connection,
                job_id=job_id,
                lease_id=lease_id,
                execution_id=execution_id,
                at=at,
            )
            row: Row = await self._require_job_row(connection, job_id)
            record: JobRecord = self._job_record_from_row(row)
            if record.version != expected_version:
                raise OptimisticConcurrencyError(job_id, expected_version, record.version)
            lifecycle: JobLifecycle = transition(record.lifecycle, event, at=at)
            await self._update_job_lifecycle(connection, record, lifecycle, at)
            updated: Row = await self._require_job_row(connection, job_id)
            return self._job_record_from_row(updated).snapshot

    async def request_cancellation(
        self,
        job_id: JobId,
        *,
        at: datetime,
    ) -> JobSnapshot:
        """Apply an idempotent cancellation request."""
        async with self._transaction() as connection:
            row: Row = await self._require_job_row(connection, job_id)
            record: JobRecord = self._job_record_from_row(row)
            lifecycle: JobLifecycle = transition(
                record.lifecycle,
                JobEvent.CANCELLATION_REQUESTED,
                at=at,
            )
            if lifecycle == record.lifecycle:
                return record.snapshot
            await self._update_job_lifecycle(connection, record, lifecycle, at)
            updated: Row = await self._require_job_row(connection, job_id)
            return self._job_record_from_row(updated).snapshot

    async def claim_next_eligible_job(
        self,
        *,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        at: datetime,
        lease_duration: timedelta,
        max_active_leases: int,
    ) -> ClaimedJob | None:
        """Atomically claim the oldest queued job whose conversation is free."""
        if max_active_leases < 1:
            raise ValueError("max_active_leases must be positive")
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        async with self._transaction() as connection:
            at_capacity: bool = await self._has_reached_active_lease_capacity(
                connection,
                at=at,
                max_active_leases=max_active_leases,
            )
            if at_capacity:
                return None
            record: JobRecord | None = await self._select_eligible_job(
                connection,
                at=at,
            )
            if record is None:
                return None
            record = await self._prepare_claim_lifecycle(connection, record, at=at)
            expires_at: datetime = at + lease_duration
            await self._insert_claim_lease(
                connection,
                record=record,
                execution_id=execution_id,
                lease_id=lease_id,
                acquired_at=at,
                expires_at=expires_at,
            )
            await self._insert_execution_attempt(
                connection,
                record=record,
                execution_id=execution_id,
                lease_id=lease_id,
                started_at=at,
            )
            await self._acquire_conversation_ownership(
                connection,
                record=record,
                execution_id=execution_id,
                lease_id=lease_id,
                at=at,
            )
            return await self._assemble_claimed_job(
                connection,
                record=record,
                execution_id=execution_id,
                lease_id=lease_id,
                acquired_at=at,
                expires_at=expires_at,
            )

    async def renew_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
        lease_duration: timedelta,
    ) -> JobLease:
        """Renew a non-expired lease with exact execution fencing."""
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        async with self._transaction() as connection:
            lease: JobLease = await self._require_renewable_lease(
                connection,
                lease_id=lease_id,
                execution_id=execution_id,
                at=at,
            )
            expires_at: datetime = at + lease_duration
            await self._store_lease_renewal(
                connection,
                lease=lease,
                heartbeat_at=at,
                expires_at=expires_at,
            )
            return JobLease(
                id=lease.id,
                job_id=lease.job_id,
                execution_id=lease.execution_id,
                acquired_at=lease.acquired_at,
                heartbeat_at=at,
                expires_at=expires_at,
            )

    async def release_lease(
        self,
        lease_id: LeaseId,
        *,
        execution_id: ExecutionId,
        at: datetime,
    ) -> None:
        """Release a lease and matching conversation ownership atomically."""
        async with self._transaction() as connection:
            stored_lease: JobLease = self._lease_from_row(await self._require_lease_row(connection, lease_id))
            lease: JobLease = await self._require_active_fence(
                connection,
                job_id=stored_lease.job_id,
                lease_id=lease_id,
                execution_id=execution_id,
                at=at,
            )
            await self._finalize_execution_and_release_claim(
                connection,
                lease,
                at,
                execution_outcome=_RELEASED_EXECUTION_OUTCOME,
            )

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
        """Store result, transition, and release ownership atomically."""
        if event not in {
            JobEvent.COMPLETION_CONFIRMED,
            JobEvent.RECONCILED_PROMPT_FOUND_COMPLETE,
        }:
            raise InvalidCompletionEventError("event must be a completion-producing event")
        async with self._transaction() as connection:
            lease: JobLease = await self._require_active_fence(
                connection,
                job_id=job_id,
                lease_id=lease_id,
                execution_id=execution_id,
                at=at,
            )
            row: Row = await self._require_job_row(connection, job_id)
            record: JobRecord = self._job_record_from_row(row)
            if record.version != expected_version:
                raise OptimisticConcurrencyError(job_id, expected_version, record.version)
            lifecycle: JobLifecycle = transition(
                record.lifecycle,
                event,
                at=at,
            )
            result: PromptResult = PromptResult(
                job_id=job_id,
                conversation_id=record.snapshot.conversation_id,
                response=response,
                completed_at=at,
            )
            await self._store_completion_result(
                connection,
                result=result,
                response_fingerprint=response_fingerprint,
            )
            await self._update_job_lifecycle(connection, record, lifecycle, at)
            await self._finalize_execution_and_release_claim(
                connection,
                lease,
                at,
                execution_outcome=_COMPLETED_EXECUTION_OUTCOME,
            )
            return result

    async def expire_due_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Expire unleased due jobs in durable queue order."""
        expired: list[JobId] = []
        async with self._transaction() as connection:
            rows: list[Row] = await _fetch_all(
                connection,
                """
                SELECT j.* FROM jobs AS j
                WHERE j.namespace = ?
                  AND j.expires_at <= ?
                  AND j.state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED')
                  AND NOT EXISTS (
                      SELECT 1 FROM leases AS l
                      WHERE l.namespace = j.namespace AND l.job_id = j.id
                  )
                ORDER BY j.queue_sequence
                """,
                (self._namespace, _encode_utc_timestamp(at)),
            )
            for row in rows:
                record: JobRecord = self._job_record_from_row(row)
                lifecycle: JobLifecycle = transition(
                    record.lifecycle,
                    JobEvent.JOB_EXPIRED,
                    at=at,
                )
                await self._update_job_lifecycle(connection, record, lifecycle, at)
                expired.append(record.snapshot.id)
        return tuple(expired)

    async def recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Recover all expired leases using submission-aware transitions."""
        try:
            return await self._recover_expired_leases(at=at)
        except (OSError, aiosqlite.Error) as error:
            raise StorageUnavailableError("local SQLite recovery failed") from error

    async def _recover_expired_leases(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        recovered: list[JobId] = []
        async with self._transaction() as connection:
            rows: list[Row] = await _fetch_all(
                connection,
                """
                SELECT l.* FROM leases AS l
                JOIN jobs AS j
                  ON j.namespace = l.namespace AND j.id = l.job_id
                WHERE l.namespace = ? AND l.expires_at <= ?
                ORDER BY j.queue_sequence
                """,
                (self._namespace, _encode_utc_timestamp(at)),
            )
            for row in rows:
                lease: JobLease = self._lease_from_row(row)
                job_row: Row = await self._require_job_row(connection, lease.job_id)
                record: JobRecord = self._job_record_from_row(job_row)
                event: JobEvent | None = _recovery_event(record.lifecycle)
                if event is not None:
                    lifecycle: JobLifecycle = transition(record.lifecycle, event, at=at)
                    await self._update_job_lifecycle(connection, record, lifecycle, at)
                await self._finalize_execution_and_release_claim(
                    connection,
                    lease,
                    at,
                    execution_outcome=_EXPIRED_EXECUTION_OUTCOME,
                )
                recovered.append(lease.job_id)
        return tuple(recovered)

    async def resume_login_required_jobs(
        self,
        *,
        at: datetime,
    ) -> tuple[JobId, ...]:
        """Resume every namespaced login-blocked job in durable queue order."""
        resumed: list[JobId] = []
        async with self._transaction() as connection:
            rows: list[Row] = await _fetch_all(
                connection,
                """
                SELECT * FROM jobs
                WHERE namespace = ? AND state = ?
                ORDER BY queue_sequence
                """,
                (self._namespace, JobState.LOGIN_REQUIRED.value),
            )
            for row in rows:
                record: JobRecord = self._job_record_from_row(row)
                lifecycle: JobLifecycle = transition(
                    record.lifecycle,
                    JobEvent.BLOCKER_RESOLVED,
                    at=at,
                )
                await self._update_job_lifecycle(connection, record, lifecycle, at)
                resumed.append(record.snapshot.id)
        return tuple(resumed)

    @asynccontextmanager
    async def _read_connection(self) -> AsyncGenerator[aiosqlite.Connection, None]:
        async with self._operation_lock:
            yield self._require_connection()

    @asynccontextmanager
    async def _transaction(self) -> AsyncGenerator[aiosqlite.Connection, None]:
        async with self._operation_lock:
            connection: aiosqlite.Connection = self._require_connection()
            _ = await connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                await connection.rollback()
                raise
            else:
                await connection.commit()

    def _require_connection(self) -> aiosqlite.Connection:
        if self._connection is None:
            raise StoreNotOpenError("the SQLite orchestration store is not open")
        return self._connection

    async def _read_validated_migration_history(
        self,
        connection: aiosqlite.Connection,
    ) -> list[Row]:
        table_rows: list[Row] = await _fetch_all(
            connection,
            "SELECT name FROM sqlite_master WHERE type = 'table'",
        )
        table_names: set[str] = {_row_text(row, "name") for row in table_rows}
        existing_managed_tables: set[str] = table_names.intersection(_MANAGED_TABLE_NAMES)
        if "schema_migrations" not in existing_managed_tables:
            if existing_managed_tables:
                raise IncompatibleMigrationHistoryError(
                    "managed tables exist without migration history"
                )
            index_rows: list[Row] = await _fetch_all(
                connection,
                "SELECT name FROM sqlite_master WHERE type = 'index'",
            )
            existing_index_names: set[str] = {_row_text(row, "name") for row in index_rows}
            reserved_index_names: set[str] = existing_index_names.intersection(
                _REQUIRED_VERSION_ONE_INDEXES
            )
            if reserved_index_names:
                raise IncompatibleMigrationHistoryError(
                    "reserved managed index names exist without migration history"
                )
            return []

        await self._validate_migration_history_shape(connection)
        applied: list[Row] = await _fetch_all(
            connection,
            "SELECT version, name, checksum, applied_at FROM schema_migrations ORDER BY version",
        )
        if not applied:
            raise IncompatibleMigrationHistoryError(
                "preexisting migration history must contain an applied version"
            )
        return applied

    @staticmethod
    async def _validate_migration_history_shape(
        connection: aiosqlite.Connection,
    ) -> None:
        column_rows: list[Row] = await _fetch_all(connection, "PRAGMA table_info(schema_migrations)")
        column_names: set[str] = {_row_text(row, "name") for row in column_rows}
        if not _REQUIRED_MIGRATION_HISTORY_COLUMNS.issubset(column_names):
            raise IncompatibleMigrationHistoryError(
                "migration history is missing required columns"
            )
        primary_key_columns: list[str] = [
            _row_text(row, "name")
            for row in column_rows
            if _row_integer(row, "pk") > 0
        ]
        if primary_key_columns != ["version"]:
            raise IncompatibleMigrationHistoryError(
                "migration history must use version as its primary key"
            )
    @staticmethod
    async def _validate_applied_managed_schema(
        connection: aiosqlite.Connection,
        *,
        applied_count: int,
    ) -> None:
        if applied_count < 1:
            return
        try:
            for table_name, required_columns in _REQUIRED_VERSION_ONE_TABLE_COLUMNS.items():
                column_rows: list[Row] = await _fetch_all(
                    connection,
                    f'PRAGMA table_info("{table_name}")',
                )
                column_names: set[str] = {_row_text(row, "name") for row in column_rows}
                if not required_columns.issubset(column_names):
                    raise IncompatibleMigrationHistoryError(
                        f"managed table {table_name} is missing required columns"
                    )
                primary_key_columns: tuple[str, ...] = tuple(
                    name
                    for _, name in sorted(
                        (
                            (_row_integer(row, "pk"), _row_text(row, "name"))
                            for row in column_rows
                            if _row_integer(row, "pk") > 0
                        ),
                    )
                )
                if primary_key_columns != _REQUIRED_VERSION_ONE_PRIMARY_KEYS[table_name]:
                    raise IncompatibleMigrationHistoryError(
                        f"managed table {table_name} has an incompatible primary key"
                    )

            index_rows: list[Row] = await _fetch_all(
                connection,
                "SELECT name, tbl_name FROM sqlite_master WHERE type = 'index'",
            )
            indexes_by_name: dict[str, str] = {
                _row_text(row, "name"): _row_text(row, "tbl_name") for row in index_rows
            }
            for index_name, (expected_table, expected_columns) in _REQUIRED_VERSION_ONE_INDEXES.items():
                if indexes_by_name.get(index_name) != expected_table:
                    raise IncompatibleMigrationHistoryError(
                        f"managed index {index_name} is missing or belongs to another table"
                    )
                index_column_rows: list[Row] = await _fetch_all(
                    connection,
                    f'PRAGMA index_info("{index_name}")',
                )
                actual_columns: tuple[str, ...] = tuple(
                    _row_text(row, "name")
                    for row in sorted(
                        index_column_rows,
                        key=lambda row: _row_integer(row, "seqno"),
                    )
                )
                if actual_columns != expected_columns:
                    raise IncompatibleMigrationHistoryError(
                        f"managed index {index_name} has incompatible columns"
                    )
        except RuntimeError as error:
            raise IncompatibleMigrationHistoryError(
                "managed schema metadata contains invalid stored values"
            ) from error
    @staticmethod
    def _load_migrations() -> list[tuple[int, str, str, str]]:
        paths: list[Path] = sorted(_MIGRATIONS_DIRECTORY.glob(f"*{_MIGRATION_SUFFIX}"))
        migrations: list[tuple[int, str, str, str]] = []
        for expected_version, path in enumerate(paths, start=1):
            prefix, separator, _ = path.stem.partition("_")
            if not separator or not prefix.isdecimal() or int(prefix) != expected_version:
                raise IncompatibleMigrationHistoryError("embedded migrations must be numbered contiguously from 0001")
            try:
                sql: str = path.read_text(encoding="utf-8")
            except OSError as error:
                raise MigrationExecutionError("embedded migration files could not be read") from error
            checksum: str = hashlib.sha256(sql.encode("utf-8")).hexdigest()
            migrations.append((expected_version, path.name, checksum, sql))
        if not migrations:
            raise IncompatibleMigrationHistoryError("no embedded SQLite migrations were found")
        return migrations

    @staticmethod
    def _verify_applied_migrations(
        applied: Sequence[Row],
        migrations: Sequence[tuple[int, str, str, str]],
    ) -> None:
        if len(applied) > len(migrations):
            raise IncompatibleMigrationHistoryError("database schema is newer than this application")
        try:
            for expected_version, row in enumerate(applied, start=1):
                if _row_integer(row, "version") != expected_version:
                    raise IncompatibleMigrationHistoryError("database migration history contains a gap")
                version, name, checksum, _ = migrations[expected_version - 1]
                stored_name: str = _row_text(row, "name")
                stored_checksum: str = _row_text(row, "checksum")
                _ = _row_text(row, "applied_at")
                if version != expected_version or stored_name != name or stored_checksum != checksum:
                    raise IncompatibleMigrationHistoryError(
                        "database migration history does not match embedded migrations"
                    )
        except RuntimeError as error:
            raise IncompatibleMigrationHistoryError(
                "database migration history contains invalid stored values"
            ) from error

    async def _find_idempotent_job(
        self,
        connection: aiosqlite.Connection,
        *,
        command: PromptCommand,
        fingerprint: str,
    ) -> CreateJobResult | None:
        rows: list[Row] = await _fetch_all(
            connection,
            """
            SELECT * FROM jobs
            WHERE namespace = ? AND idempotency_key = ?
            """,
            (self._namespace, command.idempotency_key),
        )
        if not rows:
            return None
        row: Row = rows[0]
        if _row_text(row, "command_fingerprint") != fingerprint:
            raise IdempotencyConflictError(command.idempotency_key)
        return self._create_job_result_from_row(row, created=False)

    async def _resolve_or_create_job_conversation(
        self,
        connection: aiosqlite.Connection,
        *,
        conversation_id: ConversationId | None,
        new_conversation_id: ConversationId | None,
        created_at: datetime,
    ) -> ConversationId:
        resolved: ConversationId | None = conversation_id or new_conversation_id
        if resolved is None:
            raise RuntimeError("validated conversation mode did not resolve an identifier")
        row: Row | None = await self._conversation_row(connection, resolved)
        if conversation_id is not None:
            if row is None:
                raise ConversationNotFoundError(conversation_id)
            return conversation_id
        if row is not None:
            raise ValueError("new_conversation_id already identifies a conversation")
        timestamp: str = _encode_utc_timestamp(created_at)
        _ = await connection.execute(
            """
            INSERT INTO conversations (
                namespace, id, created_at, updated_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                self._namespace,
                str(resolved),
                timestamp,
                timestamp,
            ),
        )
        return resolved

    async def _insert_job(
        self,
        connection: aiosqlite.Connection,
        *,
        command: PromptCommand,
        conversation_id: ConversationId,
        job_id: JobId,
        correlation_id: CorrelationId,
        fingerprint: str,
        created_at: datetime,
        expires_at: datetime,
    ) -> None:
        encoded_created_at: str = _encode_utc_timestamp(created_at)
        _ = await connection.execute(
            """
            INSERT INTO jobs (
                namespace, id, conversation_id, correlation_id, prompt,
                idempotency_key, command_fingerprint, state,
                submission_confirmed, created_at, updated_at, expires_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
            """,
            (
                self._namespace,
                str(job_id),
                str(conversation_id),
                str(correlation_id),
                command.prompt,
                command.idempotency_key,
                fingerprint,
                JobState.QUEUED.value,
                encoded_created_at,
                encoded_created_at,
                _encode_utc_timestamp(expires_at),
            ),
        )

    async def _hydrate_job_creation(
        self,
        connection: aiosqlite.Connection,
        job_id: JobId,
    ) -> CreateJobResult:
        row: Row | None = await self._job_row(connection, job_id)
        if row is None:
            raise RuntimeError("job insert did not produce a row")
        return self._create_job_result_from_row(row, created=True)

    @classmethod
    def _create_job_result_from_row(
        cls,
        row: Row,
        *,
        created: bool,
    ) -> CreateJobResult:
        return CreateJobResult(
            snapshot=cls._job_record_from_row(row).snapshot,
            created=created,
        )

    async def _has_reached_active_lease_capacity(
        self,
        connection: aiosqlite.Connection,
        *,
        at: datetime,
        max_active_leases: int,
    ) -> bool:
        rows: list[Row] = await _fetch_all(
            connection,
            "SELECT COUNT(*) AS count FROM leases WHERE namespace = ? AND expires_at > ?",
            (self._namespace, _encode_utc_timestamp(at)),
        )
        return _row_integer(rows[0], "count") >= max_active_leases

    async def _select_eligible_job(
        self,
        connection: aiosqlite.Connection,
        *,
        at: datetime,
    ) -> JobRecord | None:
        rows: list[Row] = await _fetch_all(
            connection,
            """
            SELECT j.* FROM jobs AS j
            JOIN conversations AS c
              ON c.namespace = j.namespace AND c.id = j.conversation_id
            WHERE j.namespace = ?
              AND j.state IN (?, ?, ?, ?, ?, ?)
              AND j.expires_at > ?
              AND c.owner_execution_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM leases AS l
                  WHERE l.namespace = j.namespace AND l.job_id = j.id
              )
            ORDER BY j.queue_sequence
            LIMIT 1
            """,
            (
                self._namespace,
                JobState.QUEUED.value,
                *tuple(state.value for state in _CLAIMABLE_RECOVERY_STATES),
                _encode_utc_timestamp(at),
            ),
        )
        return None if not rows else self._job_record_from_row(rows[0])

    async def _prepare_claim_lifecycle(
        self,
        connection: aiosqlite.Connection,
        record: JobRecord,
        *,
        at: datetime,
    ) -> JobRecord:
        if record.lifecycle.state is not JobState.QUEUED:
            return record
        lifecycle: JobLifecycle = transition(
            record.lifecycle,
            JobEvent.LEASE_ACQUIRED,
            at=at,
        )
        await self._update_job_lifecycle(connection, record, lifecycle, at)
        row: Row = await self._require_job_row(connection, record.snapshot.id)
        return self._job_record_from_row(row)

    async def _insert_claim_lease(
        self,
        connection: aiosqlite.Connection,
        *,
        record: JobRecord,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        acquired_at: datetime,
        expires_at: datetime,
    ) -> None:
        encoded_acquired_at: str = _encode_utc_timestamp(acquired_at)
        _ = await connection.execute(
            """
            INSERT INTO leases (
                namespace, id, job_id, execution_id,
                acquired_at, heartbeat_at, expires_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                self._namespace,
                str(lease_id),
                str(record.snapshot.id),
                str(execution_id),
                encoded_acquired_at,
                encoded_acquired_at,
                _encode_utc_timestamp(expires_at),
            ),
        )

    async def _insert_execution_attempt(
        self,
        connection: aiosqlite.Connection,
        *,
        record: JobRecord,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        started_at: datetime,
    ) -> None:
        attempt_rows: list[Row] = await _fetch_all(
            connection,
            """
            SELECT COALESCE(MAX(attempt), 0) + 1 AS attempt
            FROM executions
            WHERE namespace = ? AND job_id = ?
            """,
            (self._namespace, str(record.snapshot.id)),
        )
        attempt: int = _row_integer(attempt_rows[0], "attempt")
        encoded_started_at: str = _encode_utc_timestamp(started_at)
        _ = await connection.execute(
            """
            INSERT INTO executions (
                namespace, execution_id, job_id, lease_id, attempt,
                started_at, heartbeat_at, outcome
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE')
            """,
            (
                self._namespace,
                str(execution_id),
                str(record.snapshot.id),
                str(lease_id),
                attempt,
                encoded_started_at,
                encoded_started_at,
            ),
        )

    async def _acquire_conversation_ownership(
        self,
        connection: aiosqlite.Connection,
        *,
        record: JobRecord,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        at: datetime,
    ) -> None:
        cursor: aiosqlite.Cursor = await connection.execute(
            """
            UPDATE conversations
            SET owner_execution_id = ?, owner_lease_id = ?,
                updated_at = ?, version = version + 1
            WHERE namespace = ? AND id = ? AND owner_execution_id IS NULL
            """,
            (
                str(execution_id),
                str(lease_id),
                _encode_utc_timestamp(at),
                self._namespace,
                str(record.snapshot.conversation_id),
            ),
        )
        if cursor.rowcount != 1:
            raise RuntimeError("eligible conversation ownership changed within transaction")

    async def _assemble_claimed_job(
        self,
        connection: aiosqlite.Connection,
        *,
        record: JobRecord,
        execution_id: ExecutionId,
        lease_id: LeaseId,
        acquired_at: datetime,
        expires_at: datetime,
    ) -> ClaimedJob:
        updated: JobRecord = self._job_record_from_row(await self._require_job_row(connection, record.snapshot.id))
        lease: JobLease = JobLease(
            id=lease_id,
            job_id=record.snapshot.id,
            execution_id=execution_id,
            acquired_at=acquired_at,
            heartbeat_at=acquired_at,
            expires_at=expires_at,
        )
        ownership: ConversationWriteOwnership = ConversationWriteOwnership(
            conversation_id=record.snapshot.conversation_id,
            owner=execution_id,
            lease_id=lease_id,
        )
        return ClaimedJob(record=updated, lease=lease, ownership=ownership)

    async def _conversation_row(
        self,
        connection: aiosqlite.Connection,
        conversation_id: ConversationId,
    ) -> Row | None:
        rows: list[Row] = await _fetch_all(
            connection,
            "SELECT * FROM conversations WHERE namespace = ? AND id = ?",
            (self._namespace, str(conversation_id)),
        )
        return None if not rows else rows[0]

    async def _job_row(
        self,
        connection: aiosqlite.Connection,
        job_id: JobId,
    ) -> Row | None:
        rows: list[Row] = await _fetch_all(
            connection,
            "SELECT * FROM jobs WHERE namespace = ? AND id = ?",
            (self._namespace, str(job_id)),
        )
        return None if not rows else rows[0]

    async def _require_job_row(
        self,
        connection: aiosqlite.Connection,
        job_id: JobId,
    ) -> Row:
        row: Row | None = await self._job_row(connection, job_id)
        if row is None:
            raise JobNotFoundError(job_id)
        return row

    async def _require_lease_row(
        self,
        connection: aiosqlite.Connection,
        lease_id: LeaseId,
    ) -> Row:
        rows: list[Row] = await _fetch_all(
            connection,
            "SELECT * FROM leases WHERE namespace = ? AND id = ?",
            (self._namespace, str(lease_id)),
        )
        if not rows:
            raise LeaseNotFoundError(lease_id)
        return rows[0]

    async def _require_renewable_lease(
        self,
        connection: aiosqlite.Connection,
        *,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        at: datetime,
    ) -> JobLease:
        row: Row = await self._require_lease_row(connection, lease_id)
        lease: JobLease = self._lease_from_row(row)
        self._require_lease_owner(lease, execution_id)
        if lease.expires_at <= at:
            raise LeaseNotFoundError(lease_id)
        if at < lease.acquired_at or at < lease.heartbeat_at:
            raise LeaseHeartbeatRegressionError("lease renewal cannot move its heartbeat backward")
        return lease

    async def _store_lease_renewal(
        self,
        connection: aiosqlite.Connection,
        *,
        lease: JobLease,
        heartbeat_at: datetime,
        expires_at: datetime,
    ) -> None:
        _ = await connection.execute(
            """
            UPDATE leases SET heartbeat_at = ?, expires_at = ?
            WHERE namespace = ? AND id = ? AND execution_id = ?
            """,
            (
                _encode_utc_timestamp(heartbeat_at),
                _encode_utc_timestamp(expires_at),
                self._namespace,
                str(lease.id),
                str(lease.execution_id),
            ),
        )
        execution_cursor: aiosqlite.Cursor = await connection.execute(
            """
            UPDATE executions SET heartbeat_at = ?
            WHERE namespace = ? AND execution_id = ?
              AND lease_id = ? AND outcome = 'ACTIVE'
            """,
            (
                _encode_utc_timestamp(heartbeat_at),
                self._namespace,
                str(lease.execution_id),
                str(lease.id),
            ),
        )
        if execution_cursor.rowcount != 1:
            raise LeaseOwnershipError(lease.id, lease.execution_id)

    async def _require_active_fence(
        self,
        connection: aiosqlite.Connection,
        *,
        job_id: JobId,
        lease_id: LeaseId,
        execution_id: ExecutionId,
        at: datetime,
    ) -> JobLease:
        lease: JobLease = self._lease_from_row(await self._require_lease_row(connection, lease_id))
        self._require_lease_owner(lease, execution_id)
        if lease.job_id != job_id or lease.expires_at <= at:
            raise LeaseNotFoundError(lease_id)
        if at < lease.acquired_at or at < lease.heartbeat_at:
            raise LeaseHeartbeatRegressionError("lease operation cannot move durable time backward")
        ownership: list[Row] = await _fetch_all(
            connection,
            """
            SELECT 1 FROM conversations AS c
            JOIN jobs AS j
              ON j.namespace = c.namespace AND j.conversation_id = c.id
            WHERE j.namespace = ? AND j.id = ?
              AND c.owner_execution_id = ? AND c.owner_lease_id = ?
            """,
            (
                self._namespace,
                str(job_id),
                str(execution_id),
                str(lease_id),
            ),
        )
        if not ownership:
            raise LeaseOwnershipError(lease_id, execution_id)
        return lease

    async def _update_job_lifecycle(
        self,
        connection: aiosqlite.Connection,
        record: JobRecord,
        lifecycle: JobLifecycle,
        at: datetime,
    ) -> None:
        cursor: aiosqlite.Cursor = await connection.execute(
            """
            UPDATE jobs SET
                state = ?, resume_state = ?, submission_confirmed = ?,
                generation_started_at = ?, cancellation_requested_at = ?,
                failure_code = ?, updated_at = ?, version = version + 1
            WHERE namespace = ? AND id = ? AND version = ?
            """,
            (
                lifecycle.state.value,
                None if lifecycle.resume_state is None else lifecycle.resume_state.value,
                int(lifecycle.submission_confirmed),
                None
                if lifecycle.generation_started_at is None
                else _encode_utc_timestamp(lifecycle.generation_started_at),
                None
                if lifecycle.cancellation_requested_at is None
                else _encode_utc_timestamp(lifecycle.cancellation_requested_at),
                None if lifecycle.failure_code is None else lifecycle.failure_code.value,
                _encode_utc_timestamp(at),
                self._namespace,
                str(record.snapshot.id),
                record.version,
            ),
        )
        if cursor.rowcount != 1:
            row: Row = await self._require_job_row(connection, record.snapshot.id)
            raise OptimisticConcurrencyError(
                record.snapshot.id,
                record.version,
                _row_integer(row, "version"),
            )

    async def _store_completion_result(
        self,
        connection: aiosqlite.Connection,
        *,
        result: PromptResult,
        response_fingerprint: str,
    ) -> None:
        _ = await connection.execute(
            """
            INSERT INTO results (
                namespace, job_id, conversation_id, response,
                response_fingerprint, completed_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                self._namespace,
                str(result.job_id),
                str(result.conversation_id),
                result.response,
                response_fingerprint,
                _encode_utc_timestamp(result.completed_at),
            ),
        )

    async def _finalize_execution_and_release_claim(
        self,
        connection: aiosqlite.Connection,
        lease: JobLease,
        at: datetime,
        *,
        execution_outcome: _ExecutionOutcome,
    ) -> None:
        if at < lease.acquired_at or at < lease.heartbeat_at:
            raise LeaseHeartbeatRegressionError("lease finalization cannot move durable time backward")
        await self._release_conversation_ownership(connection, lease=lease, at=at)
        await self._finish_execution(
            connection,
            lease=lease,
            at=at,
            execution_outcome=execution_outcome,
        )
        await self._delete_finalized_lease(connection, lease)

    async def _release_conversation_ownership(
        self,
        connection: aiosqlite.Connection,
        *,
        lease: JobLease,
        at: datetime,
    ) -> None:
        cursor: aiosqlite.Cursor = await connection.execute(
            """
            UPDATE conversations
            SET owner_execution_id = NULL, owner_lease_id = NULL,
                updated_at = ?, version = version + 1
            WHERE namespace = ?
              AND id = (
                  SELECT conversation_id FROM jobs
                  WHERE namespace = ? AND id = ?
              )
              AND owner_execution_id = ? AND owner_lease_id = ?
            """,
            (
                _encode_utc_timestamp(at),
                self._namespace,
                self._namespace,
                str(lease.job_id),
                str(lease.execution_id),
                str(lease.id),
            ),
        )
        if cursor.rowcount != 1:
            raise LeaseOwnershipError(lease.id, lease.execution_id)

    async def _finish_execution(
        self,
        connection: aiosqlite.Connection,
        *,
        lease: JobLease,
        at: datetime,
        execution_outcome: _ExecutionOutcome,
    ) -> None:
        cursor: aiosqlite.Cursor = await connection.execute(
            """
            UPDATE executions
            SET heartbeat_at = ?, finished_at = ?, outcome = ?
            WHERE namespace = ? AND execution_id = ?
              AND lease_id = ? AND outcome = 'ACTIVE'
            """,
            (
                _encode_utc_timestamp(at),
                _encode_utc_timestamp(at),
                execution_outcome,
                self._namespace,
                str(lease.execution_id),
                str(lease.id),
            ),
        )
        if cursor.rowcount != 1:
            raise LeaseOwnershipError(lease.id, lease.execution_id)

    async def _delete_finalized_lease(
        self,
        connection: aiosqlite.Connection,
        lease: JobLease,
    ) -> None:
        cursor: aiosqlite.Cursor = await connection.execute(
            "DELETE FROM leases WHERE namespace = ? AND id = ? AND execution_id = ?",
            (self._namespace, str(lease.id), str(lease.execution_id)),
        )
        if cursor.rowcount != 1:
            raise LeaseNotFoundError(lease.id)

    @staticmethod
    def _require_lease_owner(lease: JobLease, execution_id: ExecutionId) -> None:
        if lease.execution_id != execution_id:
            raise LeaseOwnershipError(lease.id, execution_id)

    @staticmethod
    def _conversation_from_row(row: Row) -> Conversation:
        created_at: datetime | None = _decode_utc_timestamp(_row_text(row, "created_at"))
        updated_at: datetime | None = _decode_utc_timestamp(_row_text(row, "updated_at"))
        if created_at is None or updated_at is None:
            raise RuntimeError("stored conversation timestamps cannot be null")
        return Conversation(
            id=_conversation_id(_row_text(row, "id")),
            created_at=created_at,
            updated_at=updated_at,
        )

    @staticmethod
    def _job_record_from_row(row: Row) -> JobRecord:
        created_at: datetime | None = _decode_utc_timestamp(_row_text(row, "created_at"))
        updated_at: datetime | None = _decode_utc_timestamp(_row_text(row, "updated_at"))
        expires_at: datetime | None = _decode_utc_timestamp(_row_text(row, "expires_at"))
        if created_at is None or updated_at is None or expires_at is None:
            raise RuntimeError("stored job timestamps cannot be null")
        conversation_id: ConversationId = _conversation_id(_row_text(row, "conversation_id"))
        correlation_id: CorrelationId = _correlation_id(_row_text(row, "correlation_id"))
        resume_state: str | None = _row_optional_text(row, "resume_state")
        failure_code: str | None = _row_optional_text(row, "failure_code")
        lifecycle: JobLifecycle = JobLifecycle(
            state=JobState(_row_text(row, "state")),
            resume_state=None if resume_state is None else JobState(resume_state),
            submission_confirmed=bool(_row_integer(row, "submission_confirmed")),
            generation_started_at=_decode_utc_timestamp(_row_optional_text(row, "generation_started_at")),
            cancellation_requested_at=_decode_utc_timestamp(_row_optional_text(row, "cancellation_requested_at")),
            failure_code=None if failure_code is None else JobFailureCode(failure_code),
        )
        command: PromptCommand = PromptCommand(
            prompt=_row_text(row, "prompt"),
            idempotency_key=_row_text(row, "idempotency_key"),
            correlation_id=correlation_id,
        )
        snapshot: JobSnapshot = JobSnapshot(
            id=_job_id(_row_text(row, "id")),
            conversation_id=conversation_id,
            state=lifecycle.state,
            created_at=created_at,
            updated_at=updated_at,
            expires_at=expires_at,
            error=lifecycle.failure_code,
        )
        return JobRecord(
            snapshot=snapshot,
            command=command,
            lifecycle=lifecycle,
            version=_row_integer(row, "version"),
            queue_sequence=_row_integer(row, "queue_sequence"),
        )

    @staticmethod
    def _lease_from_row(row: Row) -> JobLease:
        acquired_at: datetime | None = _decode_utc_timestamp(_row_text(row, "acquired_at"))
        heartbeat_at: datetime | None = _decode_utc_timestamp(_row_text(row, "heartbeat_at"))
        expires_at: datetime | None = _decode_utc_timestamp(_row_text(row, "expires_at"))
        if acquired_at is None or heartbeat_at is None or expires_at is None:
            raise RuntimeError("stored lease timestamps cannot be null")
        return JobLease(
            id=_lease_id(_row_text(row, "id")),
            job_id=_job_id(_row_text(row, "job_id")),
            execution_id=_execution_id(_row_text(row, "execution_id")),
            acquired_at=acquired_at,
            heartbeat_at=heartbeat_at,
            expires_at=expires_at,
        )

    @staticmethod
    def _result_from_row(row: Row) -> PromptResult:
        completed_at: datetime | None = _decode_utc_timestamp(_row_text(row, "completed_at"))
        if completed_at is None:
            raise RuntimeError("stored completion timestamp cannot be null")
        return PromptResult(
            job_id=_job_id(_row_text(row, "job_id")),
            conversation_id=_conversation_id(_row_text(row, "conversation_id")),
            response=_row_text(row, "response"),
            completed_at=completed_at,
        )


def _recovery_event(lifecycle: JobLifecycle) -> JobEvent | None:
    if lifecycle.state is JobState.LEASED:
        return JobEvent.LEASE_LOST_BEFORE_SUBMISSION
    if lifecycle.state is JobState.SUBMITTING:
        return JobEvent.LEASE_LOST_DURING_SUBMISSION
    if lifecycle.state in {JobState.GENERATING, JobState.STABILIZING}:
        return JobEvent.LEASE_LOST_AFTER_SUBMISSION
    return None


def _sql_statements(sql: str) -> tuple[str, ...]:
    return tuple(statement.strip() for statement in sql.split(";") if statement.strip())
