"""Module containing application boundary models for the chatgpt_ui_mcp package."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from enum import Enum
from typing import ClassVar

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import ValidationInfo
from pydantic import field_validator
from pydantic import model_validator

from chatgpt_ui_mcp.orchestration.conversations import ConversationWriteOwnership  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import CorrelationId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import JobId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.jobs import CompletionObservation
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome


_MODEL_CONFIG = ConfigDict(extra="forbid", frozen=True, strict=True)
_IMPLICIT_NEW_CONVERSATION_SENTINEL = "implicit-new-conversation"
_CLAIMABLE_JOB_STATES = frozenset(
    {
        JobState.LEASED,
        JobState.SUBMISSION_UNCERTAIN,
        JobState.GENERATING,
        JobState.STABILIZING,
        JobState.CANCEL_REQUESTED,
    },
)


def _require_nonblank(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ValueError(f"{field_name} cannot be blank")
    return value


def _require_utc(value: datetime, *, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC")
    if value.utcoffset() != timedelta(0):
        raise ValueError(f"{field_name} must use UTC")
    return value.astimezone(timezone.utc)


class PromptCommand(BaseModel):
    """Immutable caller intent for one durable prompt."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    prompt: str
    idempotency_key: str
    correlation_id: CorrelationId | None = None

    @field_validator("prompt", "idempotency_key")
    @classmethod
    def _reject_blank_text(cls, value: str, info: ValidationInfo) -> str:
        return _require_nonblank(value, field_name=info.field_name or "value")


class JobSnapshot(BaseModel):
    """Immutable application view of a durable prompt job."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    id: JobId
    conversation_id: ConversationId
    state: JobState
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    error: JobFailureCode | None = None

    @field_validator("created_at", "updated_at", "expires_at")
    @classmethod
    def _require_utc_timestamp(cls, value: datetime, info: ValidationInfo) -> datetime:
        return _require_utc(value, field_name=info.field_name or "timestamp")

    @model_validator(mode="after")
    def _require_consistent_timeline_and_error(self) -> JobSnapshot:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        if self.expires_at <= self.created_at:
            raise ValueError("expires_at must follow created_at")
        if (self.error is not None) != (self.state is JobState.FAILED):
            raise ValueError("error is required only for failed jobs")
        return self


class PromptResult(BaseModel):
    """Immutable completed response returned to a caller."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    job_id: JobId
    conversation_id: ConversationId
    response: str
    completed_at: datetime

    @field_validator("response")
    @classmethod
    def _reject_blank_response(cls, value: str) -> str:
        return _require_nonblank(value, field_name="response")

    @field_validator("completed_at")
    @classmethod
    def _require_utc_completed_at(cls, value: datetime) -> datetime:
        return _require_utc(value, field_name="completed_at")


class Conversation(BaseModel):
    """Immutable public view of a managed conversation."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    id: ConversationId
    created_at: datetime
    updated_at: datetime

    @field_validator("created_at", "updated_at")
    @classmethod
    def _require_utc_timestamp(cls, value: datetime, info: ValidationInfo) -> datetime:
        return _require_utc(value, field_name=info.field_name or "timestamp")

    @model_validator(mode="after")
    def _require_consistent_timeline(self) -> Conversation:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        return self


class ConversationRecord(BaseModel):
    """Application-owned durable data for a managed conversation."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    conversation: Conversation
    version: int
    ownership: ConversationWriteOwnership

    @field_validator("version")
    @classmethod
    def _require_nonnegative_version(cls, value: int) -> int:
        if value < 0:
            raise ValueError("version cannot be negative")
        return value

    @model_validator(mode="after")
    def _require_matching_conversation(self) -> ConversationRecord:
        if self.ownership.conversation_id != self.conversation.id:
            raise ValueError("ownership must belong to the recorded conversation")
        return self


class JobRecord(BaseModel):
    """Application-owned durable data for one prompt job."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    snapshot: JobSnapshot
    command: PromptCommand
    lifecycle: JobLifecycle
    version: int
    queue_sequence: int

    @field_validator("version", "queue_sequence")
    @classmethod
    def _require_nonnegative_integer(cls, value: int, info: ValidationInfo) -> int:
        if value < 0:
            raise ValueError(f"{info.field_name} cannot be negative")
        return value

    @model_validator(mode="after")
    def _require_matching_lifecycle(self) -> JobRecord:
        if self.lifecycle.state is not self.snapshot.state:
            raise ValueError("snapshot and lifecycle states must match")
        if self.lifecycle.failure_code is not self.snapshot.error:
            raise ValueError("snapshot error and lifecycle failure code must match")
        return self


class JobLease(BaseModel):
    """Immutable ownership lease for one job execution."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    id: LeaseId
    job_id: JobId
    execution_id: ExecutionId
    acquired_at: datetime
    heartbeat_at: datetime
    expires_at: datetime

    @field_validator("acquired_at", "heartbeat_at", "expires_at")
    @classmethod
    def _require_utc_timestamp(cls, value: datetime, info: ValidationInfo) -> datetime:
        return _require_utc(value, field_name=info.field_name or "timestamp")

    @model_validator(mode="after")
    def _require_consistent_timeline(self) -> JobLease:
        if self.heartbeat_at < self.acquired_at:
            raise ValueError("heartbeat_at cannot precede acquired_at")
        if self.expires_at <= self.heartbeat_at:
            raise ValueError("expires_at must follow heartbeat_at")
        return self


class ClaimedJob(BaseModel):
    """Atomic result of claiming a job, lease, and conversation write."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    record: JobRecord
    lease: JobLease
    ownership: ConversationWriteOwnership

    @model_validator(mode="after")
    def _require_matching_claim(self) -> ClaimedJob:
        snapshot: JobSnapshot = self.record.snapshot
        if snapshot.state not in _CLAIMABLE_JOB_STATES:
            raise ValueError("claimed jobs must be leased or resumable recovery work")
        if snapshot.id != self.lease.job_id:
            raise ValueError("lease must belong to the claimed job")
        if self.ownership.conversation_id != snapshot.conversation_id:
            raise ValueError("ownership must belong to the claimed conversation")
        if self.ownership.owner != self.lease.execution_id:
            raise ValueError("ownership must belong to the lease execution")
        if self.ownership.lease_id != self.lease.id:
            raise ValueError("ownership must use the claimed lease")
        return self


class CreateJobResult(BaseModel):
    """Atomic result of creating or finding an idempotent job."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    snapshot: JobSnapshot
    created: bool


class GatewaySubmissionOutcome(str, Enum):
    """Typed result of attempting the visible prompt submission action."""

    CONFIRMED = "CONFIRMED"
    UNCERTAIN = "UNCERTAIN"


class GatewayObservation(BaseModel):
    """Visible gateway evidence and any extracted response text."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    completion: CompletionObservation
    response: str | None = None

    @field_validator("response")
    @classmethod
    def _reject_blank_response(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _require_nonblank(value, field_name="response")

    @model_validator(mode="after")
    def _require_response_for_completion_evidence(self) -> GatewayObservation:
        completion: CompletionObservation = self.completion
        completion_eligible: bool = (
            completion.expected_assistant_turn_exists
            and not completion.generation_active
            and not completion.visible_error
            and not completion.input_required
            and completion.matches_expected_user_turn
            and completion.response_fingerprint is not None
        )
        if completion_eligible and self.response is None:
            raise ValueError("completion-eligible observations require a response")
        return self


class ReconciliationResult(BaseModel):
    """Typed gateway evidence for an uncertain prompt submission."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    outcome: ReconciliationOutcome
    observation: GatewayObservation | None = None

    @model_validator(mode="after")
    def _require_outcome_evidence(self) -> ReconciliationResult:
        if self.outcome is ReconciliationOutcome.PROMPT_FOUND_COMPLETE and (
            self.observation is None
            or not _is_completion_eligible(
                self.observation.completion,
            )
        ):
            raise ValueError(
                "completed reconciliation requires completion-eligible evidence",
            )
        if self.outcome is ReconciliationOutcome.PROMPT_FOUND_GENERATING and (
            self.observation is None
            or not _is_matching_turn(
                self.observation.completion,
            )
        ):
            raise ValueError(
                "generating reconciliation requires matching visible-turn evidence",
            )
        if (
            self.outcome
            in {
                ReconciliationOutcome.PROMPT_NOT_FOUND,
                ReconciliationOutcome.INCONCLUSIVE,
            }
            and self.observation is not None
        ):
            raise ValueError("absent or inconclusive reconciliation forbids an observation")
        return self


def _is_matching_turn(completion: CompletionObservation) -> bool:
    return (
        completion.expected_assistant_turn_exists
        and completion.matches_expected_user_turn
        and not completion.visible_error
        and not completion.input_required
    )


def _is_completion_eligible(completion: CompletionObservation) -> bool:
    return (
        _is_matching_turn(completion)
        and not completion.generation_active
        and completion.response_fingerprint is not None
    )


def command_fingerprint(
    command: PromptCommand,
    conversation_id: ConversationId | None,
) -> str:
    """Hash exact command content and its explicit or implicit conversation mode."""
    content: dict[str, str] = {
        "conversation_id": (
            str(conversation_id) if conversation_id is not None else _IMPLICIT_NEW_CONVERSATION_SENTINEL
        ),
        "prompt": command.prompt,
    }
    encoded: bytes = json.dumps(
        content,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def reconciliation_prompt_fingerprint(prompt: str) -> str:
    """Return a UI-matching hash after normalizing CRLF line endings."""
    normalized: str = prompt.replace("\r\n", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()
