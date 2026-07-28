import hashlib
import json
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from uuid import uuid4

import pytest
from pydantic import BaseModel
from pydantic import ValidationError

from chatgpt_ui_mcp.application.models import ClaimedJob
from chatgpt_ui_mcp.application.models import Conversation
from chatgpt_ui_mcp.application.models import ConversationRecord
from chatgpt_ui_mcp.application.models import CreateJobResult
from chatgpt_ui_mcp.application.models import GatewayObservation
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.application.models import JobLease
from chatgpt_ui_mcp.application.models import JobRecord
from chatgpt_ui_mcp.application.models import JobSnapshot
from chatgpt_ui_mcp.application.models import PromptCommand
from chatgpt_ui_mcp.application.models import PromptResult
from chatgpt_ui_mcp.application.models import ReconciliationResult
from chatgpt_ui_mcp.application.models import command_fingerprint
from chatgpt_ui_mcp.application.models import reconciliation_prompt_fingerprint
from chatgpt_ui_mcp.orchestration.conversations import ConversationWriteOwnership
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId
from chatgpt_ui_mcp.orchestration.identifiers import JobId
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId
from chatgpt_ui_mcp.orchestration.jobs import CompletionObservation
from chatgpt_ui_mcp.orchestration.jobs import JobFailureCode
from chatgpt_ui_mcp.orchestration.jobs import JobLifecycle
from chatgpt_ui_mcp.orchestration.jobs import JobState
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome


_NOW = datetime(2026, 7, 28, tzinfo=timezone.utc)


def _conversation_id() -> ConversationId:
    return ConversationId(uuid4())


def _job_id() -> JobId:
    return JobId(uuid4())


def _job_snapshot(
    *,
    job_id: JobId | None = None,
    conversation_id: ConversationId | None = None,
    state: JobState = JobState.QUEUED,
    error: JobFailureCode | None = None,
) -> JobSnapshot:
    return JobSnapshot(
        id=job_id or _job_id(),
        conversation_id=conversation_id or _conversation_id(),
        state=state,
        created_at=_NOW,
        updated_at=_NOW,
        expires_at=_NOW + timedelta(minutes=15),
        error=error,
    )


def _job_record(
    *,
    snapshot: JobSnapshot | None = None,
    lifecycle: JobLifecycle | None = None,
    version: int = 0,
    queue_sequence: int = 0,
) -> JobRecord:
    job_snapshot = snapshot or _job_snapshot()
    return JobRecord(
        snapshot=job_snapshot,
        command=PromptCommand(prompt="hello", idempotency_key="request-1"),
        lifecycle=lifecycle or JobLifecycle(state=job_snapshot.state),
        version=version,
        queue_sequence=queue_sequence,
    )


def _lifecycle_for_state(state: JobState) -> JobLifecycle:
    if state in {JobState.GENERATING, JobState.STABILIZING, JobState.COMPLETED}:
        return JobLifecycle(
            state=state,
            submission_confirmed=True,
            generation_started_at=_NOW,
        )
    if state in {JobState.INPUT_REQUIRED, JobState.LOGIN_REQUIRED}:
        return JobLifecycle(state=state, resume_state=JobState.LEASED)
    if state is JobState.CANCEL_REQUESTED:
        return JobLifecycle(
            state=state,
            resume_state=JobState.SUBMISSION_UNCERTAIN,
            cancellation_requested_at=_NOW,
        )
    if state is JobState.FAILED:
        return JobLifecycle(
            state=state,
            failure_code=JobFailureCode.GENERATION_TIMEOUT,
        )
    return JobLifecycle(state=state)


def _job_lease(
    *,
    job_id: JobId,
    execution_id: ExecutionId | None = None,
    lease_id: LeaseId | None = None,
) -> JobLease:
    return JobLease(
        id=lease_id or LeaseId(uuid4()),
        job_id=job_id,
        execution_id=execution_id or ExecutionId(uuid4()),
        acquired_at=_NOW,
        heartbeat_at=_NOW,
        expires_at=_NOW + timedelta(seconds=30),
    )


def _completion_observation(
    *,
    expected_assistant_turn_exists: bool = True,
    generation_active: bool = False,
    visible_error: bool = False,
    input_required: bool = False,
    matches_expected_user_turn: bool = True,
    response_fingerprint: str | None = "response-hash",
) -> CompletionObservation:
    return CompletionObservation(
        observed_at=_NOW,
        expected_assistant_turn_exists=expected_assistant_turn_exists,
        generation_active=generation_active,
        visible_error=visible_error,
        input_required=input_required,
        matches_expected_user_turn=matches_expected_user_turn,
        response_fingerprint=response_fingerprint,
    )


def _gateway_observation(
    completion: CompletionObservation | None = None,
    *,
    response: str | None = "answer",
) -> GatewayObservation:
    return GatewayObservation(
        completion=completion or _completion_observation(),
        response=response,
    )


@pytest.mark.parametrize("field", ["prompt", "idempotency_key"])
def test_prompt_command_rejects_blank_required_text(field: str) -> None:
    values = {"prompt": "hello", "idempotency_key": "request-1"}
    values[field] = " \t\n"
    with pytest.raises(ValidationError):
        _ = PromptCommand.model_validate(values)


def test_prompt_command_preserves_caller_text() -> None:
    command = PromptCommand(prompt="  hello\r\nworld  ", idempotency_key="  request-1  ")
    assert command.prompt == "  hello\r\nworld  "
    assert command.idempotency_key == "  request-1  "


def test_prompt_command_is_strict() -> None:
    with pytest.raises(ValidationError):
        _ = PromptCommand.model_validate({"prompt": 1, "idempotency_key": "request-1"})


def test_prompt_command_is_frozen() -> None:
    command = PromptCommand(prompt="hello", idempotency_key="request-1")
    with pytest.raises(ValidationError):
        command.prompt = "changed"


def test_prompt_command_forbids_extra_fields() -> None:
    with pytest.raises(ValidationError):
        _ = PromptCommand.model_validate(
            {"prompt": "hello", "idempotency_key": "request-1", "conversation_id": str(uuid4())},
        )


def test_application_model_fields_are_exact() -> None:
    assert set(PromptCommand.model_fields) == {
        "prompt",
        "idempotency_key",
        "correlation_id",
    }
    assert set(JobSnapshot.model_fields) == {
        "id",
        "conversation_id",
        "state",
        "created_at",
        "updated_at",
        "expires_at",
        "error",
    }
    assert set(Conversation.model_fields) == {"id", "created_at", "updated_at"}
    assert set(PromptResult.model_fields) == {
        "job_id",
        "conversation_id",
        "response",
        "completed_at",
    }


def test_internal_job_model_fields_are_exact() -> None:
    assert set(JobRecord.model_fields) == {
        "snapshot",
        "command",
        "lifecycle",
        "version",
        "queue_sequence",
    }
    assert set(CreateJobResult.model_fields) == {"snapshot", "created"}
    assert set(ClaimedJob.model_fields) == {"record", "lease", "ownership"}


@pytest.mark.parametrize(
    "model_type",
    [
        PromptCommand,
        JobSnapshot,
        PromptResult,
        Conversation,
        ConversationRecord,
        JobRecord,
        JobLease,
        ClaimedJob,
        CreateJobResult,
        GatewayObservation,
        ReconciliationResult,
    ],
)
def test_application_models_use_strict_frozen_extra_forbid_config(
    model_type: type[BaseModel],
) -> None:
    assert model_type.model_config.get("strict") is True
    assert model_type.model_config.get("frozen") is True
    assert model_type.model_config.get("extra") == "forbid"


def test_command_fingerprint_preserves_exact_line_endings() -> None:
    conversation_id = _conversation_id()
    crlf = PromptCommand(prompt="hello\r\nworld", idempotency_key="first")
    lf = PromptCommand(prompt="hello\nworld", idempotency_key="first")
    assert command_fingerprint(crlf, conversation_id) != command_fingerprint(lf, conversation_id)


def test_command_fingerprint_depends_on_exact_prompt() -> None:
    conversation_id = _conversation_id()
    command = PromptCommand(prompt="hello", idempotency_key="first")
    changed_prompt = PromptCommand(prompt="hello ", idempotency_key="first")
    assert command_fingerprint(command, conversation_id) != command_fingerprint(changed_prompt, conversation_id)


def test_command_fingerprint_depends_on_conversation() -> None:
    command = PromptCommand(prompt="hello", idempotency_key="first")
    assert command_fingerprint(command, _conversation_id()) != command_fingerprint(command, _conversation_id())


def test_command_fingerprint_uses_stable_implicit_new_mode() -> None:
    command = PromptCommand(prompt="hello", idempotency_key="first")
    content = {
        "conversation_id": "implicit-new-conversation",
        "prompt": "hello",
    }
    encoded = json.dumps(
        content,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    assert command_fingerprint(command, None) == hashlib.sha256(encoded).hexdigest()


def test_command_fingerprint_distinguishes_implicit_and_explicit_modes() -> None:
    command = PromptCommand(prompt="hello", idempotency_key="first")
    assert command_fingerprint(command, None) != command_fingerprint(
        command,
        _conversation_id(),
    )


def test_command_fingerprint_implicit_mode_preserves_exact_prompt() -> None:
    crlf = PromptCommand(prompt="hello\r\nworld", idempotency_key="first")
    lf = PromptCommand(prompt="hello\nworld", idempotency_key="first")
    assert command_fingerprint(crlf, None) != command_fingerprint(lf, None)


def test_command_fingerprint_ignores_request_metadata() -> None:
    conversation_id = _conversation_id()
    first = PromptCommand(prompt="hello", idempotency_key="first")
    second = PromptCommand(prompt="hello", idempotency_key="second")
    assert command_fingerprint(first, conversation_id) == command_fingerprint(second, conversation_id)


def test_reconciliation_prompt_fingerprint_normalizes_crlf() -> None:
    assert reconciliation_prompt_fingerprint("hello\r\nworld") == reconciliation_prompt_fingerprint(
        "hello\nworld",
    )


def test_reconciliation_prompt_fingerprint_preserves_other_content() -> None:
    assert reconciliation_prompt_fingerprint("hello\rworld") != reconciliation_prompt_fingerprint(
        "hello\nworld",
    )
    assert reconciliation_prompt_fingerprint("hello ") != reconciliation_prompt_fingerprint("hello")


def test_conversation_rejects_naive_datetime() -> None:
    naive = _NOW.replace(tzinfo=None)
    with pytest.raises(ValidationError):
        _ = Conversation(id=_conversation_id(), created_at=naive, updated_at=naive)


def test_conversation_rejects_non_utc_datetime() -> None:
    non_utc = datetime(2026, 7, 28, tzinfo=timezone(timedelta(hours=1)))
    with pytest.raises(ValidationError):
        _ = Conversation(id=_conversation_id(), created_at=non_utc, updated_at=non_utc)


def test_conversation_rejects_updated_at_before_created_at() -> None:
    with pytest.raises(ValidationError):
        _ = Conversation(
            id=_conversation_id(),
            created_at=_NOW,
            updated_at=_NOW - timedelta(seconds=1),
        )


def test_job_snapshot_requires_error_for_failed_state() -> None:
    with pytest.raises(ValidationError):
        _ = _job_snapshot(state=JobState.FAILED)


def test_job_snapshot_forbids_error_outside_failed_state() -> None:
    with pytest.raises(ValidationError):
        _ = _job_snapshot(error=JobFailureCode.GENERATION_TIMEOUT)


def test_job_snapshot_accepts_matching_failure() -> None:
    snapshot = _job_snapshot(
        state=JobState.FAILED,
        error=JobFailureCode.GENERATION_TIMEOUT,
    )
    assert snapshot.error is JobFailureCode.GENERATION_TIMEOUT


def test_job_snapshot_rejects_nonpositive_lifetime() -> None:
    values = _job_snapshot().model_dump()
    values["expires_at"] = _NOW
    with pytest.raises(ValidationError):
        _ = JobSnapshot.model_validate(values)


def test_prompt_result_rejects_blank_response() -> None:
    with pytest.raises(ValidationError):
        _ = PromptResult(
            job_id=_job_id(),
            conversation_id=_conversation_id(),
            response=" ",
            completed_at=_NOW,
        )


def test_conversation_record_rejects_negative_version() -> None:
    conversation = Conversation(id=_conversation_id(), created_at=_NOW, updated_at=_NOW)
    ownership = ConversationWriteOwnership(conversation_id=conversation.id)
    with pytest.raises(ValidationError):
        _ = ConversationRecord(conversation=conversation, version=-1, ownership=ownership)


def test_conversation_record_requires_matching_ownership() -> None:
    conversation = Conversation(id=_conversation_id(), created_at=_NOW, updated_at=_NOW)
    with pytest.raises(ValidationError):
        _ = ConversationRecord(
            conversation=conversation,
            version=0,
            ownership=ConversationWriteOwnership(conversation_id=_conversation_id()),
        )


def test_job_record_requires_matching_state() -> None:
    with pytest.raises(ValidationError):
        _ = _job_record(lifecycle=JobLifecycle(state=JobState.LEASED))


def test_job_record_requires_matching_failure() -> None:
    snapshot = _job_snapshot(
        state=JobState.FAILED,
        error=JobFailureCode.GENERATION_TIMEOUT,
    )
    with pytest.raises(ValidationError):
        _ = _job_record(
            snapshot=snapshot,
            lifecycle=JobLifecycle(
                state=JobState.FAILED,
                failure_code=JobFailureCode.FAILURE_CONFIRMED,
            ),
        )


def test_job_record_rejects_negative_version() -> None:
    with pytest.raises(ValidationError):
        _ = _job_record(version=-1)


def test_job_record_rejects_negative_queue_sequence() -> None:
    with pytest.raises(ValidationError):
        _ = _job_record(queue_sequence=-1)


def test_job_lease_rejects_heartbeat_before_acquisition() -> None:
    lease = _job_lease(job_id=_job_id())
    values = lease.model_dump()
    values["heartbeat_at"] = _NOW - timedelta(seconds=1)
    with pytest.raises(ValidationError):
        _ = JobLease.model_validate(values)


def test_job_lease_rejects_expiry_at_heartbeat() -> None:
    lease = _job_lease(job_id=_job_id())
    values = lease.model_dump()
    values["expires_at"] = _NOW
    with pytest.raises(ValidationError):
        _ = JobLease.model_validate(values)


@pytest.mark.parametrize(
    "state",
    [
        JobState.LEASED,
        JobState.SUBMISSION_UNCERTAIN,
        JobState.GENERATING,
        JobState.STABILIZING,
        JobState.CANCEL_REQUESTED,
    ],
)
def test_claimed_job_accepts_claimable_or_recovery_state(state: JobState) -> None:
    snapshot = _job_snapshot(state=state)
    record = _job_record(
        snapshot=snapshot,
        lifecycle=_lifecycle_for_state(state),
    )
    lease = _job_lease(job_id=record.snapshot.id)
    ownership = ConversationWriteOwnership(
        conversation_id=record.snapshot.conversation_id,
        owner=lease.execution_id,
        lease_id=lease.id,
    )
    claim = ClaimedJob(record=record, lease=lease, ownership=ownership)
    assert claim.ownership == ownership


@pytest.mark.parametrize(
    "state",
    [
        JobState.QUEUED,
        JobState.SUBMITTING,
        JobState.INPUT_REQUIRED,
        JobState.LOGIN_REQUIRED,
        JobState.COMPLETED,
        JobState.FAILED,
        JobState.CANCELLED,
        JobState.EXPIRED,
    ],
)
def test_claimed_job_rejects_nonclaimable_state(state: JobState) -> None:
    error = JobFailureCode.GENERATION_TIMEOUT if state is JobState.FAILED else None
    snapshot = _job_snapshot(state=state, error=error)
    record = _job_record(
        snapshot=snapshot,
        lifecycle=_lifecycle_for_state(state),
    )
    lease = _job_lease(job_id=record.snapshot.id)
    ownership = ConversationWriteOwnership(
        conversation_id=record.snapshot.conversation_id,
        owner=lease.execution_id,
        lease_id=lease.id,
    )
    with pytest.raises(ValidationError):
        _ = ClaimedJob(record=record, lease=lease, ownership=ownership)


def test_claimed_job_requires_matching_job() -> None:
    record = _job_record(
        snapshot=_job_snapshot(state=JobState.LEASED),
        lifecycle=JobLifecycle(state=JobState.LEASED),
    )
    lease = _job_lease(job_id=_job_id())
    ownership = ConversationWriteOwnership(
        conversation_id=record.snapshot.conversation_id,
        owner=lease.execution_id,
        lease_id=lease.id,
    )
    with pytest.raises(ValidationError):
        _ = ClaimedJob(record=record, lease=lease, ownership=ownership)


def test_claimed_job_requires_matching_conversation() -> None:
    record = _job_record(
        snapshot=_job_snapshot(state=JobState.LEASED),
        lifecycle=JobLifecycle(state=JobState.LEASED),
    )
    lease = _job_lease(job_id=record.snapshot.id)
    ownership = ConversationWriteOwnership(
        conversation_id=_conversation_id(),
        owner=lease.execution_id,
        lease_id=lease.id,
    )
    with pytest.raises(ValidationError):
        _ = ClaimedJob(record=record, lease=lease, ownership=ownership)


def test_claimed_job_requires_matching_execution() -> None:
    record = _job_record(
        snapshot=_job_snapshot(state=JobState.LEASED),
        lifecycle=JobLifecycle(state=JobState.LEASED),
    )
    lease = _job_lease(job_id=record.snapshot.id)
    ownership = ConversationWriteOwnership(
        conversation_id=record.snapshot.conversation_id,
        owner=ExecutionId(uuid4()),
        lease_id=lease.id,
    )
    with pytest.raises(ValidationError):
        _ = ClaimedJob(record=record, lease=lease, ownership=ownership)


def test_claimed_job_requires_matching_lease() -> None:
    record = _job_record(
        snapshot=_job_snapshot(state=JobState.LEASED),
        lifecycle=JobLifecycle(state=JobState.LEASED),
    )
    lease = _job_lease(job_id=record.snapshot.id)
    ownership = ConversationWriteOwnership(
        conversation_id=record.snapshot.conversation_id,
        owner=lease.execution_id,
        lease_id=LeaseId(uuid4()),
    )
    with pytest.raises(ValidationError):
        _ = ClaimedJob(record=record, lease=lease, ownership=ownership)


def test_gateway_submission_outcomes_are_exact() -> None:
    assert {outcome.value for outcome in GatewaySubmissionOutcome} == {
        "CONFIRMED",
        "UNCERTAIN",
    }


def test_gateway_observation_rejects_blank_response() -> None:
    with pytest.raises(ValidationError):
        _ = _gateway_observation(response=" ")


def test_gateway_observation_requires_response_for_completion_evidence() -> None:
    with pytest.raises(ValidationError):
        _ = _gateway_observation(response=None)


def test_gateway_observation_allows_generating_evidence_without_response() -> None:
    observation = _gateway_observation(
        _completion_observation(
            generation_active=True,
            response_fingerprint=None,
        ),
        response=None,
    )
    assert observation.response is None


def test_complete_reconciliation_requires_observation() -> None:
    with pytest.raises(ValidationError):
        _ = ReconciliationResult(outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE)


@pytest.mark.parametrize(
    "completion",
    [
        _completion_observation(generation_active=True),
        _completion_observation(expected_assistant_turn_exists=False),
        _completion_observation(matches_expected_user_turn=False),
        _completion_observation(visible_error=True),
        _completion_observation(input_required=True),
        _completion_observation(response_fingerprint=None),
    ],
)
def test_complete_reconciliation_requires_completion_eligible_evidence(
    completion: CompletionObservation,
) -> None:
    observation = _gateway_observation(completion)
    with pytest.raises(ValidationError):
        _ = ReconciliationResult(
            outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
            observation=observation,
        )


def test_complete_reconciliation_accepts_matching_completed_response() -> None:
    observation = _gateway_observation()
    result = ReconciliationResult(
        outcome=ReconciliationOutcome.PROMPT_FOUND_COMPLETE,
        observation=observation,
    )
    assert result.observation == observation


def test_generating_reconciliation_requires_observation() -> None:
    with pytest.raises(ValidationError):
        _ = ReconciliationResult(outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING)


@pytest.mark.parametrize(
    "completion",
    [
        _completion_observation(expected_assistant_turn_exists=False),
        _completion_observation(matches_expected_user_turn=False),
        _completion_observation(visible_error=True),
        _completion_observation(input_required=True),
    ],
)
def test_generating_reconciliation_requires_matching_visible_turn(
    completion: CompletionObservation,
) -> None:
    observation = _gateway_observation(completion)
    with pytest.raises(ValidationError):
        _ = ReconciliationResult(
            outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING,
            observation=observation,
        )


@pytest.mark.parametrize("generation_active", [True, False])
def test_generating_reconciliation_accepts_active_or_inactive_matching_turn(
    generation_active: bool,
) -> None:
    completion = _completion_observation(
        generation_active=generation_active,
        response_fingerprint=None,
    )
    observation = _gateway_observation(completion, response=None)
    result = ReconciliationResult(
        outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING,
        observation=observation,
    )
    assert result.observation == observation


@pytest.mark.parametrize(
    "outcome",
    [
        ReconciliationOutcome.PROMPT_NOT_FOUND,
        ReconciliationOutcome.INCONCLUSIVE,
    ],
)
def test_absent_or_inconclusive_reconciliation_forbids_observation(
    outcome: ReconciliationOutcome,
) -> None:
    with pytest.raises(ValidationError):
        _ = ReconciliationResult(
            outcome=outcome,
            observation=_gateway_observation(),
        )
