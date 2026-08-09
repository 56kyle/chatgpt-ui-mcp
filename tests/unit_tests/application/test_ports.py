import asyncio
from datetime import datetime
from datetime import timezone
from inspect import iscoroutinefunction
from inspect import signature
from uuid import uuid4

from chatgpt_ui_mcp.application.models import GatewayObservation
from chatgpt_ui_mcp.application.models import GatewaySubmissionOutcome
from chatgpt_ui_mcp.application.models import ReconciliationResult
from chatgpt_ui_mcp.application.ports import ChatGPTConversationGateway
from chatgpt_ui_mcp.application.ports import Clock
from chatgpt_ui_mcp.application.ports import ConversationSession
from chatgpt_ui_mcp.application.ports import IdentifierFactory
from chatgpt_ui_mcp.application.ports import OrchestrationStore
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId
from chatgpt_ui_mcp.orchestration.jobs import CompletionObservation
from chatgpt_ui_mcp.orchestration.jobs import ReconciliationOutcome


class RecordingSession:
    """Record gateway calls while returning configured typed outcomes."""

    def __init__(self, calls: list[tuple[str, ConversationId, str | None]], conversation_id: ConversationId) -> None:
        """Initialize an empty call ledger."""
        self._calls: list[tuple[str, ConversationId, str | None]] = calls
        self._conversation_id: ConversationId = conversation_id

    async def submit_prompt(self, prompt: str) -> GatewaySubmissionOutcome:
        self._calls.append(("submit", self._conversation_id, prompt))
        return GatewaySubmissionOutcome.CONFIRMED

    async def observe_response(self) -> GatewayObservation:
        self._calls.append(("observe", self._conversation_id, None))
        return _generating_observation()

    async def reconcile_prompt(self, prompt: str) -> ReconciliationResult:
        self._calls.append(("reconcile", self._conversation_id, prompt))
        return ReconciliationResult(
            outcome=ReconciliationOutcome.PROMPT_FOUND_GENERATING,
            observation=_generating_observation(),
        )

    async def request_cancellation(self) -> None:
        self._calls.append(("stop", self._conversation_id, None))

    async def close(self) -> None:
        self._calls.append(("close", self._conversation_id, None))


class RecordingGateway:
    """Record session opening while returning exact session handles."""

    def __init__(self) -> None:
        """Initialize an empty call ledger."""
        self.calls: list[tuple[str, ConversationId, str | None]] = []

    async def open_conversation(self, conversation_id: ConversationId) -> ConversationSession:
        self.calls.append(("open", conversation_id, None))
        return RecordingSession(self.calls, conversation_id)


def _generating_observation() -> GatewayObservation:
    return GatewayObservation(
        completion=CompletionObservation(
            observed_at=datetime(2026, 7, 28, tzinfo=timezone.utc),
            expected_assistant_turn_exists=True,
            generation_active=True,
            visible_error=False,
            input_required=False,
            matches_expected_user_turn=True,
            response_fingerprint=None,
        ),
    )


def _require_gateway(
    gateway: ChatGPTConversationGateway,
) -> ChatGPTConversationGateway:
    return gateway


def test_clock_signatures_are_exact() -> None:
    assert str(signature(Clock.now)) == "(self) -> 'datetime'"
    assert str(signature(Clock.sleep)) == "(self, duration: 'timedelta') -> 'None'"
    assert not iscoroutinefunction(Clock.now)
    assert iscoroutinefunction(Clock.sleep)


def test_identifier_factory_signatures_are_exact() -> None:
    assert str(signature(IdentifierFactory.new_job_id)) == "(self) -> 'JobId'"
    assert str(signature(IdentifierFactory.new_conversation_id)) == ("(self) -> 'ConversationId'")
    assert str(signature(IdentifierFactory.new_execution_id)) == "(self) -> 'ExecutionId'"
    assert str(signature(IdentifierFactory.new_lease_id)) == "(self) -> 'LeaseId'"
    assert str(signature(IdentifierFactory.new_correlation_id)) == ("(self) -> 'CorrelationId'")


def test_chatgpt_conversation_gateway_signatures_are_exact() -> None:
    expected = {"open_conversation": "(self, conversation_id: 'ConversationId') -> 'ConversationSession'"}
    actual = {
        name: str(signature(method))
        for name, method in (
            ("open_conversation", ChatGPTConversationGateway.open_conversation),
        )
    }
    assert actual == expected
    assert all(
        iscoroutinefunction(method)
        for method in (
            ChatGPTConversationGateway.open_conversation,
        )
    )


def test_conversation_session_signatures_are_exact() -> None:
    expected = {
        "submit_prompt": "(self, prompt: 'str') -> 'GatewaySubmissionOutcome'",
        "observe_response": "(self) -> 'GatewayObservation'",
        "reconcile_prompt": "(self, prompt: 'str') -> 'ReconciliationResult'",
        "request_cancellation": "(self) -> 'None'",
        "close": "(self) -> 'None'",
    }
    actual = {name: str(signature(method)) for name, method in (
        ("submit_prompt", ConversationSession.submit_prompt),
        ("observe_response", ConversationSession.observe_response),
        ("reconcile_prompt", ConversationSession.reconcile_prompt),
        ("request_cancellation", ConversationSession.request_cancellation),
        ("close", ConversationSession.close),
    )}
    assert actual == expected


def test_recording_gateway_conforms_and_preserves_submission_outcome() -> None:
    recording = RecordingGateway()
    gateway = _require_gateway(recording)
    conversation_id = ConversationId(uuid4())
    async def submit() -> GatewaySubmissionOutcome:
        session: ConversationSession = await gateway.open_conversation(conversation_id)
        return await session.submit_prompt("hello")

    outcome = asyncio.run(submit())
    assert outcome is GatewaySubmissionOutcome.CONFIRMED
    assert recording.calls == [("open", conversation_id, None), ("submit", conversation_id, "hello")]


def test_orchestration_store_signatures_are_exact() -> None:
    expected = {
        "open": "(self) -> 'None'",
        "close": "(self) -> 'None'",
        "migrate": "(self) -> 'None'",
        "create_conversation": ("(self, conversation_id: 'ConversationId', *, at: 'datetime') -> 'Conversation'"),
        "get_conversation": ("(self, conversation_id: 'ConversationId') -> 'Conversation | None'"),
        "create_or_get_job": (
            "(self, command: 'PromptCommand', *, conversation_id: 'ConversationId | None',"
            " new_conversation_id: 'ConversationId | None', job_id: 'JobId',"
            " correlation_id: 'CorrelationId', created_at: 'datetime',"
            " expires_at: 'datetime') -> 'CreateJobResult'"
        ),
        "get_job": "(self, job_id: 'JobId') -> 'JobSnapshot | None'",
        "get_job_record": "(self, job_id: 'JobId') -> 'JobRecord | None'",
        "get_result": "(self, job_id: 'JobId') -> 'PromptResult | None'",
        "transition_job": (
            "(self, job_id: 'JobId', *, lease_id: 'LeaseId',"
            " execution_id: 'ExecutionId', expected_version: 'int', event: 'JobEvent',"
            " at: 'datetime') -> 'JobSnapshot'"
        ),
        "request_cancellation": ("(self, job_id: 'JobId', *, at: 'datetime') -> 'JobSnapshot'"),
        "claim_next_eligible_job": (
            "(self, *, execution_id: 'ExecutionId', lease_id: 'LeaseId', at: 'datetime',"
            " lease_duration: 'timedelta', max_active_leases: 'int') -> 'ClaimedJob | None'"
        ),
        "renew_lease": (
            "(self, lease_id: 'LeaseId', *, execution_id: 'ExecutionId', at: 'datetime',"
            " lease_duration: 'timedelta') -> 'JobLease'"
        ),
        "release_lease": ("(self, lease_id: 'LeaseId', *, execution_id: 'ExecutionId', at: 'datetime') -> 'None'"),
        "complete_job": (
            "(self, job_id: 'JobId', *, lease_id: 'LeaseId', execution_id: 'ExecutionId',"
            " event: 'JobEvent', expected_version: 'int', response: 'str',"
            " response_fingerprint: 'str', at: 'datetime') -> 'PromptResult'"
        ),
        "expire_due_jobs": "(self, *, at: 'datetime') -> 'tuple[JobId, ...]'",
        "recover_expired_leases": ("(self, *, at: 'datetime') -> 'tuple[JobId, ...]'"),
    }
    actual = {
        name: str(signature(method))
        for name, method in (
            ("open", OrchestrationStore.open),
            ("close", OrchestrationStore.close),
            ("migrate", OrchestrationStore.migrate),
            ("create_conversation", OrchestrationStore.create_conversation),
            ("get_conversation", OrchestrationStore.get_conversation),
            ("create_or_get_job", OrchestrationStore.create_or_get_job),
            ("get_job", OrchestrationStore.get_job),
            ("get_job_record", OrchestrationStore.get_job_record),
            ("get_result", OrchestrationStore.get_result),
            ("transition_job", OrchestrationStore.transition_job),
            ("request_cancellation", OrchestrationStore.request_cancellation),
            ("claim_next_eligible_job", OrchestrationStore.claim_next_eligible_job),
            ("renew_lease", OrchestrationStore.renew_lease),
            ("release_lease", OrchestrationStore.release_lease),
            ("complete_job", OrchestrationStore.complete_job),
            ("expire_due_jobs", OrchestrationStore.expire_due_jobs),
            ("recover_expired_leases", OrchestrationStore.recover_expired_leases),
        )
    }
    assert actual == expected
    assert all(
        iscoroutinefunction(method)
        for method in (
            OrchestrationStore.open,
            OrchestrationStore.close,
            OrchestrationStore.migrate,
            OrchestrationStore.create_conversation,
            OrchestrationStore.get_conversation,
            OrchestrationStore.create_or_get_job,
            OrchestrationStore.get_job,
            OrchestrationStore.get_job_record,
            OrchestrationStore.get_result,
            OrchestrationStore.transition_job,
            OrchestrationStore.request_cancellation,
            OrchestrationStore.claim_next_eligible_job,
            OrchestrationStore.renew_lease,
            OrchestrationStore.release_lease,
            OrchestrationStore.complete_job,
            OrchestrationStore.expire_due_jobs,
            OrchestrationStore.recover_expired_leases,
        )
    )


def test_orchestration_store_fencing_and_expiry_contracts_are_explicit() -> None:
    transition_contract = OrchestrationStore.transition_job.__doc__ or ""
    cancellation_contract = OrchestrationStore.request_cancellation.__doc__ or ""
    completion_contract = OrchestrationStore.complete_job.__doc__ or ""
    expiry_contract = OrchestrationStore.expire_due_jobs.__doc__ or ""
    assert "lease is unexpired" in transition_contract
    assert "own the conversation" in transition_contract
    assert "unfenced caller cancellation" in cancellation_contract
    assert "COMPLETION_CONFIRMED" in completion_contract
    assert "RECONCILED_PROMPT_FOUND_COMPLETE" in completion_contract
    assert "storing the result" in completion_contract
    assert "queue order" in expiry_contract
    assert "Leased due jobs remain fenced" in expiry_contract
