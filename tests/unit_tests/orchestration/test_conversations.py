"""Contract tests for conversation write ownership."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from chatgpt_ui_mcp.orchestration import ConversationId
from chatgpt_ui_mcp.orchestration import ConversationWriteBusyError
from chatgpt_ui_mcp.orchestration import ConversationWriteLeaseConflictError
from chatgpt_ui_mcp.orchestration import ConversationWriteOwnership
from chatgpt_ui_mcp.orchestration import ConversationWriteOwnershipError
from chatgpt_ui_mcp.orchestration import ExecutionId
from chatgpt_ui_mcp.orchestration import LeaseId


def _ownership() -> ConversationWriteOwnership:
    return ConversationWriteOwnership(conversation_id=ConversationId(uuid4()))


def test_ownership_with_only_owner_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ = ConversationWriteOwnership(conversation_id=ConversationId(uuid4()), owner=ExecutionId(uuid4()))


def test_ownership_with_only_lease_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ = ConversationWriteOwnership(conversation_id=ConversationId(uuid4()), lease_id=LeaseId(uuid4()))


def test_acquire_when_unowned_assigns_owner() -> None:
    owner = ExecutionId(uuid4())
    assert _ownership().acquire(owner, LeaseId(uuid4())).owner == owner


def test_acquire_when_unowned_assigns_lease() -> None:
    lease = LeaseId(uuid4())
    assert _ownership().acquire(ExecutionId(uuid4()), lease).lease_id == lease


def test_acquire_with_same_owner_and_lease_is_idempotent() -> None:
    owner, lease = ExecutionId(uuid4()), LeaseId(uuid4())
    acquired = _ownership().acquire(owner, lease)
    assert acquired.acquire(owner, lease) is acquired


def test_acquire_with_same_owner_and_other_lease_raises_conflict() -> None:
    owner = ExecutionId(uuid4())
    acquired = _ownership().acquire(owner, LeaseId(uuid4()))
    with pytest.raises(ConversationWriteLeaseConflictError):
        _ = acquired.acquire(owner, LeaseId(uuid4()))


def test_acquire_with_other_owner_raises_busy() -> None:
    acquired = _ownership().acquire(ExecutionId(uuid4()), LeaseId(uuid4()))
    with pytest.raises(ConversationWriteBusyError):
        _ = acquired.acquire(ExecutionId(uuid4()), LeaseId(uuid4()))


def test_release_with_owner_and_lease_clears_owner() -> None:
    owner, lease = ExecutionId(uuid4()), LeaseId(uuid4())
    assert _ownership().acquire(owner, lease).release(owner, lease).owner is None


def test_release_with_owner_and_lease_clears_lease() -> None:
    owner, lease = ExecutionId(uuid4()), LeaseId(uuid4())
    assert _ownership().acquire(owner, lease).release(owner, lease).lease_id is None


def test_release_with_other_owner_raises_ownership_error() -> None:
    acquired = _ownership().acquire(ExecutionId(uuid4()), LeaseId(uuid4()))
    with pytest.raises(ConversationWriteOwnershipError):
        _ = acquired.release(ExecutionId(uuid4()), LeaseId(uuid4()))


def test_release_with_other_lease_raises_lease_conflict() -> None:
    owner = ExecutionId(uuid4())
    acquired = _ownership().acquire(owner, LeaseId(uuid4()))
    with pytest.raises(ConversationWriteLeaseConflictError):
        _ = acquired.release(owner, LeaseId(uuid4()))


def test_release_when_unowned_raises_ownership_error() -> None:
    with pytest.raises(ConversationWriteOwnershipError):
        _ = _ownership().release(ExecutionId(uuid4()), LeaseId(uuid4()))
