"""Module containing conversation lifecycle and ownership rules for the chatgpt_ui_mcp package."""

from __future__ import annotations

from typing import ClassVar

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import model_validator

from chatgpt_ui_mcp.orchestration.exceptions import ConversationWriteBusyError
from chatgpt_ui_mcp.orchestration.exceptions import ConversationWriteLeaseConflictError
from chatgpt_ui_mcp.orchestration.exceptions import ConversationWriteOwnershipError
from chatgpt_ui_mcp.orchestration.identifiers import ConversationId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import ExecutionId  # noqa: TC001
from chatgpt_ui_mcp.orchestration.identifiers import LeaseId  # noqa: TC001


class ConversationWriteOwnership(BaseModel):
    """Immutable conversation write-ownership value."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    conversation_id: ConversationId
    owner: ExecutionId | None = None
    lease_id: LeaseId | None = None

    @model_validator(mode="after")
    def _require_complete_ownership(self) -> ConversationWriteOwnership:
        if (self.owner is None) != (self.lease_id is None):
            raise ValueError("owner and lease_id must be present together")
        return self

    def acquire(self, requester: ExecutionId, lease_id: LeaseId) -> ConversationWriteOwnership:
        """Acquire ownership idempotently or report a competing owner."""
        if self.owner is None:
            return self.model_copy(update={"owner": requester, "lease_id": lease_id})
        if self.owner == requester:
            if self.lease_id == lease_id:
                return self
            raise ConversationWriteLeaseConflictError(requester, self._active_lease_id(), lease_id)
        raise ConversationWriteBusyError(self.owner, requester)

    def release(self, requester: ExecutionId, lease_id: LeaseId) -> ConversationWriteOwnership:
        """Release ownership only when requested by its current owner."""
        if self.owner == requester and self.lease_id != lease_id:
            raise ConversationWriteLeaseConflictError(requester, self._active_lease_id(), lease_id)
        if self.owner != requester:
            raise ConversationWriteOwnershipError(self.owner, requester)
        return self.model_copy(update={"owner": None, "lease_id": None})

    def _active_lease_id(self) -> LeaseId:
        if self.lease_id is None:
            raise ValueError("owned conversations require a lease")
        return self.lease_id
