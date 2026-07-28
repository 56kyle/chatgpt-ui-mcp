"""Module containing orchestration identifiers for the chatgpt_ui_mcp package."""

from typing import ClassVar

from pydantic import UUID4
from pydantic import ConfigDict
from pydantic import RootModel
from typing_extensions import override


class _UUID4Identifier(RootModel[UUID4]):
    """Base value type for a non-interchangeable UUID4 identifier."""

    model_config: ClassVar[ConfigDict] = ConfigDict(frozen=True, strict=True)

    @override
    def __str__(self) -> str:
        return str(self.root)


class JobId(_UUID4Identifier):
    """Unique identifier for a durable prompt job."""


class ConversationId(_UUID4Identifier):
    """Unique identifier for a managed conversation."""


class ExecutionId(_UUID4Identifier):
    """Unique identifier for one job execution attempt."""


class LeaseId(_UUID4Identifier):
    """Unique identifier for a worker lease."""


class CorrelationId(_UUID4Identifier):
    """Unique identifier for correlated public operations."""
