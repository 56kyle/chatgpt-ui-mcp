"""Module containing application component-status contracts for the chatgpt_ui_mcp package."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Protocol


class ApplicationComponent(str, Enum):
    """Application-owned components observable through system health."""

    PERSISTENCE = "PERSISTENCE"
    RUNTIME = "RUNTIME"
    CONVERSATION_GATEWAY = "CONVERSATION_GATEWAY"
    AUTHENTICATION = "AUTHENTICATION"


class ApplicationComponentStatus(str, Enum):
    """Operational status of an application component."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNAVAILABLE = "UNAVAILABLE"


@dataclass(frozen=True, slots=True)
class ComponentStatusObservation:
    """Typed operational observation from one application component."""

    component: ApplicationComponent
    status: ApplicationComponentStatus
    message: str | None = None

    def __post_init__(self) -> None:
        """Reject a blank optional diagnostic message."""
        if self.message is not None and not self.message.strip():
            raise ValueError("component status message cannot be blank")


class ComponentStatusProvider(Protocol):
    """Observe one application-owned component without SDK coupling."""

    async def status(self) -> ComponentStatusObservation:
        """Return the current component observation."""
        ...
