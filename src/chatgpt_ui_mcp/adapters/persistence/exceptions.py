"""Module containing persistence adapter exceptions for the chatgpt_ui_mcp package."""


class PersistenceError(Exception):
    """Base exception for persistence adapter failures."""


class StoreNotOpenError(PersistenceError):
    """Raised when an operation requires an open store."""


class MigrationError(PersistenceError):
    """Raised when the durable schema cannot be safely verified or migrated."""


class InvalidConversationModeError(PersistenceError):
    """Raised when job creation does not select exactly one conversation mode."""


class LeaseHeartbeatRegressionError(PersistenceError):
    """Raised when lease renewal attempts to move durable time backward."""


class InvalidCompletionEventError(PersistenceError):
    """Raised when atomic completion receives a non-completion event."""
