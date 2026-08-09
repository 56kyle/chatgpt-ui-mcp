"""Module containing persistence adapter exceptions for the chatgpt_ui_mcp package."""


class PersistenceError(Exception):
    """Base exception for persistence adapter failures."""


class StoreNotOpenError(PersistenceError):
    """Raised when an operation requires an open store."""


class StorageUnavailableError(PersistenceError):
    """Raised when local durable storage is temporarily unavailable."""


class MigrationError(PersistenceError):
    """Base exception for controlled schema migration failures."""


class IncompatibleMigrationHistoryError(MigrationError):
    """Raised when stored or embedded migration history is incompatible."""


class MigrationExecutionError(MigrationError):
    """Raised when migration execution fails for a retryable storage reason."""


class InvalidConversationModeError(PersistenceError):
    """Raised when job creation does not select exactly one conversation mode."""


class LeaseHeartbeatRegressionError(PersistenceError):
    """Raised when lease renewal attempts to move durable time backward."""


class InvalidCompletionEventError(PersistenceError):
    """Raised when atomic completion receives a non-completion event."""
