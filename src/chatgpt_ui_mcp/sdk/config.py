"""Module containing public SDK configuration for the chatgpt_ui_mcp package."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path  # noqa: TC003
from typing import ClassVar

from platformdirs import PlatformDirs
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator


_DEFAULT_BROWSER_PROFILE_NAME = "browser-profile"
_DEFAULT_POLL_INTERVAL = timedelta(milliseconds=250)
_DEFAULT_STABILIZATION_INTERVAL = timedelta(seconds=1)
_DEFAULT_LEASE_DURATION = timedelta(seconds=30)
_DEFAULT_LEASE_RENEWAL_INTERVAL = timedelta(seconds=10)
_DEFAULT_GENERATION_TIMEOUT = timedelta(minutes=5)
_DEFAULT_JOB_LIFETIME = timedelta(minutes=15)
_DEFAULT_WAIT_TIMEOUT = timedelta(minutes=5)
_DEFAULT_SHUTDOWN_GRACE = timedelta(seconds=30)
_DEFAULT_SQLITE_BUSY_TIMEOUT = timedelta(seconds=5)
_MODEL_CONFIG = ConfigDict(extra="forbid", frozen=True, strict=True, validate_default=True)


def _default_browser_profile_path() -> Path:
    directories: PlatformDirs = PlatformDirs(appname="chatgpt-ui-mcp", appauthor=False)
    return (directories.user_data_path / _DEFAULT_BROWSER_PROFILE_NAME).resolve()


class ChatGPTUIConfig(BaseModel):
    """Validated configuration for one local SDK-owned runtime."""

    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG

    state_path: Path
    browser_profile_path: Path = Field(default_factory=_default_browser_profile_path)
    namespace: str = "default"
    max_account_concurrency: int = 1
    poll_interval: timedelta = _DEFAULT_POLL_INTERVAL
    stabilization_interval: timedelta = _DEFAULT_STABILIZATION_INTERVAL
    lease_duration: timedelta = _DEFAULT_LEASE_DURATION
    lease_renewal_interval: timedelta = _DEFAULT_LEASE_RENEWAL_INTERVAL
    generation_timeout: timedelta = _DEFAULT_GENERATION_TIMEOUT
    job_lifetime: timedelta = _DEFAULT_JOB_LIFETIME
    default_wait_timeout: timedelta = _DEFAULT_WAIT_TIMEOUT
    shutdown_grace: timedelta = _DEFAULT_SHUTDOWN_GRACE
    sqlite_busy_timeout: timedelta = _DEFAULT_SQLITE_BUSY_TIMEOUT

    @classmethod
    def local(
        cls,
        *,
        state_path: Path,
        browser_profile_path: Path | None = None,
        namespace: str = "default",
        max_account_concurrency: int = 1,
        poll_interval: timedelta = _DEFAULT_POLL_INTERVAL,
        stabilization_interval: timedelta = _DEFAULT_STABILIZATION_INTERVAL,
        lease_duration: timedelta = _DEFAULT_LEASE_DURATION,
        lease_renewal_interval: timedelta = _DEFAULT_LEASE_RENEWAL_INTERVAL,
        generation_timeout: timedelta = _DEFAULT_GENERATION_TIMEOUT,
        job_lifetime: timedelta = _DEFAULT_JOB_LIFETIME,
        default_wait_timeout: timedelta = _DEFAULT_WAIT_TIMEOUT,
        shutdown_grace: timedelta = _DEFAULT_SHUTDOWN_GRACE,
        sqlite_busy_timeout: timedelta = _DEFAULT_SQLITE_BUSY_TIMEOUT,
    ) -> ChatGPTUIConfig:
        """Construct validated local-runtime configuration."""
        profile_path: Path = (
            _default_browser_profile_path() if browser_profile_path is None else browser_profile_path
        )
        return cls(
            state_path=state_path,
            browser_profile_path=profile_path,
            namespace=namespace,
            max_account_concurrency=max_account_concurrency,
            poll_interval=poll_interval,
            stabilization_interval=stabilization_interval,
            lease_duration=lease_duration,
            lease_renewal_interval=lease_renewal_interval,
            generation_timeout=generation_timeout,
            job_lifetime=job_lifetime,
            default_wait_timeout=default_wait_timeout,
            shutdown_grace=shutdown_grace,
            sqlite_busy_timeout=sqlite_busy_timeout,
        )

    @field_validator("state_path", "browser_profile_path")
    @classmethod
    def _resolve_path(cls, value: Path) -> Path:
        return value.expanduser().resolve()

    @field_validator("namespace")
    @classmethod
    def _reject_blank_namespace(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("namespace cannot be blank")
        return value

    @field_validator("max_account_concurrency")
    @classmethod
    def _require_positive_concurrency(cls, value: int) -> int:
        if value < 1:
            raise ValueError("max_account_concurrency must be positive")
        return value

    @field_validator(
        "poll_interval",
        "stabilization_interval",
        "lease_duration",
        "lease_renewal_interval",
        "generation_timeout",
        "job_lifetime",
        "default_wait_timeout",
        "shutdown_grace",
        "sqlite_busy_timeout",
    )
    @classmethod
    def _require_positive_duration(cls, value: timedelta) -> timedelta:
        if value <= timedelta(0):
            raise ValueError("durations must be positive")
        return value

    @model_validator(mode="after")
    def _require_duration_relations(self) -> ChatGPTUIConfig:
        if self.lease_renewal_interval >= self.lease_duration:
            raise ValueError("lease_renewal_interval must be shorter than lease_duration")
        if self.stabilization_interval >= self.generation_timeout:
            raise ValueError("stabilization_interval must be shorter than generation_timeout")
        if self.generation_timeout > self.job_lifetime:
            raise ValueError("generation_timeout cannot exceed job_lifetime")
        return self
