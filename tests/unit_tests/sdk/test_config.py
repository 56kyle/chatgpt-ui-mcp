from datetime import timedelta
from pathlib import Path

import pytest
from platformdirs import PlatformDirs
from pydantic import ValidationError

from chatgpt_ui_mcp.sdk.config import ChatGPTUIConfig


def test_local_with_defaults(tmp_path: Path) -> None:
    state_path = tmp_path / "state.db"

    config = ChatGPTUIConfig.local(state_path=state_path)

    expected_profile = (
        PlatformDirs(appname="chatgpt-ui-mcp", appauthor=False).user_data_path / "browser-profile"
    ).resolve()
    assert config.state_path == state_path.resolve()
    assert config.browser_profile_path == expected_profile
    assert config.namespace == "default"
    assert config.max_account_concurrency == 1
    assert config.poll_interval == timedelta(milliseconds=250)
    assert config.stabilization_interval == timedelta(seconds=1)
    assert config.lease_duration == timedelta(seconds=30)
    assert config.lease_renewal_interval == timedelta(seconds=10)
    assert config.generation_timeout == timedelta(minutes=5)
    assert config.job_lifetime == timedelta(minutes=15)
    assert config.default_wait_timeout == timedelta(minutes=5)
    assert config.shutdown_grace == timedelta(seconds=30)
    assert config.sqlite_busy_timeout == timedelta(seconds=5)


def test_local_with_explicit_profile_path(tmp_path: Path) -> None:
    profile_path = tmp_path / "profile"

    config = ChatGPTUIConfig.local(
        state_path=tmp_path / "state.db",
        browser_profile_path=profile_path,
    )

    assert config.browser_profile_path == profile_path.resolve()


def test_local_is_frozen(tmp_path: Path) -> None:
    config = ChatGPTUIConfig.local(state_path=tmp_path / "state.db")
    field_name = "namespace"

    with pytest.raises(ValidationError):
        setattr(config, field_name, "changed")


@pytest.mark.parametrize(
    ("field_name", "field_value"),
    [
        ("poll_interval", timedelta(0)),
        ("stabilization_interval", timedelta(0)),
        ("lease_duration", timedelta(0)),
        ("lease_renewal_interval", timedelta(0)),
        ("generation_timeout", timedelta(0)),
        ("job_lifetime", timedelta(0)),
        ("default_wait_timeout", timedelta(0)),
        ("shutdown_grace", timedelta(0)),
        ("sqlite_busy_timeout", timedelta(0)),
    ],
)
def test_local_with_nonpositive_duration(
    tmp_path: Path,
    field_name: str,
    field_value: timedelta,
) -> None:
    values = {"state_path": tmp_path / "state.db", field_name: field_value}

    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.model_validate(values)


@pytest.mark.parametrize(
    "values",
    [
        {
            "lease_duration": timedelta(seconds=30),
            "lease_renewal_interval": timedelta(seconds=30),
        },
        {
            "stabilization_interval": timedelta(minutes=5),
            "generation_timeout": timedelta(minutes=5),
        },
        {
            "generation_timeout": timedelta(minutes=16),
            "job_lifetime": timedelta(minutes=15),
        },
    ],
)
def test_local_with_invalid_duration_relation(
    tmp_path: Path,
    values: dict[str, timedelta],
) -> None:
    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.model_validate({"state_path": tmp_path / "state.db", **values})


def test_local_with_blank_namespace(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.local(state_path=tmp_path / "state.db", namespace=" ")


def test_local_rejects_bool_concurrency(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.model_validate(
            {
                "state_path": tmp_path / "state.db",
                "max_account_concurrency": True,
            }
        )


def test_local_rejects_numeric_duration(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.model_validate(
            {
                "state_path": tmp_path / "state.db",
                "poll_interval": 0.25,
            }
        )


def test_local_rejects_string_path(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        _ = ChatGPTUIConfig.model_validate({"state_path": str(tmp_path / "state.db")})
