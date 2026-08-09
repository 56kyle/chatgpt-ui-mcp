"""Contract tests for the MCP server adapter."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from contextlib import asynccontextmanager
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import TypeVar
from typing import cast
from uuid import UUID
from uuid import uuid1
from uuid import uuid4

import anyio
import mcp_types
import pytest
from mcp import ClientSession
from mcp.shared.exceptions import MCPError
from mcp.shared.memory import create_client_server_memory_streams
from pydantic import BaseModel
from pydantic import JsonValue
from pydantic import TypeAdapter

from chatgpt_ui_mcp import ChatGPTUIConfig
from chatgpt_ui_mcp import ConversationId
from chatgpt_ui_mcp import CorrelationId
from chatgpt_ui_mcp import JobId
from chatgpt_ui_mcp import JobState
from chatgpt_ui_mcp.constants import PACKAGE_VERSION
from chatgpt_ui_mcp.mcp import create_server
from chatgpt_ui_mcp.mcp.server import _TOOL_REGISTRY  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.mcp.server import _registry  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.mcp.server import _safe_model_schema  # pyright: ignore[reportPrivateUsage] - direct contract pin
from chatgpt_ui_mcp.sdk import Capabilities
from chatgpt_ui_mcp.sdk import ChatGPTUIError
from chatgpt_ui_mcp.sdk import Conversation
from chatgpt_ui_mcp.sdk import LoginResult
from chatgpt_ui_mcp.sdk import LoginState
from chatgpt_ui_mcp.sdk import LoginStatus
from chatgpt_ui_mcp.sdk import PromptCommand
from chatgpt_ui_mcp.sdk import PromptJob
from chatgpt_ui_mcp.sdk import PromptResult
from chatgpt_ui_mcp.sdk import PublicError
from chatgpt_ui_mcp.sdk import PublicErrorCode
from chatgpt_ui_mcp.sdk import RetryDisposition


if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from mcp.server.lowlevel import Server


_LifespanT = TypeVar("_LifespanT")
_JSON_OBJECT = TypeAdapter(dict[str, JsonValue])
_JSON_OBJECTS = TypeAdapter(list[dict[str, JsonValue]])

_NOW = datetime(2026, 7, 29, 12, tzinfo=timezone.utc)
_JOB_ID = JobId(UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"))
_CONVERSATION_ID = ConversationId(UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"))
_TOOL_NAMES = (
    "chatgpt_start_prompt",
    "chatgpt_ask",
    "chatgpt_create_conversation",
    "chatgpt_continue_conversation",
    "chatgpt_get_job",
    "chatgpt_get_result",
    "chatgpt_cancel_job",
    "chatgpt_login_status",
    "chatgpt_establish_session",
    "chatgpt_capabilities",
)
_TOOL_DESCRIPTIONS = (
    "Start an independent durable prompt job.",
    "Start a prompt job and wait for a bounded result.",
    "Create managed local conversation state.",
    "Start a durable serialized conversation prompt job.",
    "Read durable prompt job state.",
    "Read a completed prompt result.",
    "Request cooperative durable job cancellation.",
    "Read credential-free operational login state.",
    "Attempt to establish the browser authentication session.",
    "Read supported features and configured limits.",
)
_DUPLICATE_TOOL_NAME_MESSAGE = f"duplicate MCP tool name: {_TOOL_NAMES[0]}"
_PROMPT_SCHEMA: dict[str, JsonValue] = {
    "additionalProperties": False,
    "properties": {
        "prompt": {"title": "Prompt", "type": "string"},
        "idempotency_key": {"title": "Idempotency Key", "type": "string"},
    },
    "required": ["prompt", "idempotency_key"],
    "title": "_PromptInput",
    "type": "object",
}
_ASK_SCHEMA: dict[str, JsonValue] = {
    "additionalProperties": False,
    "properties": {
        "prompt": {"title": "Prompt", "type": "string"},
        "idempotency_key": {"title": "Idempotency Key", "type": "string"},
        "timeout_seconds": {"title": "Timeout Seconds", "type": "number"},
    },
    "required": ["prompt", "idempotency_key", "timeout_seconds"],
    "title": "_AskInput",
    "type": "object",
}
_NO_INPUT_SCHEMA: dict[str, JsonValue] = {
    "additionalProperties": False,
    "properties": {},
    "title": "_NoInput",
    "type": "object",
}
_CONTINUE_SCHEMA: dict[str, JsonValue] = {
    "additionalProperties": False,
    "properties": {
        "prompt": {"title": "Prompt", "type": "string"},
        "idempotency_key": {"title": "Idempotency Key", "type": "string"},
        "conversation_id": {
            "format": "uuid4",
            "title": "Conversation Id",
            "type": "string",
        },
    },
    "required": ["prompt", "idempotency_key", "conversation_id"],
    "title": "_ContinueConversationInput",
    "type": "object",
}
_JOB_SCHEMA: dict[str, JsonValue] = {
    "additionalProperties": False,
    "properties": {
        "job_id": {"format": "uuid4", "title": "Job Id", "type": "string"},
    },
    "required": ["job_id"],
    "title": "_JobInput",
    "type": "object",
}
_INPUT_SCHEMAS: tuple[dict[str, JsonValue], ...] = (
    _PROMPT_SCHEMA,
    _ASK_SCHEMA,
    _NO_INPUT_SCHEMA,
    _CONTINUE_SCHEMA,
    _JOB_SCHEMA,
    _JOB_SCHEMA,
    _JOB_SCHEMA,
    _NO_INPUT_SCHEMA,
    _NO_INPUT_SCHEMA,
    _NO_INPUT_SCHEMA,
)
_ANNOTATIONS: tuple[tuple[bool, bool, bool, bool], ...] = (
    (False, True, False, True),
    (False, True, False, True),
    (False, False, False, False),
    (False, True, False, True),
    (True, True, False, False),
    (True, True, False, False),
    (False, True, True, True),
    (True, True, False, True),
    (False, False, False, True),
    (True, True, False, False),
)
_OUTPUT_SCHEMA_SHA256 = (
    "86200952337601f23bc9e8b21fefeaa85e10fa17e041890e8479417b0d785071",
    "e26099de150941bfab2241cb6228232d2378958e203da098b7e7703be5c07dbc",
    "fdaa7ac5bc16fe10503687a736ebd81db3cdddfb09b6b5f073b8238ef9b7fa5b",
    "86200952337601f23bc9e8b21fefeaa85e10fa17e041890e8479417b0d785071",
    "86200952337601f23bc9e8b21fefeaa85e10fa17e041890e8479417b0d785071",
    "e26099de150941bfab2241cb6228232d2378958e203da098b7e7703be5c07dbc",
    "86200952337601f23bc9e8b21fefeaa85e10fa17e041890e8479417b0d785071",
    "cd3addf35d09dbb33e795f9fd10bec222df63eaff53511a4e4e03e57f63f99a3",
    "235b078e68f98f0616bdaf4644749d5a5942e840cd26258f94d652d549ea7323",
    "9eff4d4e9b7177dfb502df9e036fa7e5886d128626fa9a0002e3c5ddd195ac0a",
)
_INVALID_ARGUMENT_CASES = (
    ("chatgpt_start_prompt", {"prompt": "", "idempotency_key": "key"}),
    ("chatgpt_start_prompt", {"prompt": "prompt", "idempotency_key": " "}),
    ("chatgpt_start_prompt", {"prompt": "prompt", "idempotency_key": "key", "extra": True}),
    ("chatgpt_ask", {"prompt": "prompt", "idempotency_key": "key"}),
    (
        "chatgpt_ask",
        {"prompt": "prompt", "idempotency_key": "key", "timeout_seconds": 0.0},
    ),
    (
        "chatgpt_ask",
        {"prompt": "prompt", "idempotency_key": "key", "timeout_seconds": math.inf},
    ),
    (
        "chatgpt_continue_conversation",
        {
            "prompt": "prompt",
            "idempotency_key": "key",
            "conversation_id": str(uuid1()),
        },
    ),
    ("chatgpt_get_job", {"job_id": "not-a-uuid"}),
    ("chatgpt_create_conversation", {"extra": True}),
)


def _prompt_job() -> PromptJob:
    return PromptJob(
        id=_JOB_ID,
        conversation_id=_CONVERSATION_ID,
        state=JobState.QUEUED,
        created_at=_NOW,
        updated_at=_NOW,
        expires_at=_NOW + timedelta(minutes=15),
    )


def _prompt_result() -> PromptResult:
    return PromptResult(
        job_id=_JOB_ID,
        conversation_id=_CONVERSATION_ID,
        response="Completed response.",
        completed_at=_NOW,
    )


def _public_error() -> PublicError:
    return PublicError(
        code=PublicErrorCode.NOT_FOUND,
        message="The requested object does not exist.",
        retry=RetryDisposition.NEVER,
        correlation_id=CorrelationId(uuid4()),
        job_id=_JOB_ID,
    )


class _FakePrompts:
    def __init__(self) -> None:
        self.started: list[tuple[PromptCommand, ConversationId | None]] = []
        self.asked: list[tuple[PromptCommand, timedelta, ConversationId | None]] = []
        self.failure: Exception | None = None

    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> PromptJob:
        self.started.append((command, conversation_id))
        if self.failure is not None:
            raise self.failure
        return _prompt_job()

    async def ask(
        self,
        command: PromptCommand,
        *,
        timeout: timedelta,
        conversation_id: ConversationId | None = None,
    ) -> PromptResult:
        self.asked.append((command, timeout, conversation_id))
        if self.failure is not None:
            raise self.failure
        return _prompt_result()


class _FakeJobs:
    def __init__(self) -> None:
        self.cancelled: list[JobId] = []

    async def get(self, job_id: JobId) -> PromptJob:
        assert job_id == _JOB_ID
        return _prompt_job()

    async def get_result(self, job_id: JobId) -> PromptResult:
        assert job_id == _JOB_ID
        return _prompt_result()

    async def cancel(self, job_id: JobId) -> PromptJob:
        self.cancelled.append(job_id)
        return _prompt_job()


class _FakeConversations:
    async def create(self) -> Conversation:
        return Conversation(id=_CONVERSATION_ID, created_at=_NOW, updated_at=_NOW)


class _FakeSystem:
    async def login_status(self) -> LoginStatus:
        return LoginStatus(state=LoginState.UNKNOWN, checked_at=_NOW)

    async def establish_session(self) -> LoginResult:
        return LoginResult(
            status=LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_NOW),
        )

    async def capabilities(self) -> Capabilities:
        return Capabilities(
            package_version="0.0.0",
            max_account_concurrency=1,
            supports_managed_conversations=True,
            supports_cancellation=True,
            supports_mcp_tasks=False,
            job_states=tuple(JobState),
            default_wait_timeout=timedelta(minutes=5),
        )


class _FakeClient:
    def __init__(self) -> None:
        self.prompts: _FakePrompts = _FakePrompts()
        self.jobs: _FakeJobs = _FakeJobs()
        self.conversations: _FakeConversations = _FakeConversations()
        self.system: _FakeSystem = _FakeSystem()


class _FakeClientFactory:
    def __init__(self, client: _FakeClient) -> None:
        self.client: _FakeClient = client
        self.configs: list[ChatGPTUIConfig] = []
        self.exits: int = 0

    @asynccontextmanager
    async def __call__(self, config: ChatGPTUIConfig) -> AsyncGenerator[_FakeClient, None]:
        self.configs.append(config)
        try:
            yield self.client
        finally:
            self.exits += 1


@asynccontextmanager
async def _connected_session(
    server: Server[_LifespanT],
) -> AsyncGenerator[ClientSession, None]:
    async with (
        create_client_server_memory_streams() as (client_streams, server_streams),
        anyio.create_task_group() as task_group,
    ):
        _ = task_group.start_soon(
            server.run,
            server_streams[0],
            server_streams[1],
            server.create_initialization_options(),
        )
        async with ClientSession(*client_streams) as session:
            _ = await session.initialize()
            yield session
        task_group.cancel_scope.cancel()


def _config(tmp_path: Path) -> ChatGPTUIConfig:
    return ChatGPTUIConfig.local(
        state_path=tmp_path / "mcp.db",
        browser_profile_path=tmp_path / "browser-profile",
    )


def test_create_server_initialization_version_matches_package_version(tmp_path: Path) -> None:
    server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(_FakeClient()))

    assert server.create_initialization_options().server_version == PACKAGE_VERSION


def _assert_wire_payload(result: mcp_types.CallToolResult) -> dict[str, JsonValue]:
    assert len(result.content) == 1
    content = result.content[0]
    assert isinstance(content, mcp_types.TextContent)
    payload: dict[str, JsonValue] = _JSON_OBJECT.validate_python(cast("object", result.structured_content))
    assert _JSON_OBJECT.validate_json(content.text) == payload
    assert content.text == json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return payload


def _output_schema(tool: mcp_types.Tool) -> dict[str, JsonValue]:
    assert tool.output_schema is not None
    return _JSON_OBJECT.validate_python(tool.output_schema)


async def _listed_tools(tmp_path: Path) -> list[mcp_types.Tool]:
    fake = _FakeClient()
    server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))
    async with _connected_session(server) as session:
        return (await session.list_tools()).tools


def test_list_tools_has_exact_catalog(tmp_path: Path) -> None:
    tools: list[mcp_types.Tool] = asyncio.run(_listed_tools(tmp_path))

    assert tuple(tool.name for tool in tools) == _TOOL_NAMES


def test_list_tools_has_exact_descriptions(tmp_path: Path) -> None:
    tools: list[mcp_types.Tool] = asyncio.run(_listed_tools(tmp_path))

    assert tuple(tool.description for tool in tools) == _TOOL_DESCRIPTIONS


def test__registry_rejects_duplicate_names() -> None:
    definition = next(iter(_TOOL_REGISTRY.values()))

    with pytest.raises(ValueError, match=_DUPLICATE_TOOL_NAME_MESSAGE):
        _ = _registry((definition, definition))


def test__registry_returns_immutable_mapping() -> None:
    registry = _registry(tuple(_TOOL_REGISTRY.values()))
    definition = next(iter(registry.values()))

    with pytest.raises(TypeError):
        cast("dict[str, object]", registry)["another_tool"] = definition


def test_list_tools_has_exact_input_schemas(tmp_path: Path) -> None:
    tools: list[mcp_types.Tool] = asyncio.run(_listed_tools(tmp_path))

    assert tuple(tool.input_schema for tool in tools) == _INPUT_SCHEMAS


def test_list_tools_has_exact_annotations(tmp_path: Path) -> None:
    tools: list[mcp_types.Tool] = asyncio.run(_listed_tools(tmp_path))

    assert (
        tuple(
            (
                tool.annotations.read_only_hint,
                tool.annotations.idempotent_hint,
                tool.annotations.destructive_hint,
                tool.annotations.open_world_hint,
            )
            for tool in tools
            if tool.annotations is not None
        )
        == _ANNOTATIONS
    )


def test_list_tools_has_exact_output_envelopes(tmp_path: Path) -> None:
    tools: list[mcp_types.Tool] = asyncio.run(_listed_tools(tmp_path))
    output_schemas: tuple[dict[str, JsonValue], ...] = tuple(_output_schema(tool) for tool in tools)
    fingerprints: tuple[str, ...] = tuple(
        hashlib.sha256(
            json.dumps(schema, sort_keys=True, separators=(",", ":")).encode(),
        ).hexdigest()
        for schema in output_schemas
    )

    assert fingerprints == _OUTPUT_SCHEMA_SHA256


def test__safe_model_schema_inlines_safe_references() -> None:
    schema: dict[str, JsonValue] = _safe_model_schema(PromptJob)
    serialized: str = json.dumps(schema)

    assert '"$ref"' not in serialized
    assert '"$defs"' not in serialized
    assert '"correlation_id"' not in serialized


_SUCCESS_CASES: tuple[tuple[str, dict[str, object], BaseModel], ...] = (
    (
        "chatgpt_start_prompt",
        {"prompt": "Start.", "idempotency_key": "start-success"},
        _prompt_job(),
    ),
    (
        "chatgpt_ask",
        {"prompt": "Ask.", "idempotency_key": "ask-success", "timeout_seconds": 1.0},
        _prompt_result(),
    ),
    ("chatgpt_create_conversation", {}, Conversation(id=_CONVERSATION_ID, created_at=_NOW, updated_at=_NOW)),
    (
        "chatgpt_continue_conversation",
        {
            "prompt": "Continue.",
            "idempotency_key": "continue-success",
            "conversation_id": str(_CONVERSATION_ID),
        },
        _prompt_job(),
    ),
    ("chatgpt_get_job", {"job_id": str(_JOB_ID)}, _prompt_job()),
    ("chatgpt_get_result", {"job_id": str(_JOB_ID)}, _prompt_result()),
    ("chatgpt_cancel_job", {"job_id": str(_JOB_ID)}, _prompt_job()),
    ("chatgpt_login_status", {}, LoginStatus(state=LoginState.UNKNOWN, checked_at=_NOW)),
    (
        "chatgpt_establish_session",
        {},
        LoginResult(status=LoginStatus(state=LoginState.AUTHENTICATED, checked_at=_NOW)),
    ),
    (
        "chatgpt_capabilities",
        {},
        Capabilities(
            package_version="0.0.0",
            max_account_concurrency=1,
            supports_managed_conversations=True,
            supports_cancellation=True,
            supports_mcp_tasks=False,
            job_states=tuple(JobState),
            default_wait_timeout=timedelta(minutes=5),
        ),
    ),
)


@pytest.mark.parametrize(("tool_name", "arguments", "expected"), _SUCCESS_CASES)
def test_call_tool_success_dispatches_exact_result(
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, object],
    expected: BaseModel,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(tool_name, arguments)

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is False
        expected_result: dict[str, JsonValue] = _JSON_OBJECT.validate_python(expected.model_dump(mode="json"))
        assert _assert_wire_payload(result) == {"result": expected_result}

    asyncio.run(exercise())


def test_call_tool_with_unknown_name_returns_method_not_found(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(_FakeClient()))

        async with _connected_session(server) as session:
            with pytest.raises(MCPError) as error:
                _ = await session.call_tool("not_a_registered_tool", {})

        assert (error.value.code, error.value.message) == (
            mcp_types.METHOD_NOT_FOUND,
            "Unknown MCP tool.",
        )

    asyncio.run(exercise())


def test_call_tool_success_has_exact_envelope_and_matching_text(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_start_prompt",
                {"prompt": "Do durable work.", "idempotency_key": "durable-1"},
            )

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is False
        payload = _assert_wire_payload(result)
        assert set(payload) == {"result"}
        assert payload["result"] == _prompt_job().model_dump(mode="json")

    asyncio.run(exercise())


def test_call_tool_controlled_error_is_safe_and_has_no_correlation_id(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        fake.prompts.failure = ChatGPTUIError(_public_error())
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_start_prompt",
                {"prompt": "Find work.", "idempotency_key": "missing-1"},
            )

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is True
        payload = _assert_wire_payload(result)
        assert set(payload) == {"error"}
        assert payload["error"] == {
            "code": "NOT_FOUND",
            "message": "The requested object does not exist.",
            "retry": "NEVER",
            "job_id": str(_JOB_ID),
            "conversation_id": None,
        }
        assert chr(34) + "correlation_id" + chr(34) not in json.dumps(payload)

    asyncio.run(exercise())


@pytest.mark.parametrize(("tool_name", "arguments"), _INVALID_ARGUMENT_CASES)
def test_call_tool_with_invalid_arguments(
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, object],
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(tool_name, arguments)

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is True
        payload = _assert_wire_payload(result)
        assert isinstance(payload["error"], dict)
        assert payload["error"]["code"] == "INVALID_REQUEST"
        assert fake.prompts.started == []
        assert fake.prompts.asked == []

    asyncio.run(exercise())


def test_chatgpt_ask_converts_required_timeout_to_timedelta(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_ask",
                {
                    "prompt": "Wait for this.",
                    "idempotency_key": "wait-1",
                    "timeout_seconds": 2.5,
                },
            )

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is False
        assert fake.prompts.asked == [
            (
                PromptCommand(prompt="Wait for this.", idempotency_key="wait-1"),
                timedelta(seconds=2.5),
                None,
            )
        ]

    asyncio.run(exercise())


def test_chatgpt_continue_conversation_starts_and_returns_prompt_job(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_continue_conversation",
                {
                    "prompt": "Continue.",
                    "idempotency_key": "continue-1",
                    "conversation_id": str(_CONVERSATION_ID),
                },
            )

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is False
        assert _assert_wire_payload(result) == {"result": _prompt_job().model_dump(mode="json")}
        assert fake.prompts.started == [
            (
                PromptCommand(prompt="Continue.", idempotency_key="continue-1"),
                _CONVERSATION_ID,
            )
        ]
        assert fake.prompts.asked == []

    asyncio.run(exercise())


def test_server_lifespan_owns_exactly_one_client(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        factory = _FakeClientFactory(fake)
        config = _config(tmp_path)
        server = create_server(config, client_factory=factory)

        async with _connected_session(server) as session:
            _ = await session.call_tool("chatgpt_login_status", {})
            _ = await session.call_tool("chatgpt_capabilities", {})
            assert factory.configs == [config]
            assert factory.exits == 0

        assert factory.exits == 1

    asyncio.run(exercise())


def test_unexpected_error_is_sanitized_without_credential_marker(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        credential_marker = "SECRET_SESSION_COOKIE"
        fake = _FakeClient()
        fake.prompts.failure = RuntimeError(credential_marker)
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_start_prompt",
                {"prompt": "Fail safely.", "idempotency_key": "safe-1"},
            )

        assert isinstance(result, mcp_types.CallToolResult)
        assert result.is_error is True
        payload = _assert_wire_payload(result)
        serialized = json.dumps(payload)
        assert credential_marker not in serialized
        assert payload["error"] == {
            "code": "INTERNAL_ERROR",
            "message": "The MCP adapter encountered an unexpected internal error.",
            "retry": "NEVER",
            "job_id": None,
            "conversation_id": None,
        }

    asyncio.run(exercise())


def test_disconnect_does_not_cancel_started_durable_work(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        fake = _FakeClient()
        server = create_server(_config(tmp_path), client_factory=_FakeClientFactory(fake))

        async with _connected_session(server) as session:
            result = await session.call_tool(
                "chatgpt_start_prompt",
                {"prompt": "Keep running.", "idempotency_key": "durable-disconnect"},
            )
            assert isinstance(result, mcp_types.CallToolResult)
            assert result.is_error is False

        assert len(fake.prompts.started) == 1
        assert fake.jobs.cancelled == []

    asyncio.run(exercise())
