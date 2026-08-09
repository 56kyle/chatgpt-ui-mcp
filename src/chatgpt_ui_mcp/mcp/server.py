"""Module containing the low-level MCP server adapter."""

from __future__ import annotations

import json
import logging
import math
from collections.abc import AsyncGenerator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import Annotated
from typing import ClassVar
from typing import Generic
from typing import Protocol
from typing import TypeAlias
from typing import TypeVar
from typing import cast
from uuid import UUID
from uuid import uuid4

import mcp_types as mcp_types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from mcp.shared.exceptions import MCPError
from pydantic import UUID4
from pydantic import AfterValidator
from pydantic import BaseModel
from pydantic import BeforeValidator
from pydantic import ConfigDict
from pydantic import ValidationError
from pydantic import field_validator

from chatgpt_ui_mcp import ChatGPTUI
from chatgpt_ui_mcp import ChatGPTUIConfig
from chatgpt_ui_mcp import ConversationId
from chatgpt_ui_mcp import CorrelationId
from chatgpt_ui_mcp import JobId
from chatgpt_ui_mcp.constants import PACKAGE_VERSION
from chatgpt_ui_mcp.sdk import Capabilities
from chatgpt_ui_mcp.sdk import ChatGPTUIError
from chatgpt_ui_mcp.sdk import Conversation
from chatgpt_ui_mcp.sdk import LoginResult
from chatgpt_ui_mcp.sdk import LoginStatus
from chatgpt_ui_mcp.sdk import PromptCommand
from chatgpt_ui_mcp.sdk import PromptJob
from chatgpt_ui_mcp.sdk import PromptResult
from chatgpt_ui_mcp.sdk import PublicError
from chatgpt_ui_mcp.sdk import PublicErrorCode
from chatgpt_ui_mcp.sdk import RetryDisposition


if TYPE_CHECKING:
    from mcp.server.context import ServerRequestContext


_LOGGER = logging.getLogger(__name__)
_MODEL_CONFIG = ConfigDict(extra="forbid", frozen=True, strict=True)
_INTERNAL_ERROR_MESSAGE = "The MCP adapter encountered an unexpected internal error."
_INVALID_ARGUMENTS_MESSAGE = "Tool arguments do not match the required schema."
_UNKNOWN_TOOL_MESSAGE = "Unknown MCP tool."
_JsonScalar: TypeAlias = bool | int | float | str | None
_JsonValue: TypeAlias = _JsonScalar | list["_JsonValue"] | dict[str, "_JsonValue"]
_ToolInputT = TypeVar("_ToolInputT", bound="_ToolInput")
_ToolResultT = TypeVar("_ToolResultT", bound=BaseModel)


def _require_nonblank(value: str) -> str:
    if not value.strip():
        raise ValueError("value cannot be blank")
    return value


def _parse_uuid4(value: object) -> UUID:
    if not isinstance(value, str):
        raise ValueError("identifier must be a UUID string")
    try:
        parsed: UUID = UUID(value)
    except ValueError as error:
        raise ValueError("identifier must be a UUID string") from error
    if parsed.version != 4:
        raise ValueError("identifier must be a UUID version 4 string")
    return parsed


NonblankString = Annotated[str, AfterValidator(_require_nonblank)]
WireUUID4 = Annotated[UUID4, BeforeValidator(_parse_uuid4)]


class _ToolInput(BaseModel):
    model_config: ClassVar[ConfigDict] = _MODEL_CONFIG


class _PromptInput(_ToolInput):
    prompt: NonblankString
    idempotency_key: NonblankString


class _AskInput(_PromptInput):
    timeout_seconds: float

    @field_validator("timeout_seconds")
    @classmethod
    def _require_finite_positive_timeout(cls, value: float) -> float:
        if not math.isfinite(value) or value <= 0:
            raise ValueError("timeout_seconds must be finite and positive")
        try:
            _ = timedelta(seconds=value)
        except OverflowError as error:
            raise ValueError("timeout_seconds is too large") from error
        return value


class _ContinueConversationInput(_PromptInput):
    conversation_id: WireUUID4


class _JobInput(_ToolInput):
    job_id: WireUUID4


class _NoInput(_ToolInput):
    pass


class _Prompts(Protocol):
    async def start(
        self,
        command: PromptCommand,
        *,
        conversation_id: ConversationId | None = None,
    ) -> PromptJob: ...

    async def ask(
        self,
        command: PromptCommand,
        *,
        timeout: timedelta,
        conversation_id: ConversationId | None = None,
    ) -> PromptResult: ...


class _Jobs(Protocol):
    async def get(self, job_id: JobId) -> PromptJob: ...

    async def get_result(self, job_id: JobId) -> PromptResult: ...

    async def cancel(self, job_id: JobId) -> PromptJob: ...


class _Conversations(Protocol):
    async def create(self) -> Conversation: ...


class _System(Protocol):
    async def login_status(self) -> LoginStatus: ...

    async def establish_session(self) -> LoginResult: ...

    async def capabilities(self) -> Capabilities: ...


class _Client(Protocol):
    @property
    def prompts(self) -> _Prompts: ...

    @property
    def jobs(self) -> _Jobs: ...

    @property
    def conversations(self) -> _Conversations: ...

    @property
    def system(self) -> _System: ...


_ClientFactory = Callable[[ChatGPTUIConfig], AbstractAsyncContextManager[_Client]]


@dataclass(frozen=True, slots=True)
class _LifespanState:
    client: _Client


@asynccontextmanager
async def _client_lifespan(
    config: ChatGPTUIConfig,
    client_factory: _ClientFactory,
    _server: Server[_LifespanState],
) -> AsyncGenerator[_LifespanState, None]:
    async with client_factory(config) as client:
        yield _LifespanState(client=client)


@dataclass(frozen=True, slots=True)
class _ToolAnnotationHints:
    read_only: bool
    idempotent: bool
    destructive: bool
    open_world: bool

    def to_mcp_annotations(self) -> mcp_types.ToolAnnotations:
        return mcp_types.ToolAnnotations(
            read_only_hint=self.read_only,
            idempotent_hint=self.idempotent,
            destructive_hint=self.destructive,
            open_world_hint=self.open_world,
        )


_START_ANNOTATION = _ToolAnnotationHints(
    read_only=False,
    idempotent=True,
    destructive=False,
    open_world=True,
)
_CREATE_ANNOTATION = _ToolAnnotationHints(
    read_only=False,
    idempotent=False,
    destructive=False,
    open_world=False,
)
_READ_CLOSED_ANNOTATION = _ToolAnnotationHints(
    read_only=True,
    idempotent=True,
    destructive=False,
    open_world=False,
)
_READ_OPEN_ANNOTATION = _ToolAnnotationHints(
    read_only=True,
    idempotent=True,
    destructive=False,
    open_world=True,
)
_CANCEL_ANNOTATION = _ToolAnnotationHints(
    read_only=False,
    idempotent=True,
    destructive=True,
    open_world=True,
)
_ESTABLISH_ANNOTATION = _ToolAnnotationHints(
    read_only=False,
    idempotent=False,
    destructive=False,
    open_world=True,
)


def _strip_correlation_ids(value: _JsonValue) -> _JsonValue:
    if isinstance(value, dict):
        return {key: _strip_correlation_ids(item) for key, item in value.items() if key != "correlation_id"}
    if isinstance(value, list):
        return [_strip_correlation_ids(item) for item in value]
    return value


def _safe_model_dump(model: BaseModel) -> dict[str, _JsonValue]:
    serialized: _JsonValue = cast("_JsonValue", model.model_dump(mode="json"))
    dumped: _JsonValue = _strip_correlation_ids(serialized)
    if not isinstance(dumped, dict):
        raise TypeError("public model must serialize to an object")
    return dumped


def _safe_model_schema(model_type: type[BaseModel]) -> dict[str, _JsonValue]:
    raw_schema: _JsonValue = cast("_JsonValue", model_type.model_json_schema(mode="serialization"))
    schema: _JsonValue = _strip_correlation_ids(raw_schema)
    if not isinstance(schema, dict):
        raise TypeError("public model schema must be an object")
    _remove_correlation_requirements(schema)
    return _inline_schema_references(schema)


def _remove_correlation_requirements(value: _JsonValue) -> None:
    if isinstance(value, dict):
        required: _JsonValue | None = value.get("required")
        if isinstance(required, list):
            value["required"] = [field for field in required if isinstance(field, str) and field != "correlation_id"]
        for child in value.values():
            _remove_correlation_requirements(child)
    elif isinstance(value, list):
        for child in value:
            _remove_correlation_requirements(child)


def _inline_schema_references(schema: dict[str, _JsonValue]) -> dict[str, _JsonValue]:
    definitions: _JsonValue | None = schema.get("$defs")
    if not isinstance(definitions, dict):
        return schema

    def expand(value: _JsonValue, resolving: frozenset[str]) -> _JsonValue:
        if isinstance(value, list):
            return [expand(item, resolving) for item in value]
        if not isinstance(value, dict):
            return value
        reference: _JsonValue | None = value.get("$ref")
        if isinstance(reference, str) and reference.startswith("#/$defs/"):
            name: str = reference.removeprefix("#/$defs/")
            target: _JsonValue | None = definitions.get(name)
            if not isinstance(target, dict) or name in resolving:
                raise TypeError("public model schema contains an invalid recursive reference")
            expanded: _JsonValue = expand(target, resolving | {name})
            if not isinstance(expanded, dict):
                raise TypeError("public model schema reference must resolve to an object")
            siblings: dict[str, _JsonValue] = {
                key: expand(item, resolving) for key, item in value.items() if key != "$ref"
            }
            return {**expanded, **siblings}
        return {key: expand(item, resolving) for key, item in value.items() if key != "$defs"}

    expanded_schema: _JsonValue = expand(schema, frozenset())
    if not isinstance(expanded_schema, dict):
        raise TypeError("public model schema must expand to an object")
    return expanded_schema


def _envelope_schema(result_type: type[BaseModel]) -> dict[str, object]:
    return {
        "type": "object",
        "oneOf": [
            {
                "type": "object",
                "properties": {"result": _safe_model_schema(result_type)},
                "required": ["result"],
                "additionalProperties": False,
            },
            {
                "type": "object",
                "properties": {"error": _safe_model_schema(PublicError)},
                "required": ["error"],
                "additionalProperties": False,
            },
        ],
    }


class _BoundToolCall(Protocol):
    async def invoke(self, client: _Client) -> BaseModel: ...


class _RegisteredTool(Protocol):
    @property
    def name(self) -> str: ...

    def to_mcp_tool(self) -> mcp_types.Tool: ...

    def bind(self, arguments: object) -> _BoundToolCall: ...


@dataclass(frozen=True, slots=True)
class _BoundTool(Generic[_ToolInputT, _ToolResultT]):
    arguments: _ToolInputT
    invoker: Callable[[_Client, _ToolInputT], Awaitable[_ToolResultT]]

    async def invoke(self, client: _Client) -> BaseModel:
        return await self.invoker(client, self.arguments)


@dataclass(frozen=True, slots=True)
class _ToolDefinition(Generic[_ToolInputT, _ToolResultT]):
    name: str
    description: str
    input_type: type[_ToolInputT]
    result_type: type[_ToolResultT]
    annotation_hints: _ToolAnnotationHints
    invoker: Callable[[_Client, _ToolInputT], Awaitable[_ToolResultT]]

    def to_mcp_tool(self) -> mcp_types.Tool:
        return mcp_types.Tool(
            name=self.name,
            description=self.description,
            input_schema=self.input_type.model_json_schema(),
            output_schema=_envelope_schema(self.result_type),
            annotations=self.annotation_hints.to_mcp_annotations(),
        )

    def bind(self, arguments: object) -> _BoundToolCall:
        validated: _ToolInputT = self.input_type.model_validate(arguments)
        return _BoundTool(arguments=validated, invoker=self.invoker)


def _command(arguments: _PromptInput) -> PromptCommand:
    return PromptCommand(
        prompt=arguments.prompt,
        idempotency_key=arguments.idempotency_key,
    )


async def _start_prompt(client: _Client, arguments: _PromptInput) -> PromptJob:
    return await client.prompts.start(_command(arguments))


async def _ask(client: _Client, arguments: _AskInput) -> PromptResult:
    return await client.prompts.ask(
        _command(arguments),
        timeout=timedelta(seconds=arguments.timeout_seconds),
    )


async def _create_conversation(client: _Client, _arguments: _NoInput) -> Conversation:
    return await client.conversations.create()


async def _continue_conversation(client: _Client, arguments: _ContinueConversationInput) -> PromptJob:
    return await client.prompts.start(
        _command(arguments),
        conversation_id=ConversationId(arguments.conversation_id),
    )


async def _get_job(client: _Client, arguments: _JobInput) -> PromptJob:
    return await client.jobs.get(JobId(arguments.job_id))


async def _get_result(client: _Client, arguments: _JobInput) -> PromptResult:
    return await client.jobs.get_result(JobId(arguments.job_id))


async def _cancel_job(client: _Client, arguments: _JobInput) -> PromptJob:
    return await client.jobs.cancel(JobId(arguments.job_id))


async def _login_status(client: _Client, _arguments: _NoInput) -> LoginStatus:
    return await client.system.login_status()


async def _establish_session(client: _Client, _arguments: _NoInput) -> LoginResult:
    return await client.system.establish_session()


async def _capabilities(client: _Client, _arguments: _NoInput) -> Capabilities:
    return await client.system.capabilities()


def _registry(
    definitions: tuple[_RegisteredTool, ...],
) -> Mapping[str, _RegisteredTool]:
    registry: dict[str, _RegisteredTool] = {}
    for definition in definitions:
        if definition.name in registry:
            raise ValueError(f"duplicate MCP tool name: {definition.name}")
        registry[definition.name] = definition
    return MappingProxyType(registry)


_TOOL_REGISTRY: Mapping[str, _RegisteredTool] = _registry(
    (
        _ToolDefinition(
            name="chatgpt_start_prompt",
            description="Start an independent durable prompt job.",
            input_type=_PromptInput,
            result_type=PromptJob,
            annotation_hints=_START_ANNOTATION,
            invoker=_start_prompt,
        ),
        _ToolDefinition(
            name="chatgpt_ask",
            description="Start a prompt job and wait for a bounded result.",
            input_type=_AskInput,
            result_type=PromptResult,
            annotation_hints=_START_ANNOTATION,
            invoker=_ask,
        ),
        _ToolDefinition(
            name="chatgpt_create_conversation",
            description="Create managed local conversation state.",
            input_type=_NoInput,
            result_type=Conversation,
            annotation_hints=_CREATE_ANNOTATION,
            invoker=_create_conversation,
        ),
        _ToolDefinition(
            name="chatgpt_continue_conversation",
            description="Start a durable serialized conversation prompt job.",
            input_type=_ContinueConversationInput,
            result_type=PromptJob,
            annotation_hints=_START_ANNOTATION,
            invoker=_continue_conversation,
        ),
        _ToolDefinition(
            name="chatgpt_get_job",
            description="Read durable prompt job state.",
            input_type=_JobInput,
            result_type=PromptJob,
            annotation_hints=_READ_CLOSED_ANNOTATION,
            invoker=_get_job,
        ),
        _ToolDefinition(
            name="chatgpt_get_result",
            description="Read a completed prompt result.",
            input_type=_JobInput,
            result_type=PromptResult,
            annotation_hints=_READ_CLOSED_ANNOTATION,
            invoker=_get_result,
        ),
        _ToolDefinition(
            name="chatgpt_cancel_job",
            description="Request cooperative durable job cancellation.",
            input_type=_JobInput,
            result_type=PromptJob,
            annotation_hints=_CANCEL_ANNOTATION,
            invoker=_cancel_job,
        ),
        _ToolDefinition(
            name="chatgpt_login_status",
            description="Read credential-free operational login state.",
            input_type=_NoInput,
            result_type=LoginStatus,
            annotation_hints=_READ_OPEN_ANNOTATION,
            invoker=_login_status,
        ),
        _ToolDefinition(
            name="chatgpt_establish_session",
            description="Attempt to establish the browser authentication session.",
            input_type=_NoInput,
            result_type=LoginResult,
            annotation_hints=_ESTABLISH_ANNOTATION,
            invoker=_establish_session,
        ),
        _ToolDefinition(
            name="chatgpt_capabilities",
            description="Read supported features and configured limits.",
            input_type=_NoInput,
            result_type=Capabilities,
            annotation_hints=_READ_CLOSED_ANNOTATION,
            invoker=_capabilities,
        ),
    )
)


def _public_error(
    *,
    code: PublicErrorCode,
    message: str,
) -> PublicError:
    return PublicError(
        code=code,
        message=message,
        retry=RetryDisposition.NEVER,
        correlation_id=CorrelationId(uuid4()),
    )


def _result(payload: dict[str, object], *, is_error: bool) -> mcp_types.CallToolResult:
    text: str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return mcp_types.CallToolResult(
        content=[mcp_types.TextContent(text=text)],
        structured_content=payload,
        is_error=is_error,
    )


def _success(value: BaseModel) -> mcp_types.CallToolResult:
    return _result({"result": _safe_model_dump(value)}, is_error=False)


def _failure(error: PublicError) -> mcp_types.CallToolResult:
    return _result({"error": _safe_model_dump(error)}, is_error=True)


async def _list_tools(
    _context: ServerRequestContext[_LifespanState],
    _params: mcp_types.PaginatedRequestParams | None,
) -> mcp_types.ListToolsResult:
    return mcp_types.ListToolsResult(tools=[definition.to_mcp_tool() for definition in _TOOL_REGISTRY.values()])


async def _call_tool(
    context: ServerRequestContext[_LifespanState],
    params: mcp_types.CallToolRequestParams,
) -> mcp_types.CallToolResult:
    definition: _RegisteredTool | None = _TOOL_REGISTRY.get(params.name)
    if definition is None:
        raise MCPError(mcp_types.METHOD_NOT_FOUND, _UNKNOWN_TOOL_MESSAGE)
    try:
        bound_call: _BoundToolCall = definition.bind(params.arguments or {})
    except ValidationError:
        return _failure(
            _public_error(
                code=PublicErrorCode.INVALID_REQUEST,
                message=_INVALID_ARGUMENTS_MESSAGE,
            )
        )
    try:
        value: BaseModel = await bound_call.invoke(context.lifespan_context.client)
    except ChatGPTUIError as error:
        return _failure(error.error)
    except Exception:  # noqa: BLE001
        _LOGGER.error("Unexpected MCP tool failure.")
        return _failure(
            _public_error(
                code=PublicErrorCode.INTERNAL_ERROR,
                message=_INTERNAL_ERROR_MESSAGE,
            )
        )
    return _success(value)


def create_server(
    config: ChatGPTUIConfig,
    *,
    client_factory: _ClientFactory = ChatGPTUI,
) -> Server[_LifespanState]:
    """Create a low-level MCP server over one lifespan-owned SDK client."""

    @asynccontextmanager
    async def lifespan(server: Server[_LifespanState]) -> AsyncGenerator[_LifespanState, None]:
        async with _client_lifespan(config, client_factory, server) as state:
            yield state

    return Server(
        "chatgpt-ui-mcp",
        version=PACKAGE_VERSION,
        description="Durable local ChatGPT UI orchestration tools.",
        lifespan=lifespan,
        on_list_tools=_list_tools,
        on_call_tool=_call_tool,
    )


async def run_stdio(config: ChatGPTUIConfig) -> None:
    """Run the MCP server over standard input and standard output."""
    server: Server[_LifespanState] = create_server(config)
    async with stdio_server() as (read_stream, write_stream):
        await server.run(
            read_stream,
            write_stream,
            server.create_initialization_options(),
        )
