"""The MCP server: a Streamable HTTP adapter over the operations services.

The server is stateless: every request is served on its own, so a client
keeps working across a restart without a new session. It checks neither
``Host`` nor ``Origin``, so it answers under whatever public hostname a
reverse proxy gives it; like the rest of ``/admin``, access control belongs
in front of it.

Every tool call is recorded, including one the SDK refuses before the
call handler runs, and one naming a tool that does not exist. Every refusal
and failure is a tool result marked as an error, with one sentence in
anypod's words.
"""

import asyncio
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
import json
import logging
import time
from typing import Any, cast

from mcp.server import Server, ServerRequestContext
from mcp.server.context import CallNext, HandlerResult
from mcp.server.streamable_http_manager import (
    StreamableHTTPASGIApp,
    StreamableHTTPSessionManager,
)
from mcp.server.transport_security import TransportSecuritySettings
import mcp_types as types
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
from pydantic import BaseModel, ValidationError
from starlette.requests import Request

from ...db.types import CallInterface, CallOutcome
from ...exceptions import (
    AnypodError,
    DatabaseOperationError,
    InvalidArgumentsError,
    OperationRefusedError,
    describe_error,
)
from ...metrics import MetricEvent, error_field
from ...operations import Operations
from ...operations.config import ConfigWriteResult
from ...operations.feeds import FeedWriteResult
from ...operations.preview import PreviewCapturing
from ...operations.run_result import RunResult
from ...operations.status import anypod_version
from ...validation_sentences import describe_invalid_arguments
from ..errors import UNEXPECTED_FAILURE
from .surface import DESCRIPTION, INSTRUCTIONS, TOOLS

logger = logging.getLogger(__name__)

MCP_PATH = "/admin/mcp"

_ENVELOPE_PARAMETERS = ("name", "arguments")


def _client(ctx: ServerRequestContext[Any, Any]) -> str | None:
    """Name the client: its name and version from initialize, else its User-Agent."""
    params = ctx.session.client_params
    if params is not None:
        return f"{params.client_info.name} {params.client_info.version}"
    request: object = ctx.request
    if isinstance(request, Request):
        return cast(Request[Any], request).headers.get("user-agent")
    return None


def _run_id(result: BaseModel) -> str | None:
    """Return the one run a call started or returned, if there is one."""
    match result:
        case RunResult(run_id=run_id):
            return run_id
        case FeedWriteResult(run=run) | PreviewCapturing(run=run):
            return run.run_id
        case ConfigWriteResult(runs=[run]):
            return run.run_id
        case _:
            return None


def _error_result(sentence: str) -> types.CallToolResult:
    """Build the result of a call that did not succeed."""
    return types.CallToolResult(
        content=[types.TextContent(text=sentence)], is_error=True
    )


def _failure(error: Exception) -> tuple[CallOutcome, str]:
    """Classify an error a service raised, with the sentence the caller gets."""
    match error:
        case InvalidArgumentsError():
            return CallOutcome.INVALID_ARGUMENTS, str(error)
        case OperationRefusedError():
            return CallOutcome.REFUSED, str(error)
        case AnypodError():
            logger.error("Tool call failed.", exc_info=error)
            return CallOutcome.ERROR, f"anypod failed: {describe_error(error)}"
        case _:
            logger.error("Tool call failed unexpectedly.", exc_info=error)
            return CallOutcome.ERROR, UNEXPECTED_FAILURE


class McpServer:
    """The MCP server named ``anypod``, serving every tool over Streamable HTTP.

    Attributes:
        _operations: The services every tool calls.
        _tools: Every tool, by name.
        _definitions: Every tool as ``tools/list`` lists it.
        _session_manager: Serves each HTTP request to the MCP server.
    """

    def __init__(self, operations: Operations) -> None:
        self._operations = operations
        self._tools = {tool.name: tool for tool in TOOLS}
        self._definitions = [tool.definition() for tool in TOOLS]
        schemas = {
            definition.name: definition.input_schema for definition in self._definitions
        }
        server: Server[Any] = Server(
            "anypod",
            version=anypod_version(),
            description=DESCRIPTION,
            instructions=INSTRUCTIONS,
            get_tool_input_schema=schemas.get,
            on_list_tools=self._list_tools,
            on_call_tool=self._call_tool,
        )
        server.middleware.append(self._record_refused_call)
        self._session_manager = StreamableHTTPSessionManager(
            app=server,
            json_response=True,
            stateless=True,
            security_settings=TransportSecuritySettings(
                enable_dns_rebinding_protection=False
            ),
        )

    @property
    def asgi_app(self) -> StreamableHTTPASGIApp:
        """The ASGI app that answers requests to the MCP endpoint."""
        return StreamableHTTPASGIApp(self._session_manager)

    def run(self) -> AbstractAsyncContextManager[None]:
        """Return the context the server serves requests within, for an app's lifespan.

        Returns:
            A context manager that can be entered once.
        """
        return self._session_manager.run()

    async def _list_tools(
        self,
        ctx: ServerRequestContext[Any, Any],
        params: types.PaginatedRequestParams | None,
    ) -> types.ListToolsResult:
        """List every tool."""
        return types.ListToolsResult(tools=self._definitions)

    async def _record(
        self,
        ctx: ServerRequestContext[Any, Any],
        at: datetime,
        started: float,
        name: str,
        arguments: dict[str, Any],
        outcome: CallOutcome,
        error: str | None,
        run_id: str | None,
    ) -> None:
        """Record one tool call and log its metric event, logging rather than failing the call if recording fails."""
        seconds = time.monotonic() - started
        client = _client(ctx)
        logger.info(
            "Tool call finished.",
            extra={
                "event": MetricEvent.TOOL_CALL,
                "tool": name,
                "outcome": outcome,
                "seconds": round(seconds, 4),
                "client": client,
                "run_id": run_id,
                "error": None if error is None else error_field(error),
            },
        )
        try:
            await self._operations.record_call(
                at=at,
                interface=CallInterface.MCP,
                name=name,
                client=client,
                arguments=arguments,
                outcome=outcome,
                error=error,
                duration_ms=round(seconds * 1000),
                run_id=run_id,
            )
        except DatabaseOperationError as e:
            # The call itself already happened; a lost record must not turn
            # its result into an error the client would retry.
            logger.error(
                "Recording a tool call failed.", extra={"tool": name}, exc_info=e
            )

    async def _call_tool(
        self,
        ctx: ServerRequestContext[Any, Any],
        params: types.CallToolRequestParams,
    ) -> types.CallToolResult:
        """Validate a tool call's arguments, call its service, and record the call."""
        at, started = datetime.now(UTC), time.monotonic()
        arguments = params.arguments or {}
        run_id: str | None = None
        tool = self._tools.get(params.name)
        if tool is None:
            outcome = CallOutcome.INVALID_ARGUMENTS
            error = f'No tool "{params.name}". Tools: {", ".join(self._tools)}.'
            result = _error_result(error)
        else:
            try:
                parsed = tool.arguments.from_call(arguments)
            except ValidationError as e:
                outcome = CallOutcome.INVALID_ARGUMENTS
                error = describe_invalid_arguments(
                    e.errors(), list(tool.arguments.model_fields)
                )
                result = _error_result(error)
            else:
                try:
                    value = await tool.call(self._operations, parsed)
                except asyncio.CancelledError:
                    logger.info(
                        "Tool call interrupted.",
                        extra={
                            "event": MetricEvent.TOOL_CALL,
                            "tool": params.name,
                            "outcome": "interrupted",
                            "seconds": round(time.monotonic() - started, 4),
                            "client": _client(ctx),
                        },
                    )
                    raise
                except Exception as e:
                    outcome, error = _failure(e)
                    result = _error_result(error)
                else:
                    outcome, error = CallOutcome.OK, None
                    structured = value.model_dump(mode="json")
                    run_id = _run_id(value)
                    text = (
                        json.dumps(structured)
                        if tool.text_field is None
                        else structured[tool.text_field]
                    )
                    result = types.CallToolResult(
                        content=[types.TextContent(text=text)],
                        structured_content=structured,
                    )
        await self._record(
            ctx, at, started, params.name, arguments, outcome, error, run_id
        )
        return result

    async def _record_refused_call(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        """Answer and record a tool call the SDK refuses before the call handler runs.

        The SDK validates the call's envelope, such as a ``name`` that is a
        string and ``arguments`` that are an object, before it invokes
        ``_call_tool``; a host that sends the arguments as a JSON string fails
        there. The caller gets anypod's sentence as a tool error instead of the
        SDK's protocol error.
        """
        if ctx.method != "tools/call":
            return await call_next(ctx)
        at, started = datetime.now(UTC), time.monotonic()
        try:
            return await call_next(ctx)
        except ValidationError as e:
            raw: Mapping[str, Any] = ctx.params or {}
            name, arguments = raw.get("name"), raw.get("arguments")
            errors = [
                {**error, "loc": error["loc"][1:]}
                if error["loc"][:1] == ("params",)
                else error
                for error in e.errors()
            ]
            sentence = describe_invalid_arguments(errors, _ENVELOPE_PARAMETERS)
            await self._record(
                ctx,
                at,
                started,
                name if isinstance(name, str) else "",
                (
                    cast(dict[str, Any], arguments)
                    if isinstance(arguments, dict)
                    else {"arguments": arguments}
                ),
                CallOutcome.INVALID_ARGUMENTS,
                sentence,
                None,
            )
            result = _error_result(sentence).model_dump(
                by_alias=True, mode="json", exclude_none=True
            )
            # The SDK shapes a handler's result for the negotiated version, but
            # not one a middleware returns; only 2026-07-28 has resultType.
            if ctx.protocol_version not in MODERN_PROTOCOL_VERSIONS:
                del result["resultType"]
            return result
