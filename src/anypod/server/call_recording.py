"""Recording of every admin API request as a call.

The recorder wraps the whole app, so a request FastAPI refuses before any
route code runs, such as one with a wrong type or for a route that does not
exist, is recorded too. Only ``/admin`` requests are recorded, and not the
MCP endpoint's own HTTP requests (to ``/admin/mcp``, or its trailing-slash
redirect), whose tool calls the MCP server records.
"""

from collections.abc import Awaitable, Callable, MutableMapping
from datetime import UTC, datetime
import json
import logging
import time
from typing import Any, cast
from urllib.parse import parse_qsl

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..db.types import CallInterface, CallOutcome
from ..exceptions import DatabaseOperationError
from ..operations import RecordCall
from .errors import ADMIN_PREFIX, UNEXPECTED_FAILURE
from .mcp import MCP_PATH

logger = logging.getLogger(__name__)


def _is_recorded(path: str) -> bool:
    """Whether a request path is an admin API request."""
    in_admin = path == ADMIN_PREFIX or path.startswith(ADMIN_PREFIX + "/")
    return in_admin and path not in (MCP_PATH, MCP_PATH + "/")


def _json(body: bytes) -> Any:
    """Parse a JSON body, or return None when it is not JSON."""
    try:
        return json.loads(body)
    except ValueError:
        return None


def _arguments(scope: Scope, body: bytes) -> dict[str, Any]:
    """Collect a request's path, query and body values into one mapping."""
    arguments: dict[str, Any] = dict(scope.get("path_params", {}))
    query = parse_qsl(scope["query_string"].decode("latin-1"), keep_blank_values=True)
    for key, value in query:
        if key not in arguments:
            arguments[key] = value
        elif isinstance(arguments[key], list):
            cast(list[str], arguments[key]).append(value)
        else:
            arguments[key] = [arguments[key], value]
    if body:
        parsed = _json(body)
        if isinstance(parsed, dict):
            arguments.update(cast(dict[str, Any], parsed))
        else:
            arguments["body"] = (
                parsed if parsed is not None else body.decode("utf-8", "replace")
            )
    return arguments


def _outcome(status: int, matched_route: bool) -> CallOutcome:
    """Classify a response by its status, as the admin error handlers assign them."""
    if status < 400:
        return CallOutcome.OK
    if status >= 500:
        return CallOutcome.ERROR
    if status == 409 or (status == 404 and matched_route):
        return CallOutcome.REFUSED
    return CallOutcome.INVALID_ARGUMENTS


async def _read_body(receive: Receive) -> tuple[bytes, list[Message]]:
    """Read a request's whole body, returning it and the messages to replay."""
    messages: list[Message] = []
    body = b""
    while True:
        message = await receive()
        messages.append(message)
        if message["type"] != "http.request":
            break
        body += message.get("body", b"")
        if not message.get("more_body", False):
            break
    return body, messages


class AdminCallRecorder:
    """ASGI middleware that records each admin API request as a call.

    Attributes:
        _app: The app being wrapped.
        _record_call: Stores a call.
    """

    def __init__(self, app: ASGIApp, record_call: RecordCall) -> None:
        self._app = app
        self._record_call = record_call

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the request and record it if it is an admin API request.

        Args:
            scope: The ASGI connection scope.
            receive: Receives request messages.
            send: Sends response messages.
        """
        if scope["type"] != "http" or not _is_recorded(scope["path"]):
            await self._app(scope, receive, send)
            return

        at, started = datetime.now(UTC), time.monotonic()
        body, messages = await _read_body(receive)

        async def replay() -> Message:
            return messages.pop(0) if messages else await receive()

        status = 500
        response = bytearray()

        async def capture(message: MutableMapping[str, Any]) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            elif message["type"] == "http.response.body":
                response.extend(message.get("body", b""))
            await send(message)

        record = self._recording(scope, at, started, body)
        try:
            await self._app(scope, replay, capture)
        except Exception:
            await record(CallOutcome.ERROR, UNEXPECTED_FAILURE, None)
            raise

        content = _json(bytes(response))
        if not isinstance(content, dict):
            content = {}
        content = cast(dict[str, Any], content)
        outcome = _outcome(status, "route" in scope)
        error = content.get("error", content.get("detail"))
        run_id = content.get("run_id")
        await record(
            outcome,
            error if outcome != CallOutcome.OK and isinstance(error, str) else None,
            run_id if outcome == CallOutcome.OK and isinstance(run_id, str) else None,
        )

    def _recording(
        self, scope: Scope, at: datetime, started: float, body: bytes
    ) -> Callable[[CallOutcome, str | None, str | None], Awaitable[None]]:
        """Return the function that records this request once its outcome is known."""

        async def record(
            outcome: CallOutcome, error: str | None, run_id: str | None
        ) -> None:
            # The router stores the matched route on the scope as it routes.
            route = scope.get("route")
            path = getattr(route, "path", None) or scope["path"]
            name = f"{scope['method']} {path.removeprefix(ADMIN_PREFIX) or '/'}"
            try:
                await self._record_call(
                    at=at,
                    interface=CallInterface.API,
                    name=name,
                    client=Headers(scope=scope).get("user-agent"),
                    arguments=_arguments(scope, body),
                    outcome=outcome,
                    error=error,
                    duration_ms=round((time.monotonic() - started) * 1000),
                    run_id=run_id,
                )
            except DatabaseOperationError as e:
                # The request was already answered; a lost record must not
                # change what the client saw.
                logger.error(
                    "Recording an admin request failed.",
                    extra={"call": name},
                    exc_info=e,
                )

        return record
