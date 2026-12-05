"""FastAPI application factory for Anypod HTTP server.

This module provides the factory function for creating and configuring
the FastAPI application instance with all necessary middleware and routers.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
import logging
import re
import time

from fastapi import FastAPI, HTTPException, Request
from fastapi.exception_handlers import http_exception_handler
from fastapi.routing import iter_route_contexts

# from fastapi.middleware.cors import CORSMiddleware
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.routing import BaseRoute, Mount, Route, compile_path
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..clips import ClipPages
from ..db.download_db import DownloadDatabase
from ..db.feed_db import FeedDatabase
from ..file_manager import FileManager
from ..metrics import MetricEvent
from ..operations import Operations
from ..operations.status import anypod_version
from ..transcripts import TranscriptStore
from .call_recording import AdminCallRecorder
from .errors import register_admin_error_handlers
from .mcp import MCP_PATH, McpServer
from .routers import admin, clips, health, static

logger = logging.getLogger(__name__)


_CONTENT_RANGE = re.compile(r"bytes (\d+)-(\d+)/(\d+)")


def _log_request(
    scope: Scope,
    route: str | None,
    path_params: dict[str, str],
    status: int | None,
    response_headers: Headers,
    sent: int,
    finished: bool,
    seconds: float,
) -> None:
    """Log one request's ``http_request`` metric event.

    Args:
        scope: The request's scope.
        route: The template of the route its path matches, if any.
        path_params: The values the path gives the route's parameters.
        status: The response's status; None when no response started.
        response_headers: The response's headers.
        sent: The body bytes sent.
        finished: Whether the last body message was sent.
        seconds: From the request's arrival to its last body message, or to
            the app's return when it sent none.
    """
    request_headers = Headers(scope=scope)
    expected = response_headers.get("content-length")
    complete = finished and (
        scope["method"] == "HEAD" or expected is None or sent >= int(expected)
    )
    fields: dict[str, object] = {
        **path_params,
        "event": MetricEvent.HTTP_REQUEST,
        "method": scope["method"],
        "route": route,
        "path": scope["path"],
        "status": status,
        "seconds": round(seconds, 4),
        "bytes": sent,
        "complete": complete,
        "range_request": "range" in request_headers,
        "user_agent": request_headers.get("user-agent"),
        "client_ip": scope["client"][0] if scope.get("client") else None,
    }
    if match := _CONTENT_RANGE.fullmatch(response_headers.get("content-range", "")):
        start, end, total = (int(part) for part in match.groups())
        fields |= {"range_start": start, "range_end": end, "resource_bytes": total}
    elif status == 200 and expected is not None:
        fields["resource_bytes"] = int(expected)
    logger.info("HTTP request finished.", extra=fields)


class RequestMetrics:
    """ASGI middleware that logs each HTTP request's metric event once its response ends.

    It wraps the whole app, so every route, a request no route matched and
    a request whose handler failed each log one event, and an endpoint
    added later needs nothing of its own. A client that goes away before
    the end of the body shows as ``complete: false``. The query string is
    left out, so nothing a client puts in it reaches the log.

    The route is found as Starlette's router finds it: the first route
    whose template matches the path and allows the method, or else the
    first whose template matches the path alone, which answers 405. It is
    matched here rather than read from what routing leaves on the scope,
    which FastAPI leaves only for its own routes. A mounted app is one
    route, named by its mount's path, for every path under it.

    Attributes:
        _app: The app being wrapped.
        _routes: The app's routes, read at the first request, when all are added.
        _templates: Each route's template, the patterns of the paths it
            matches, and the methods it allows; None allows every method.
    """

    def __init__(self, app: ASGIApp, routes: list[BaseRoute]) -> None:
        self._app = app
        self._routes = routes
        self._templates: (
            list[tuple[str, list[re.Pattern[str]], set[str] | None]] | None
        ) = None

    def _compile(self) -> list[tuple[str, list[re.Pattern[str]], set[str] | None]]:
        """Return each route's template, the patterns of its paths, and its methods."""
        templates: list[tuple[str, list[re.Pattern[str]], set[str] | None]] = []
        for route in iter_route_contexts(self._routes):
            if route.path is None:
                continue
            if isinstance(route.original_route, Mount):
                patterns = [
                    compile_path(route.path)[0],
                    compile_path(route.path.rstrip("/") + "/{path:path}")[0],
                ]
                templates.append((route.path, patterns, None))
            else:
                templates.append(
                    (route.path, [compile_path(route.path)[0]], route.methods)
                )
        return templates

    def _match(self, method: str, path: str) -> tuple[str | None, dict[str, str]]:
        """Return the template of the route a request reaches, and the values its path gives."""
        if self._templates is None:
            self._templates = self._compile()
        partial: tuple[str, dict[str, str]] | None = None
        for template, patterns, methods in self._templates:
            for pattern in patterns:
                if match := pattern.match(path):
                    params = {
                        name: value
                        for name, value in match.groupdict().items()
                        if f"{{{name}" in template
                    }
                    if methods is None or method in methods:
                        return template, params
                    partial = partial or (template, params)
                    break
        return partial or (None, {})

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the request and log its metric event.

        Args:
            scope: The ASGI connection scope.
            receive: Receives request messages.
            send: Sends response messages.
        """
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        started = time.monotonic()
        ended: float | None = None
        status: int | None = None
        response_headers = Headers()
        sent = 0
        finished = False
        # The server sends no body for HEAD, whatever the app hands it.
        counts_body = scope["method"] != "HEAD"

        async def watch(message: Message) -> None:
            nonlocal ended, status, response_headers, sent, finished
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]
                response_headers = Headers(raw=message.get("headers", []))
            elif message["type"] == "http.response.body":
                if counts_body:
                    sent += len(message.get("body", b""))
                finished = not message.get("more_body", False)
                if finished:
                    ended = time.monotonic()

        try:
            await self._app(scope, receive, watch)
        except Exception:
            # Starlette's outermost middleware answers an unhandled error with a 500.
            if status is None:
                status = 500
            raise
        finally:
            _log_request(
                scope,
                *self._match(scope["method"], scope["path"]),
                status,
                response_headers,
                sent,
                finished,
                (ended or time.monotonic()) - started,
            )


def _include_admin(app: FastAPI, operations: Operations, mcp: McpServer) -> None:
    """Serve the admin API and the MCP server on an app, recording every call.

    Args:
        app: The app to serve them on, whose lifespan enters ``mcp.run()``.
        operations: The services both adapters call.
        mcp: The MCP server.
    """
    register_admin_error_handlers(app)
    app.include_router(admin.router, tags=["admin"])
    app.router.routes.append(
        Route(MCP_PATH, endpoint=mcp.asgi_app, include_in_schema=False)
    )
    app.add_middleware(AdminCallRecorder, record_call=operations.record_call)


async def log_http_exception(request: Request, exc: Exception) -> Response:
    """Log HTTPExceptions before returning them to the client.

    This handler logs all HTTP exceptions with appropriate severity levels:
    - 5xx errors: ERROR level
    - 4xx errors: WARNING level

    Args:
        request: The incoming HTTP request.
        exc: The exception that was raised (must be HTTPException).

    Returns:
        The HTTP exception response with proper JSON formatting.
    """
    # Type guard - this handler should only receive HTTPException instances
    if not isinstance(exc, HTTPException):
        raise exc

    level = logging.ERROR if exc.status_code >= 500 else logging.WARNING
    logger.log(
        level,
        "HTTPException raised",
        extra={
            "method": request.method,
            "path": request.url.path,
            "status_code": exc.status_code,
        },
        exc_info=exc,
    )
    return await http_exception_handler(request, exc)


def create_app(
    file_manager: FileManager,
    feed_database: FeedDatabase,
    download_database: DownloadDatabase,
    operations: Operations,
    clip_pages: ClipPages,
    transcript_store: TranscriptStore,
    shutdown_callback: Callable[[], Awaitable[None]] | None = None,
    include_admin: bool = False,
) -> FastAPI:
    """Create and configure a FastAPI application instance.

    Creates a FastAPI app with necessary middleware, routers, and configuration
    for serving Anypod's HTTP endpoints.

    Args:
        file_manager: The file manager instance.
        feed_database: The feed database instance.
        download_database: The download database instance.
        operations: Admin operation services served by the admin routes.
        clip_pages: Builds clips' public pages and finds their files.
        transcript_store: Loads transcripts to serve as captions.
        shutdown_callback: Optional callback function for graceful shutdown.
        include_admin: When true, mount admin routes on this app (single-server mode).

    Returns:
        Configured FastAPI application instance.
    """
    mcp = McpServer(operations) if include_admin else None

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        """Serve the MCP server while the app runs, and shut down after."""
        async with AsyncExitStack() as stack:
            if mcp is not None:
                await stack.enter_async_context(mcp.run())
            try:
                yield
            finally:
                if shutdown_callback:
                    await shutdown_callback()

    app = FastAPI(
        title="Anypod",
        description="Thin yt-dlp -> podcast solution",
        version=anypod_version(),
        lifespan=lifespan,
    )

    # Add CORS middleware with permissive settings for development
    # TODO: Enable CORS middleware when admin dashboard API is implemented
    # app.add_middleware(
    #     CORSMiddleware,
    #     allow_origins=["http://localhost:3000"],  # Local admin dashboard only
    #     allow_credentials=False,
    #     allow_methods=["GET", "POST", "PUT", "DELETE"],
    #     allow_headers=["Accept", "Accept-Language", "Content-Type"],
    # )

    # Register exception handlers
    app.add_exception_handler(HTTPException, log_http_exception)

    # Attach dependencies to app state
    app.state.file_manager = file_manager
    app.state.feed_database = feed_database
    app.state.download_database = download_database
    app.state.operations = operations
    app.state.clip_pages = clip_pages
    app.state.transcript_store = transcript_store

    # Include public routers
    app.include_router(static.router, tags=["static"])
    app.include_router(clips.router, tags=["clips"])
    app.include_router(health.router, tags=["health"])  # /api/health on public server

    # Include the admin API and MCP server in single-server mode
    if mcp is not None:
        _include_admin(app, operations, mcp)

    # Added last, so it is the outermost of the app's middleware.
    app.add_middleware(RequestMetrics, routes=app.routes)

    logger.debug("FastAPI application created successfully")

    return app


def create_admin_app(
    file_manager: FileManager,
    feed_database: FeedDatabase,
    download_database: DownloadDatabase,
    operations: Operations,
) -> FastAPI:
    """Create and configure the admin FastAPI application instance.

    The admin app exposes private administration endpoints and should be bound
    to a private interface/port (e.g., 127.0.0.1). It includes only the admin
    API, the MCP server and the health check.

    Args:
        file_manager: The file manager instance.
        feed_database: The feed database instance.
        download_database: The download database instance.
        operations: Admin operation services served by the admin routes.

    Returns:
        Configured FastAPI application instance for admin APIs.
    """
    mcp = McpServer(operations)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        """Serve the MCP server while the app runs."""
        async with mcp.run():
            yield

    app = FastAPI(
        title="Anypod Admin",
        description="Private admin API for Anypod",
        version=anypod_version(),
        lifespan=lifespan,
    )

    # Register exception handlers
    app.add_exception_handler(HTTPException, log_http_exception)

    # Attach dependencies to app state
    app.state.file_manager = file_manager
    app.state.feed_database = feed_database
    app.state.download_database = download_database
    app.state.operations = operations

    # Include the admin API, MCP server and health routers
    _include_admin(app, operations, mcp)
    app.include_router(health.router, tags=["health"])

    # Added last, so it is the outermost of the app's middleware.
    app.add_middleware(RequestMetrics, routes=app.routes)

    logger.debug("FastAPI admin application created successfully")
    return app
