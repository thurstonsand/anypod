"""FastAPI application factory for Anypod HTTP server.

This module provides the factory function for creating and configuring
the FastAPI application instance with all necessary middleware and routers.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
import logging

from fastapi import FastAPI, HTTPException, Request
from fastapi.exception_handlers import http_exception_handler

# from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response
from starlette.routing import Route

from ..clips import ClipPages
from ..db.download_db import DownloadDatabase
from ..db.feed_db import FeedDatabase
from ..file_manager import FileManager
from ..operations import Operations
from ..operations.status import anypod_version
from ..transcripts import TranscriptStore
from .call_recording import AdminCallRecorder
from .errors import register_admin_error_handlers
from .mcp import MCP_PATH, McpServer
from .routers import admin, clips, health, static

logger = logging.getLogger(__name__)


class LoggingMiddleware(BaseHTTPMiddleware):
    """Middleware to log HTTP requests and responses."""

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        """Process request and log details.

        Args:
            request: The incoming HTTP request.
            call_next: The next middleware or endpoint to call.

        Returns:
            The HTTP response.
        """
        logger.debug(
            "HTTP request received",
            extra={
                "method": request.method,
                "path": request.url.path,
                "client": request.client.host if request.client else None,
            },
        )

        response = await call_next(request)

        logger.debug(
            "HTTP response sent",
            extra={
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
            },
        )

        return response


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

    # Add custom logging middleware
    app.add_middleware(LoggingMiddleware)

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

    # Reuse logging middleware for consistency
    app.add_middleware(LoggingMiddleware)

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

    logger.debug("FastAPI admin application created successfully")
    return app
