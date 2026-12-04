# pyright: reportPrivateUsage=false

"""Tests for the FastAPI application factory."""

from collections.abc import Callable, Iterator
from importlib.metadata import version
import io
import json
import logging
from pathlib import Path
import re
from typing import Any, TextIO, cast
from unittest.mock import AsyncMock, Mock

from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from helpers.test_client import ClientProtocol, create_test_client
import httpx
import pytest

from anypod.clips import ClipLibrary, ClipPages
from anypod.db import ClipDatabase, LayerDatabase
from anypod.db.download_db import DownloadDatabase
from anypod.db.feed_db import FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.file_manager import FileManager
from anypod.logging_config import setup_logging
from anypod.metrics import MetricEvent
from anypod.operations import Operations
from anypod.path_manager import PathManager
from anypod.server.app import create_app
from anypod.transcripts import TranscriptStore


@pytest.fixture
def mock_file_manager() -> Mock:
    """Create a mock FileManager for testing."""
    return Mock(spec=FileManager)


@pytest.fixture
def mock_feed_database() -> Mock:
    """Create a mock FeedDatabase for testing."""
    return Mock(spec=FeedDatabase)


@pytest.fixture
def mock_download_database() -> Mock:
    """Create a mock DownloadDatabase for testing."""
    return Mock(spec=DownloadDatabase)


@pytest.fixture
def mock_operations() -> Mock:
    """Create a mock Operations container for testing."""
    return Mock(spec=Operations)


@pytest.fixture
def app_with_mocks(
    mock_file_manager: Mock,
    mock_feed_database: Mock,
    mock_download_database: Mock,
    mock_operations: Mock,
) -> FastAPI:
    """Create a FastAPI app with mocked dependencies."""
    return create_app(
        file_manager=mock_file_manager,
        feed_database=mock_feed_database,
        download_database=mock_download_database,
        operations=mock_operations,
        clip_pages=Mock(spec=ClipPages),
        transcript_store=Mock(spec=TranscriptStore),
    )


@pytest.fixture
def client(app_with_mocks: FastAPI) -> ClientProtocol:
    """Create a test client for the FastAPI app."""
    return create_test_client(app_with_mocks)


# --- Tests for create_app ---


def test_create_app_basic_creation(
    mock_file_manager: Mock,
    mock_feed_database: Mock,
    mock_download_database: Mock,
    mock_operations: Mock,
):
    """Test that create_app returns a properly configured FastAPI instance."""
    app = create_app(
        file_manager=mock_file_manager,
        feed_database=mock_feed_database,
        download_database=mock_download_database,
        operations=mock_operations,
        clip_pages=Mock(spec=ClipPages),
        transcript_store=Mock(spec=TranscriptStore),
    )

    assert app.title == "Anypod"
    assert app.description == "Thin yt-dlp -> podcast solution"
    assert app.version == version("anypod")


def test_create_app_dependencies_attached(
    mock_file_manager: Mock,
    mock_feed_database: Mock,
    mock_download_database: Mock,
    mock_operations: Mock,
):
    """Test that dependencies are properly attached to app state."""
    app = create_app(
        file_manager=mock_file_manager,
        feed_database=mock_feed_database,
        download_database=mock_download_database,
        operations=mock_operations,
        clip_pages=Mock(spec=ClipPages),
        transcript_store=Mock(spec=TranscriptStore),
    )

    assert app.state.file_manager is mock_file_manager
    assert app.state.feed_database is mock_feed_database
    assert app.state.download_database is mock_download_database
    assert app.state.operations is mock_operations


# --- Tests for the http_request metric event ---

_SAMPLE_PARAMS = {
    "feed_id": "news",
    "download_id": "ep1",
    "clip_id": "c1",
    "run_id": "run_0123456789",
    "ext": "mp4",
    "lang": "en",
}


def _console() -> logging.StreamHandler[TextIO]:
    """The handler that writes anypod's log to stdout."""
    return cast(logging.StreamHandler[TextIO], logging.getLogger("anypod").handlers[0])


@pytest.fixture
def metric_events(
    tmp_path: Path,
) -> Iterator[Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]]]:
    """Log as JSON to a buffer standing in for stdout, and to a metrics file.

    Yields:
        A function returning what was logged so far, as read from the log
        and from the metrics file.
    """
    metrics_file = tmp_path / "metrics.jsonl"
    stdout = io.StringIO()
    setup_logging("json", "INFO", include_stacktrace=False, metrics_file=metrics_file)
    _console().setStream(stdout)

    def read() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        logged = [json.loads(line) for line in stdout.getvalue().splitlines()]
        in_file = [json.loads(line) for line in metrics_file.read_text().splitlines()]
        return logged, in_file

    yield read
    setup_logging("human", "INFO", include_stacktrace=False, metrics_file=None)


@pytest.mark.asyncio
async def test_every_route_logs_one_http_request_event_to_the_log_and_the_file(
    admin_app: FastAPI,
    core: SqlalchemyCore,
    clip_library: ClipLibrary,
    path_manager: PathManager,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """Each route of both servers answers, or fails, with one event naming its template."""
    transcript_store = TranscriptStore(path_manager, LayerDatabase(core))
    public_app = create_app(
        file_manager=admin_app.state.file_manager,
        feed_database=admin_app.state.feed_database,
        download_database=admin_app.state.download_database,
        operations=admin_app.state.operations,
        clip_pages=ClipPages(
            ClipDatabase(core),
            DownloadDatabase(core),
            FeedDatabase(core),
            transcript_store,
            clip_library,
            path_manager,
        ),
        transcript_store=transcript_store,
        include_admin=True,
    )
    expected: list[tuple[str, str]] = []
    for app in (public_app, admin_app):
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://anypod.test",
            ) as client,
        ):
            for route in iter_route_contexts(app.routes):
                assert route.path is not None
                path = re.sub(
                    r"{(\w+)}", lambda m: _SAMPLE_PARAMS[m.group(1)], route.path
                )
                for method in sorted(route.methods or {"POST"}):
                    await client.request(method, path)
                    expected.append((method, route.path))

    logged, in_file = metric_events()

    assert len(expected) > 60
    for lines in (logged, in_file):
        requests = [e for e in lines if e.get("event") == "http_request"]
        assert sorted((e["method"], e["route"]) for e in requests) == sorted(expected)
    # The file keeps metric events only; the log keeps everything else too.
    assert {e["event"] for e in in_file} <= set(MetricEvent)
    assert any("event" not in e for e in logged)


def test_a_range_of_a_media_file_reports_what_was_sent_and_names_its_episode(
    tmp_path: Path,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """The event carries the range served, the episode, and no query string."""
    media = tmp_path / "ep1.mp4"
    media.write_bytes(bytes(1000))
    file_manager = Mock(spec=FileManager)
    file_manager.get_download_file_path = AsyncMock(return_value=media)
    app = create_app(
        file_manager=file_manager,
        feed_database=Mock(spec=FeedDatabase),
        download_database=Mock(spec=DownloadDatabase),
        operations=Mock(spec=Operations),
        clip_pages=Mock(spec=ClipPages),
        transcript_store=Mock(spec=TranscriptStore),
    )
    client = TestClient(app, client=("203.0.113.9", 4000))

    client.get(
        "/media/news/ep1.mp4?token=secret",
        headers={"Range": "bytes=100-299", "User-Agent": "Pocket Casts"},
    )
    client.get("/media/news/ep1.mp4")

    _, in_file = metric_events()
    ranged, whole = in_file
    assert ranged | {"seconds": 0, "timestamp": ""} == ranged | {
        "event": "http_request",
        "method": "GET",
        "route": "/media/{feed_id}/{download_id}.{ext}",
        "path": "/media/news/ep1.mp4",
        "feed_id": "news",
        "download_id": "ep1",
        "ext": "mp4",
        "status": 206,
        "bytes": 200,
        "complete": True,
        "range_request": True,
        "range_start": 100,
        "range_end": 299,
        "resource_bytes": 1000,
        "user_agent": "Pocket Casts",
        "client_ip": "203.0.113.9",
        "seconds": 0,
        "timestamp": "",
    }
    assert "secret" not in json.dumps(ranged)
    assert (whole["status"], whole["bytes"], whole["range_request"]) == (
        200,
        1000,
        False,
    )
    assert (whole["resource_bytes"], whole["complete"]) == (1000, True)
