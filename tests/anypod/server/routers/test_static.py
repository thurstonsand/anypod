# pyright: reportPrivateUsage=false

"""Tests for the static file serving router."""

from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from fastapi import FastAPI, Response
from helpers.test_client import (
    ClientProtocol,
    ClientProtocol as TestClient,
    create_test_client,
)
import pytest

from anypod.db import DownloadDatabase, FeedDatabase, LayerDatabase
from anypod.db.types import (
    AS_TRANSCRIBED,
    Chapter,
    Download,
    DownloadStatus,
    Feed,
    SourceType,
)
from anypod.exceptions import (
    DatabaseOperationError,
    FileOperationError,
)
from anypod.file_manager import FileManager
from anypod.path_manager import PathManager
from anypod.server.routers.static import router
from anypod.transcripts import TranscriptStore
from anypod.transcripts.raw import RawTranscript, RawTurn, RawWord


class DirectoryListingParser(HTMLParser):
    """HTML parser to extract links from directory listing pages."""

    def __init__(self):
        super().__init__()
        self.links: list[tuple[str, str]] = []  # (href, text) pairs
        self.title = ""
        self._current_tag = ""
        self._current_href = ""
        self._collecting_text = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Handle opening HTML tags."""
        self._current_tag = tag
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value is not None:
                    self._current_href = value
                    self._collecting_text = True
        elif tag == "title":
            self._collecting_text = True

    def handle_endtag(self, tag: str) -> None:
        """Handle closing HTML tags."""
        if tag == "a" and self._current_href:
            self._collecting_text = False
            self._current_href = ""
        elif tag == "title":
            self._collecting_text = False
        self._current_tag = ""

    def handle_data(self, data: str) -> None:
        """Handle text content within HTML tags."""
        if self._collecting_text:
            if self._current_tag == "a" and self._current_href:
                self.links.append((self._current_href, data.strip()))
            elif self._current_tag == "title":
                self.title = data.strip()


def parse_directory_listing(html_content: str) -> DirectoryListingParser:
    """Parse HTML directory listing and return structured data."""
    parser = DirectoryListingParser()
    parser.feed(html_content)
    return parser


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
def app(
    mock_file_manager: Mock,
    mock_feed_database: Mock,
    mock_download_database: Mock,
) -> FastAPI:
    """Create a FastAPI app with the static router and mocked dependencies."""
    app = FastAPI()
    app.include_router(router)

    # Attach mocked dependencies to app state
    app.state.file_manager = mock_file_manager
    app.state.feed_database = mock_feed_database
    app.state.download_database = mock_download_database

    return app


@pytest.fixture
def client(app: FastAPI) -> ClientProtocol:
    """Create a test client for the static router."""
    return create_test_client(app)


def _file_response_side_effect(
    path: str | Path,
    media_type: str | None = None,
    headers: dict[str, str] | None = None,
    **_: object,
) -> Response:
    """Common FileResponse side-effect returning a lightweight Response."""
    return Response(content=b"", media_type=media_type, headers=headers)


# --- Tests for RSS feed endpoint ---


def test_root_redirects_to_feeds(client: TestClient):
    """GET / redirects visitors to the public feeds listing."""
    response = client.get("/", follow_redirects=False)

    assert response.status_code == 307
    assert response.headers["location"] == "feeds"


@patch("anypod.server.routers.static.FileResponse")
def test_serve_feed_success(
    mock_file_response: Mock, client: TestClient, mock_file_manager: Mock
):
    """Test successful RSS feed serving from filesystem."""
    mock_file_manager.get_feed_xml_path.return_value = Path("/ignored/test_feed.xml")
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get("/feeds/test_feed.xml")

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/rss+xml"
    assert "cache-control" in response.headers

    mock_file_manager.get_feed_xml_path.assert_called_once_with("test_feed")
    assert mock_file_response.called
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        "/ignored/test_feed.xml"
    )


def test_serve_feed_not_found(client: TestClient, mock_file_manager: Mock):
    """Test RSS feed serving when file is missing."""
    mock_file_manager.get_feed_xml_path.side_effect = FileNotFoundError("No file")

    response = client.get("/feeds/nonexistent_feed.xml")

    assert response.status_code == 404
    assert response.json()["detail"] == "Feed not found"


# --- Tests for media file endpoint ---


@patch("anypod.server.routers.static.FileResponse")
def test_serve_media_success(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
) -> None:
    """Test successful media file serving."""
    mock_file_manager.get_download_file_path.return_value = Path(
        "/ignored/test_video.mp4"
    )
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get("/media/test_feed/test_video.mp4")

    assert response.status_code == 200
    assert response.headers["content-type"] == "video/mp4"
    assert "cache-control" in response.headers
    assert response.headers["cache-control"] == "public, max-age=86400"

    mock_file_manager.get_download_file_path.assert_called_once_with(
        "test_feed", "test_video", "mp4"
    )
    assert mock_file_response.called
    assert mock_file_response.call_args is not None
    assert mock_file_response.call_args.kwargs.get("media_type") == "video/mp4"
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        "/ignored/test_video.mp4"
    )


def test_serve_media_file_not_found(client: TestClient, mock_file_manager: Mock):
    """Test media file serving when file doesn't exist."""
    mock_file_manager.get_download_file_path.side_effect = FileNotFoundError(
        "File not found"
    )

    response = client.get("/media/test_feed/nonexistent.mp4")

    assert response.status_code == 404
    assert response.json()["detail"] == "File not found"


@pytest.mark.parametrize(
    "url",
    [
        "/media/unknown_feed/episode.mp4",
        "/images/unknown_feed.jpg",
        "/images/unknown_feed/episode.jpg",
        "/transcripts/unknown_feed/episode.en.vtt",
    ],
)
def test_serve_missing_file_creates_no_directory(
    app: FastAPI, client: TestClient, tmp_path: Path, url: str
):
    """A request for a file that does not exist leaves the data directory alone."""
    app.state.file_manager = FileManager(PathManager(tmp_path, "http://localhost"))

    response = client.get(url)

    assert response.status_code == 404
    assert list(tmp_path.iterdir()) == []


def test_serve_media_file_operation_error(client: TestClient, mock_file_manager: Mock):
    """Test media file serving when file operation fails."""
    mock_file_manager.get_download_file_path.side_effect = FileOperationError(
        "File operation failed"
    )

    response = client.get("/media/test_feed/error_file.mp4")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


@patch("anypod.server.routers.static.FileResponse")
@pytest.mark.parametrize(
    "filename,ext,expected_content_type",
    [
        ("audio", "m4a", "audio/mp4"),  # Common podcast audio format
        ("video", "mp4", "video/mp4"),  # Common podcast video format
        ("audio", "mp3", "audio/mpeg"),  # Legacy podcast audio format
    ],
)
def test_serve_media_content_type_guessing(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
    filename: str,
    ext: str,
    expected_content_type: str,
) -> None:
    """Test that media content type is correctly guessed from extension."""
    mock_file_manager.get_download_file_path.return_value = Path(
        f"/ignored/{filename}.{ext}"
    )
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get(f"/media/test_feed/{filename}.{ext}")

    assert response.status_code == 200
    assert response.headers["content-type"] == expected_content_type

    # Verify the correct parameters were passed
    mock_file_manager.get_download_file_path.assert_called_once_with(
        "test_feed", filename, ext
    )
    # And that FileResponse was constructed with expected media type
    assert mock_file_response.called
    assert mock_file_response.call_args is not None
    assert (
        mock_file_response.call_args.kwargs.get("media_type") == expected_content_type
    )
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        f"/ignored/{filename}.{ext}"
    )


# --- Tests for feed browser endpoint ---


def test_browse_feeds_success(client: TestClient, mock_feed_database: Mock):
    """Test successful feed directory browsing."""
    # Mock feed database to return test feeds
    mock_feeds = [
        Feed(
            id="feed1",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/feed1",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        ),
        Feed(
            id="feed2",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/feed2",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        ),
    ]
    mock_feed_database.get_feeds.return_value = mock_feeds

    response = client.get("/feeds")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /feeds"

    # Extract all links
    links_by_href = dict(parsed.links)

    # Should NOT have parent directory link for top-level directory
    assert "../" not in links_by_href

    # Should have feed links
    assert "/feeds/feed1.xml" in links_by_href
    assert "/feeds/feed2.xml" in links_by_href
    assert links_by_href["/feeds/feed1.xml"] == "feed1.xml"
    assert links_by_href["/feeds/feed2.xml"] == "feed2.xml"

    # Should have exactly 2 links (2 feeds, no parent)
    assert len(parsed.links) == 2

    mock_feed_database.get_feeds.assert_called_once_with(enabled=True)


def test_browse_feeds_empty(client: TestClient, mock_feed_database: Mock):
    """Test feed directory browsing with no feeds."""
    mock_feed_database.get_feeds.return_value = []

    response = client.get("/feeds")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /feeds"

    # Should have no links (no parent link for top-level, no feeds)
    assert len(parsed.links) == 0


def test_browse_feeds_database_error(client: TestClient, mock_feed_database: Mock):
    """Test feed directory browsing when database fails."""
    mock_feed_database.get_feeds.side_effect = DatabaseOperationError("Database error")

    response = client.get("/feeds")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


# --- Tests for media browser endpoint ---


def test_browse_media_success(client: TestClient, mock_feed_database: Mock):
    """Test successful media directory browsing."""
    # Mock feed database to return test feeds
    mock_feeds = [
        Feed(
            id="podcast1",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/podcast1",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        ),
        Feed(
            id="podcast2",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/podcast2",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        ),
    ]
    mock_feed_database.get_feeds.return_value = mock_feeds

    response = client.get("/media")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /media"

    # Extract all links
    links_by_href = dict(parsed.links)

    # Should NOT have parent directory link for top-level directory
    assert "../" not in links_by_href

    # Should have feed directory links
    assert "/media/podcast1/" in links_by_href
    assert "/media/podcast2/" in links_by_href
    assert links_by_href["/media/podcast1/"] == "podcast1/"
    assert links_by_href["/media/podcast2/"] == "podcast2/"

    # Should have exactly 2 links (2 feeds, no parent)
    assert len(parsed.links) == 2

    mock_feed_database.get_feeds.assert_called_once_with(enabled=True)


def test_browse_media_empty(client: TestClient, mock_feed_database: Mock):
    """Test media directory browsing with no feeds."""
    mock_feed_database.get_feeds.return_value = []

    response = client.get("/media")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /media"

    # Should have no links (no parent link for top-level, no feeds)
    assert len(parsed.links) == 0


# --- Tests for media feed browser endpoint ---


def test_browse_media_feed_success(client: TestClient, mock_download_database: Mock):
    """Test successful media feed directory browsing."""
    # Mock download database to return test downloads
    mock_downloads = [
        Download(
            feed_id="test_feed",
            id="video1",
            source_url="https://example.com/video1",
            title="Test Video 1",
            published=datetime(2024, 1, 1, tzinfo=UTC),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1000000,
            duration=600,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at=datetime(2024, 1, 1, tzinfo=UTC),
        ),
        Download(
            feed_id="test_feed",
            id="audio1",
            source_url="https://example.com/audio1",
            title="Test Audio 1",
            published=datetime(2024, 1, 2, tzinfo=UTC),
            ext="m4a",
            mime_type="audio/mp4",
            filesize=500000,
            duration=300,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=datetime(2024, 1, 2, tzinfo=UTC),
            updated_at=datetime(2024, 1, 2, tzinfo=UTC),
        ),
    ]
    mock_download_database.get_downloads_by_status.return_value = mock_downloads

    response = client.get("/media/test_feed")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /media/test_feed"

    # Extract all links
    links_by_href = dict(parsed.links)

    # Should have parent directory link pointing to /media
    assert "/media" in links_by_href
    assert links_by_href["/media"] == "../"

    # Should have media file links
    assert "/media/test_feed/video1.mp4" in links_by_href
    assert "/media/test_feed/audio1.m4a" in links_by_href
    assert links_by_href["/media/test_feed/video1.mp4"] == "video1.mp4"
    assert links_by_href["/media/test_feed/audio1.m4a"] == "audio1.m4a"

    # Should have exactly 3 links (parent + 2 media files)
    assert len(parsed.links) == 3

    mock_download_database.get_downloads_by_status.assert_called_once_with(
        DownloadStatus.DOWNLOADED, feed_id="test_feed"
    )


def test_browse_media_feed_empty(client: TestClient, mock_download_database: Mock):
    """Test media feed directory browsing with no downloads."""
    mock_download_database.get_downloads_by_status.return_value = []

    response = client.get("/media/empty_feed")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /media/empty_feed"

    # Extract all links
    links_by_href = dict(parsed.links)

    # Should have parent directory link pointing to /media
    assert "/media" in links_by_href
    assert links_by_href["/media"] == "../"

    # Should have exactly 1 link (just parent, no media files)
    assert len(parsed.links) == 1


def test_browse_media_feed_database_error(
    client: TestClient, mock_download_database: Mock
):
    """Test media feed directory browsing when database fails."""
    mock_download_database.get_downloads_by_status.side_effect = DatabaseOperationError(
        "Database error"
    )

    response = client.get("/media/error_feed")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


def test_browse_media_feed_html_escaping(
    client: TestClient, mock_download_database: Mock
):
    """Test that HTML content is properly escaped in directory listings."""
    from datetime import UTC, datetime

    # Create download with special characters that need escaping
    mock_downloads = [
        Download(
            feed_id="test_feed",
            id="video<script>alert('xss')</script>",
            source_url="https://example.com/video1",
            title="Test Video with <special> chars & symbols",
            published=datetime(2024, 1, 1, tzinfo=UTC),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1000000,
            duration=600,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at=datetime(2024, 1, 1, tzinfo=UTC),
        ),
    ]
    mock_download_database.get_downloads_by_status.return_value = mock_downloads

    response = client.get("/media/test_feed")

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"

    # Parse HTML semantically
    parsed = parse_directory_listing(response.text)

    # Check page title
    assert parsed.title == "Index of /media/test_feed"

    # Verify HTML escaping in the raw HTML (before parsing)
    raw_html = response.text
    assert "&lt;script&gt;" in raw_html  # Script tags should be escaped in raw HTML
    assert "alert(&#x27;xss&#x27;)" in raw_html  # Single quotes should be escaped

    # The parser correctly unescapes HTML entities, so parsed text contains original characters
    link_texts = [text for _, text in parsed.links]
    assert "video<script>alert('xss')</script>.mp4" in link_texts


# --- Tests for image serving endpoints ---


@patch("anypod.server.routers.static.FileResponse")
def test_serve_feed_image_success(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
) -> None:
    """Test successful feed image serving."""
    mock_file_manager.get_image_path.return_value = Path("/ignored/test_feed.jpg")
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get("/images/test_feed.jpg")

    assert response.status_code == 200
    assert response.headers["content-type"] == "image/jpeg"
    assert "cache-control" in response.headers
    assert response.headers["cache-control"] == "public, max-age=86400"

    mock_file_manager.get_image_path.assert_called_once_with("test_feed", None, "jpg")


def test_serve_feed_image_not_found(client: TestClient, mock_file_manager: Mock):
    """Test feed image serving when file doesn't exist."""
    mock_file_manager.get_image_path.side_effect = FileNotFoundError("File not found")

    response = client.get("/images/nonexistent_feed.jpg")

    assert response.status_code == 404
    assert response.json()["detail"] == "Feed image not found"


def test_serve_feed_image_operation_error(client: TestClient, mock_file_manager: Mock):
    """Test feed image serving when file operation fails."""
    mock_file_manager.get_image_path.side_effect = FileOperationError(
        "File operation failed"
    )

    response = client.get("/images/error_feed.jpg")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


@patch("anypod.server.routers.static.FileResponse")
def test_serve_download_image_success(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
) -> None:
    """Test successful download image serving."""
    mock_file_manager.get_image_path.return_value = Path("/ignored/download123.jpg")
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get("/images/test_feed/download123.jpg")

    assert response.status_code == 200
    assert response.headers["content-type"] == "image/jpeg"
    assert "cache-control" in response.headers
    assert response.headers["cache-control"] == "public, max-age=86400"

    mock_file_manager.get_image_path.assert_called_once_with(
        "test_feed", "download123", "jpg"
    )


def test_serve_download_image_not_found(client: TestClient, mock_file_manager: Mock):
    """Test download image serving when file doesn't exist."""
    mock_file_manager.get_image_path.side_effect = FileNotFoundError("File not found")

    response = client.get("/images/test_feed/nonexistent_download.jpg")

    assert response.status_code == 404
    assert response.json()["detail"] == "Download image not found"


def test_serve_download_image_operation_error(
    client: TestClient, mock_file_manager: Mock
):
    """Test download image serving when file operation fails."""
    mock_file_manager.get_image_path.side_effect = FileOperationError(
        "File operation failed"
    )

    response = client.get("/images/test_feed/error_download.jpg")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


@patch("anypod.server.routers.static.FileResponse")
@pytest.mark.parametrize(
    "ext,expected_content_type",
    [
        ("jpg", "image/jpeg"),
        ("jpeg", "image/jpeg"),
        ("png", "image/png"),
        ("webp", "image/webp"),
    ],
)
def test_serve_image_content_type_guessing(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
    ext: str,
    expected_content_type: str,
) -> None:
    """Test that image content type is correctly guessed from extension."""
    mock_file_manager.get_image_path.return_value = Path(f"/ignored/test_image.{ext}")
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get(f"/images/test_feed.{ext}")

    assert response.status_code == 200
    assert response.headers["content-type"] == expected_content_type

    # Verify the correct parameters were passed
    mock_file_manager.get_image_path.assert_called_once_with("test_feed", None, ext)
    assert mock_file_response.called
    assert mock_file_response.call_args is not None
    assert (
        mock_file_response.call_args.kwargs.get("media_type") == expected_content_type
    )
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        f"/ignored/test_image.{ext}"
    )


@pytest.mark.parametrize(
    "feed_id",
    [
        "valid_feed",  # Valid but image not found
        "feed123",
        "feed_name",
        "feed-name",
        "a",  # Minimum length
        "a" * 255,  # Maximum length
    ],
)
def test_serve_feed_image_valid_ids_reach_handler(
    client: TestClient, mock_file_manager: Mock, feed_id: str
):
    """Test that valid feed IDs pass validation and reach the file manager."""
    # Valid IDs should reach the file manager
    mock_file_manager.get_image_path.side_effect = FileNotFoundError("File not found")

    response = client.get(f"/images/{feed_id}.jpg")
    assert response.status_code == 404  # Image not found

    # Should have called the file manager
    mock_file_manager.get_image_path.assert_called_once_with(feed_id, None, "jpg")


@pytest.mark.parametrize(
    "feed_id,expected_status",
    [
        # Invalid feed IDs (FastAPI returns 422 for validation errors)
        ("feed$", 422),
        ("feed<script>", 422),
        ("feed with spaces", 422),
        ("feed.with.dots", 422),
        ("a" * 256, 422),  # Too long
        # Path traversal attempts (routing returns 404)
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        (
            "feed/../../../etc",
            404,
        ),  # Contains slashes, routing resolves to different path
        ("feed%2e%2e%2f", 404),  # URL encoded ../, routing sees as different path
    ],
)
def test_serve_feed_image_invalid_ids_rejected(
    client: TestClient, mock_file_manager: Mock, feed_id: str, expected_status: int
):
    """Test that invalid feed IDs are rejected before reaching the file manager."""
    # Invalid IDs should not reach the file manager
    mock_file_manager.get_image_path.side_effect = Exception("Should not be called")

    response = client.get(f"/images/{feed_id}.jpg")
    assert response.status_code == expected_status

    # Should not have called the file manager
    mock_file_manager.get_image_path.assert_not_called()


@pytest.mark.parametrize(
    "filename,expected_status",
    [
        # Valid filenames
        ("valid_download", 404),  # Valid but image not found
        ("download123", 404),
        ("download.with.dots", 404),  # Dots allowed in filename
        # Basic security cases
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        ("download$", 422),  # Invalid characters
        (".", 400),  # Path traversal attempt
        ("..", 400),  # Path traversal attempt
    ],
)
def test_serve_download_image_validation(
    client: TestClient, mock_file_manager: Mock, filename: str, expected_status: int
):
    """Test download image endpoint filename validation."""
    if expected_status == 404:
        mock_file_manager.get_image_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/images/valid_feed/{filename}.jpg")
    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "ext,expected_status",
    [
        # Valid extensions
        ("jpg", 404),  # Valid but file not found
        ("jpeg", 404),
        ("png", 404),
        ("webp", 404),
        # Basic security cases
        ("../../../etc", 404),  # Path traversal - routing returns 404
        ("jpg$", 422),  # Invalid characters
    ],
)
def test_serve_image_extension_validation(
    client: TestClient,
    mock_file_manager: Mock,
    ext: str,
    expected_status: int,
):
    """Test image serve endpoint extension validation."""
    if expected_status == 404:
        # For file not found (normal case)
        mock_file_manager.get_image_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/images/valid_feed.{ext}")
    assert response.status_code == expected_status


def test_serve_image_security_validation(client: TestClient, mock_file_manager: Mock):
    """Test that security validation prevents path traversal for images."""
    # Mock should never be called for malicious input
    mock_file_manager.get_image_path.side_effect = Exception("Should not be called")

    # Test the dependency validation catches . and ..
    response = client.get("/images/valid_feed/..jpg")
    assert response.status_code == 400
    mock_file_manager.get_image_path.assert_not_called()


# --- Security Tests ---


@pytest.mark.parametrize(
    "feed_id",
    [
        "valid_feed",  # Valid but feed not found
        "feed123",
        "feed_name",
        "feed-name",
        "a",  # Minimum length
        "a" * 255,  # Maximum length
    ],
)
def test_serve_feed_valid_ids_reach_handler(
    client: TestClient, mock_file_manager: Mock, feed_id: str
):
    """Test that valid feed IDs pass validation and reach the FileManager."""
    mock_file_manager.get_feed_xml_path.side_effect = FileNotFoundError("not found")

    response = client.get(f"/feeds/{feed_id}.xml")
    assert response.status_code == 404  # Feed not found

    mock_file_manager.get_feed_xml_path.assert_called_once_with(feed_id)


@pytest.mark.parametrize(
    "feed_id,expected_status",
    [
        # Invalid feed IDs (FastAPI returns 422 for validation errors)
        ("feed$", 422),
        ("feed<script>", 422),
        ("feed with spaces", 422),
        ("feed.with.dots", 422),
        ("a" * 256, 422),  # Too long
        # Path traversal attempts (routing returns 404)
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        (
            "feed/../../../etc",
            404,
        ),  # Contains slashes, routing resolves to different path
        ("feed%2e%2e%2f", 404),  # URL encoded ../, routing sees as different path
    ],
)
def test_serve_feed_invalid_ids_rejected(
    client: TestClient, mock_file_manager: Mock, feed_id: str, expected_status: int
):
    """Test that invalid feed IDs are rejected before reaching the FileManager."""
    mock_file_manager.get_feed_xml_path.side_effect = Exception("Should not be called")

    response = client.get(f"/feeds/{feed_id}.xml")
    assert response.status_code == expected_status

    mock_file_manager.get_feed_xml_path.assert_not_called()


@pytest.mark.parametrize(
    "feed_id,expected_status",
    [
        # Valid feed IDs
        ("valid_feed", 200),
        ("feed123", 200),
        ("feed-name", 200),
        # Basic security cases
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        ("feed$", 422),  # Invalid characters
        ("feed with spaces", 422),  # Spaces not allowed
    ],
)
def test_browse_media_feed_validation(
    client: TestClient, mock_download_database: Mock, feed_id: str, expected_status: int
):
    """Test media browse endpoint validation for feed IDs."""
    mock_download_database.get_downloads_by_status.return_value = []
    response = client.get(f"/media/{feed_id}")
    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "filename,expected_status",
    [
        # Valid filenames
        ("valid_file", 404),  # Valid but file not found
        ("file.with.dots", 404),  # Dots allowed in filename
        # Basic security cases
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        ("file$", 422),  # Invalid characters
        (".", 400),  # Path traversal attempt
        ("..", 400),  # Path traversal attempt
    ],
)
def test_serve_media_filename_validation(
    client: TestClient, mock_file_manager: Mock, filename: str, expected_status: int
):
    """Test media serve endpoint filename validation."""
    if expected_status == 404:
        mock_file_manager.get_download_file_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/media/valid_feed/{filename}.mp4")
    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "ext,expected_status",
    [
        # Valid extensions
        ("mp4", 404),  # Valid but file not found
        ("m4a", 404),
        # Basic security cases
        ("../../../etc", 200),  # Path traversal - routing redirects to browse route
        ("mp4$", 422),  # Invalid characters
    ],
)
def test_serve_media_extension_validation(
    client: TestClient,
    mock_file_manager: Mock,
    mock_download_database: Mock,
    ext: str,
    expected_status: int,
):
    """Test media serve endpoint extension validation."""
    if expected_status in (404, 200):
        # For file not found (normal case) and path traversal that gets routed to browse
        mock_file_manager.get_download_file_path.side_effect = FileNotFoundError(
            "File not found"
        )
        mock_download_database.get_downloads_by_status.return_value = []

    response = client.get(f"/media/valid_feed/valid_filename.{ext}")
    assert response.status_code == expected_status


def test_serve_media_path_traversal_basic(client: TestClient):
    """Test basic path traversal protection."""
    # FastAPI routing should reject these before they reach our handlers
    response = client.get("/media/../../../etc/passwd/file.mp4")
    assert response.status_code in [422, 404]


def test_serve_media_security_validation(client: TestClient, mock_file_manager: Mock):
    """Test that security validation prevents path traversal."""
    # Mock should never be called for malicious input
    mock_file_manager.get_download_file_path.side_effect = Exception(
        "Should not be called"
    )

    # Test the dependency validation catches . and ..
    response = client.get("/media/valid_feed/...mp4")
    assert response.status_code == 400
    mock_file_manager.get_download_file_path.assert_not_called()


# --- Tests for transcript serving endpoint ---


@patch("anypod.server.routers.static.FileResponse")
def test_serve_transcript_success(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
) -> None:
    """Test successful transcript file serving."""
    mock_file_manager.get_transcript_path.return_value = Path(
        "/ignored/test_video.en.vtt"
    )
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get("/transcripts/test_feed/test_video.en.vtt")

    assert response.status_code == 200
    # FastAPI adds charset=utf-8 to text/* MIME types
    assert response.headers["content-type"] == "text/vtt; charset=utf-8"
    assert "cache-control" in response.headers
    assert response.headers["cache-control"] == "public, max-age=86400"

    mock_file_manager.get_transcript_path.assert_called_once_with(
        "test_feed", "test_video", "en", "vtt"
    )
    assert mock_file_response.called
    assert mock_file_response.call_args is not None
    assert mock_file_response.call_args.kwargs.get("media_type") == "text/vtt"
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        "/ignored/test_video.en.vtt"
    )


def test_serve_transcript_not_found(client: TestClient, mock_file_manager: Mock):
    """Test transcript serving when file doesn't exist."""
    mock_file_manager.get_transcript_path.side_effect = FileNotFoundError(
        "File not found"
    )

    response = client.get("/transcripts/test_feed/nonexistent.en.vtt")

    assert response.status_code == 404
    assert response.json()["detail"] == "Transcript not found"


def test_serve_transcript_file_operation_error(
    client: TestClient, mock_file_manager: Mock
):
    """Test transcript serving when file operation fails."""
    mock_file_manager.get_transcript_path.side_effect = FileOperationError(
        "File operation failed"
    )

    response = client.get("/transcripts/test_feed/error_file.en.vtt")

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"


@patch("anypod.server.routers.static.FileResponse")
@pytest.mark.parametrize(
    "lang,ext,expected_content_type",
    [
        ("en", "vtt", "text/vtt; charset=utf-8"),  # WebVTT format
        ("es", "vtt", "text/vtt; charset=utf-8"),  # Spanish WebVTT
        ("fr", "vtt", "text/vtt; charset=utf-8"),  # French WebVTT
    ],
)
def test_serve_transcript_content_type_guessing(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
    lang: str,
    ext: str,
    expected_content_type: str,
) -> None:
    """Test that transcript content type is correctly guessed from extension."""
    mock_file_manager.get_transcript_path.return_value = Path(
        f"/ignored/video.{lang}.{ext}"
    )
    mock_file_response.side_effect = _file_response_side_effect

    response = client.get(f"/transcripts/test_feed/video.{lang}.{ext}")

    assert response.status_code == 200
    # FastAPI adds charset=utf-8 to text/* MIME types
    assert response.headers["content-type"] == expected_content_type

    # Verify the correct parameters were passed
    mock_file_manager.get_transcript_path.assert_called_once_with(
        "test_feed", "video", lang, ext
    )
    # And that FileResponse was constructed with expected media type (without charset)
    assert mock_file_response.called
    assert mock_file_response.call_args is not None
    assert mock_file_response.call_args.kwargs.get("media_type") == "text/vtt"
    assert mock_file_response.call_args.kwargs.get("path") == Path(
        f"/ignored/video.{lang}.{ext}"
    )


@patch("anypod.server.routers.static.FileResponse")
def test_serve_transcript_head_request(
    mock_file_response: Mock,
    client: TestClient,
    mock_file_manager: Mock,
) -> None:
    """Test HEAD request returns correct headers without body."""
    mock_file_manager.get_transcript_path.return_value = Path(
        "/ignored/test_video.en.vtt"
    )
    mock_file_response.side_effect = _file_response_side_effect

    response = client.head("/transcripts/test_feed/test_video.en.vtt")

    assert response.status_code == 200
    # FastAPI adds charset=utf-8 to text/* MIME types
    assert response.headers["content-type"] == "text/vtt; charset=utf-8"
    assert "cache-control" in response.headers

    mock_file_manager.get_transcript_path.assert_called_once_with(
        "test_feed", "test_video", "en", "vtt"
    )


@pytest.mark.parametrize(
    "filename,expected_status",
    [
        # Valid filenames
        ("valid_video", 404),  # Valid but transcript not found
        ("video123", 404),
        ("video.with.dots", 404),  # Dots allowed in filename
        # Basic security cases
        ("../../../etc/passwd", 404),  # Contains slashes, routing returns 404
        ("video$", 422),  # Invalid characters
        (".", 400),  # Path traversal attempt
        ("..", 400),  # Path traversal attempt
    ],
)
def test_serve_transcript_filename_validation(
    client: TestClient, mock_file_manager: Mock, filename: str, expected_status: int
):
    """Test transcript endpoint filename validation."""
    if expected_status == 404:
        mock_file_manager.get_transcript_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/transcripts/valid_feed/{filename}.en.vtt")
    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "lang,expected_status",
    [
        # Valid language codes
        ("en", 404),  # Valid but file not found
        ("es", 404),
        ("fr", 404),
        (
            "zh-CN",
            404,
        ),  # Language code with hyphen (dots allowed in filename validation)
        # Basic security cases
        ("../../../etc", 404),  # Path traversal - routing returns 404
        ("en$", 422),  # Invalid characters
        (".", 404),  # Path traversal - routing returns 404
        ("..", 404),  # Path traversal - routing returns 404
    ],
)
def test_serve_transcript_lang_validation(
    client: TestClient, mock_file_manager: Mock, lang: str, expected_status: int
):
    """Test transcript endpoint language code validation."""
    if expected_status == 404:
        mock_file_manager.get_transcript_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/transcripts/valid_feed/video.{lang}.vtt")
    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "ext,expected_status",
    [
        # Valid extensions
        ("vtt", 404),  # Valid but file not found
        ("srt", 404),
        # Basic security cases
        ("../../../etc", 404),  # Path traversal - routing returns 404
        ("vtt$", 422),  # Invalid characters
    ],
)
def test_serve_transcript_extension_validation(
    client: TestClient,
    mock_file_manager: Mock,
    ext: str,
    expected_status: int,
):
    """Test transcript endpoint extension validation."""
    if expected_status == 404:
        mock_file_manager.get_transcript_path.side_effect = FileNotFoundError(
            "File not found"
        )

    response = client.get(f"/transcripts/valid_feed/video.en.{ext}")
    assert response.status_code == expected_status


def test_serve_transcript_security_validation(
    client: TestClient, mock_file_manager: Mock
):
    """Test that security validation prevents path traversal for transcripts."""
    # Mock should never be called for malicious input
    mock_file_manager.get_transcript_path.side_effect = Exception(
        "Should not be called"
    )

    # Test the dependency validation catches . and ..
    response = client.get("/transcripts/valid_feed/...en.vtt")
    assert response.status_code == 400
    mock_file_manager.get_transcript_path.assert_not_called()


# --- Tests for anypod's own transcript endpoint ---


def _transcribed_download(transcribed: bool, download_id: str = "ep") -> Download:
    return Download(
        feed_id="test_feed",
        id=download_id,
        source_url="https://example.com/ep",
        title="Ep",
        published=datetime(2026, 11, 1, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=1000,
        duration=60,
        status=DownloadStatus.DOWNLOADED,
        transcribed_at=datetime(2026, 12, 1, tzinfo=UTC) if transcribed else None,
    )


def test_serve_anypod_transcript_as_webvtt_with_speakers(
    app: FastAPI, client: TestClient, mock_download_database: Mock, tmp_path: Path
) -> None:
    """A transcribed episode's transcript is served at its URL, even when its ID has dots."""
    paths = PathManager(tmp_path, "http://localhost")
    layers = Mock(spec=LayerDatabase)
    layers.layers = AsyncMock(return_value={("test_feed", "part.1"): AS_TRANSCRIBED})
    app.state.transcript_store = TranscriptStore(paths, layers)
    raw = paths.raw_transcript_path("test_feed", "part.1")
    raw.parent.mkdir(parents=True)
    raw.write_text(
        RawTranscript(
            version=1,
            duration=10.0,
            models={},
            words=[RawWord(start=1.0, end=1.5, text="Hello.")],
            turns=[RawTurn(start=0.5, end=2.0, label="v1")],
            voices=[],
        ).model_dump_json()
    )
    mock_download_database.get_download_by_id.return_value = _transcribed_download(
        True, "part.1"
    )
    url = paths.anypod_transcript_url("test_feed", "part.1")

    response = client.get(url.removeprefix("http://localhost"))

    mock_download_database.get_download_by_id.assert_called_once_with(
        "test_feed", "part.1"
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "text/vtt; charset=utf-8"
    assert response.text == (
        "WEBVTT\n\n00:00:01.000 --> 00:00:01.500\n<v Speaker 1>Hello.\n"
    )


def test_serve_anypod_transcript_of_an_untranscribed_episode_is_not_found(
    app: FastAPI, client: TestClient, mock_download_database: Mock, tmp_path: Path
) -> None:
    """An episode anypod has not transcribed has no such transcript."""
    app.state.transcript_store = TranscriptStore(
        PathManager(tmp_path, "http://x"), Mock(spec=LayerDatabase)
    )
    mock_download_database.get_download_by_id.return_value = _transcribed_download(
        False
    )

    response = client.get("/transcripts/test_feed/ep/anypod.vtt")

    assert response.status_code == 404


def test_serve_chapters_as_a_json_chapters_file(
    client: TestClient, mock_download_database: Mock
) -> None:
    """Any version a link names serves the chapters the episode has now, title and start alone."""
    download = _transcribed_download(True).model_copy(
        update={
            "chapters": [
                Chapter(
                    start=0,
                    title="Intro",
                    ad=False,
                    resumed=False,
                    creator_start=0,
                    creator_title="Intro",
                ),
                Chapter(
                    start=95.25,
                    title="Ad: Squarespace",
                    ad=True,
                    resumed=False,
                    creator_start=None,
                    creator_title=None,
                ),
            ]
        }
    )
    mock_download_database.get_download_by_id.return_value = download

    response = client.get("/chapters/test_feed/ep/0123abcd.json")

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json+chapters"
    assert response.json() == {
        "version": "1.2.0",
        "chapters": [
            {"startTime": 0, "title": "Intro"},
            {"startTime": 95.2, "title": "Ad: Squarespace"},
        ],
    }


@pytest.mark.parametrize(
    "update",
    [{"chapters": None}, {"chapters": []}, {"status": DownloadStatus.ARCHIVED}],
)
def test_serve_chapters_of_an_episode_without_them_is_not_found(
    client: TestClient, mock_download_database: Mock, update: dict[str, object]
) -> None:
    """No chapters, or no media in the RSS, is a 404."""
    chapters = [
        Chapter(
            start=0,
            title="Intro",
            ad=False,
            resumed=False,
            creator_start=0,
            creator_title="Intro",
        )
    ]
    mock_download_database.get_download_by_id.return_value = _transcribed_download(
        True
    ).model_copy(update={"chapters": chapters, **update})

    response = client.get("/chapters/test_feed/ep/0123abcd.json")

    assert response.status_code == 404
