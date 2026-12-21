# pyright: reportPrivateUsage=false

"""Unit tests for ImageDownloader.

Covers direct HTTP image downloads and yt-dlp-backed feed thumbnail downloads.
"""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from helpers.sources import no_podcast_source
import httpx
import pytest
import respx

from anypod.config import FeedConfig
from anypod.db.types import Feed, SourceType
from anypod.exceptions import (
    ImageDownloadError,
    YtdlpApiError,
)
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.image_downloader import ImageDownloader
from anypod.path_manager import PathManager
from anypod.sources import SourceSelector
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper

COOKIES_PATH = Path("/tmp/cookies.txt")

# --- Fixtures ---


@pytest.fixture
def path_manager(tmp_path_factory: pytest.TempPathFactory) -> PathManager:
    """Provide a PathManager rooted at a temporary directory."""
    base_dir = tmp_path_factory.mktemp("app_data")
    return PathManager(base_dir, "http://localhost")


@pytest.fixture
def ytdlp_wrapper_mock() -> MagicMock:
    """Provide a MagicMock for YtdlpWrapper with async methods."""
    wrapper = MagicMock(spec=YtdlpWrapper)
    wrapper.download_feed_thumbnail = AsyncMock()
    return wrapper


@pytest.fixture
def ffprobe_mock() -> MagicMock:
    """Provide a MagicMock for FFProbe."""
    return MagicMock(spec=FFProbe)


@pytest.fixture
def ffmpeg_mock() -> MagicMock:
    """Provide a MagicMock for FFmpeg."""
    return MagicMock(spec=FFmpeg)


@pytest.fixture
def image_downloader(
    path_manager: PathManager,
    ytdlp_wrapper_mock: MagicMock,
    ffprobe_mock: MagicMock,
    ffmpeg_mock: MagicMock,
) -> ImageDownloader:
    """Provide an ImageDownloader instance using temp paths and mocked yt-dlp wrapper."""
    return ImageDownloader(
        path_manager,
        SourceSelector(
            YtdlpSource(ytdlp_wrapper_mock, COOKIES_PATH), no_podcast_source()
        ),
        ffprobe=ffprobe_mock,
        ffmpeg=ffmpeg_mock,
    )


# --- Tests: download_feed_image_direct ---


@pytest.mark.asyncio
async def test_download_feed_image_direct_invalid_feed_id(
    image_downloader: ImageDownloader,
) -> None:
    """Invalid feed_id mapping failure is wrapped as ImageDownloadError."""
    with pytest.raises(ImageDownloadError) as exc:
        await image_downloader.download_feed_image_direct("   ", "https://x")
    assert exc.value.feed_id == "   "
    assert exc.value.url == "https://x"


@pytest.mark.asyncio
async def test_download_feed_image_direct_http_error(
    respx_mock: respx.Router,
    image_downloader: ImageDownloader,
) -> None:
    """HTTP client errors are wrapped as ImageDownloadError."""
    url = "https://bad.example/img.jpg"
    req = httpx.Request("GET", url)
    respx_mock.get(url).mock(
        side_effect=httpx.ConnectError("network-fail", request=req)
    )

    with pytest.raises(ImageDownloadError) as exc:
        await image_downloader.download_feed_image_direct("feed", url)
    assert exc.value.feed_id == "feed"
    assert exc.value.url == url


# --- Tests: download_feed_image_from_source ---


def _feed(source_type: SourceType, source_url: str, resolved_url: str | None) -> Feed:
    return Feed(
        id="feed",
        is_enabled=True,
        source_type=source_type,
        source_url=source_url,
        resolved_url=resolved_url,
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
    )


def _feed_config(source_url: str, yt_args: list[str]) -> FeedConfig:
    return FeedConfig.model_validate(
        {"url": source_url, "schedule": "0 * * * *", "yt_args": yt_args}
    )


@pytest.mark.asyncio
async def test_download_feed_image_from_source_success(
    image_downloader: ImageDownloader,
    ytdlp_wrapper_mock: MagicMock,
) -> None:
    """Delegates to wrapper and returns its result."""
    ytdlp_wrapper_mock.download_feed_thumbnail.return_value = "jpg"

    feed_id = "feed"
    src_type = SourceType.CHANNEL
    src_url = "https://www.youtube.com/@channel/videos"
    resolved_url = "https://www.youtube.com/@channel/videos"
    yt_args: list[str] = ["--format", "worst"]

    res = await image_downloader.download_feed_image_from_source(
        _feed(src_type, src_url, resolved_url), _feed_config(src_url, yt_args)
    )

    assert res == "jpg"
    ytdlp_wrapper_mock.download_feed_thumbnail.assert_awaited_once_with(
        feed_id=feed_id,
        source_type=src_type,
        source_url=src_url,
        resolved_url=resolved_url,
        user_yt_cli_args=yt_args,
        cookies_path=COOKIES_PATH,
    )


@pytest.mark.asyncio
async def test_download_feed_image_from_source_returns_none(
    image_downloader: ImageDownloader,
    ytdlp_wrapper_mock: MagicMock,
) -> None:
    """Propagates None returned by underlying wrapper."""
    ytdlp_wrapper_mock.download_feed_thumbnail.return_value = None

    res = await image_downloader.download_feed_image_from_source(
        _feed(SourceType.PLAYLIST, "https://yt/playlist", None),
        _feed_config("https://yt/playlist", []),
    )
    assert res is None


@pytest.mark.asyncio
async def test_download_feed_image_from_source_wraps_error(
    image_downloader: ImageDownloader,
    ytdlp_wrapper_mock: MagicMock,
) -> None:
    """YtdlpApiError is wrapped into ImageDownloadError with context."""
    ytdlp_wrapper_mock.download_feed_thumbnail.side_effect = YtdlpApiError(
        "fail", feed_id="feed", url="https://yt"
    )

    with pytest.raises(ImageDownloadError) as exc:
        await image_downloader.download_feed_image_from_source(
            _feed(SourceType.SINGLE_VIDEO, "https://yt/watch?v=abc", None),
            _feed_config("https://yt/watch?v=abc", []),
        )
    assert exc.value.feed_id == "feed"
    assert exc.value.url == "https://yt/watch?v=abc"
