# pyright: reportPrivateUsage=false

"""Tests for the YoutubeHandler and related YouTube-specific functionality."""

from datetime import UTC, datetime
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from anypod.db.types import Download, DownloadStatus, SourceType
from anypod.exceptions import (
    YtdlpApiError,
    YtdlpDataError,
    YtdlpDownloadFilteredOutError,
)
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore, YtdlpRunResult
from anypod.ytdlp_wrapper.handlers.youtube_handler import (
    YoutubeEntry,
    YoutubeHandler,
    YtdlpInfo,
)

# --- Fixtures ---


@pytest.fixture
def youtube_handler() -> YoutubeHandler:
    """Provides a YoutubeHandler instance for the tests."""
    return YoutubeHandler()


@pytest.fixture
def base_args() -> YtdlpArgs:
    """Provides a basic YtdlpArgs instance for tests."""
    return YtdlpArgs().quiet().no_warnings()


@pytest.fixture
def valid_video_entry_data() -> dict[str, Any]:
    """Provides a minimal valid YouTube video entry dict for tests."""
    return {
        "id": "video123",
        "title": "Test Video Title",
        "timestamp": 1678886400,  # 2023-03-15T12:00:00Z
        "ext": "mp4",
        "duration": 120,
        "webpage_url": "https://www.youtube.com/watch?v=video123",
        "thumbnail": "https://example.com/thumb.jpg",
        "description": "This is a test video description",
        "epoch": 1678886400,  # yt-dlp request timestamp
        "filesize": 1_234_567,
    }


@pytest.fixture
def valid_video_entry(valid_video_entry_data: dict[str, Any]) -> YoutubeEntry:
    """Provides a YoutubeEntry instance with valid data for tests."""
    return YoutubeEntry(YtdlpInfo(valid_video_entry_data.copy()), FEED_ID)


FEED_ID = "test_feed"

# --- Tests for YoutubeHandler.extract_feed_metadata ---


def test_extract_feed_metadata_with_full_metadata(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Tests extract_feed_metadata with all available metadata fields."""
    feed_id = "test_full_metadata_feed"
    valid_video_entry_data.update(
        {
            "title": "Test Feed Title",
            "description": "Test feed description content",
            "channel": "Test Channel Name",
            "uploader": "Test Uploader Name",
            "thumbnail": "https://example.com/feed_thumbnail.jpg",
        }
    )
    ytdlp_info = YtdlpInfo(valid_video_entry_data)
    ref_type = SourceType.CHANNEL

    extracted_feed = youtube_handler.extract_feed_metadata(
        feed_id, ytdlp_info, ref_type, "https://example.com/source"
    )

    assert extracted_feed.id == feed_id
    assert extracted_feed.is_enabled is True
    assert extracted_feed.source_type == SourceType.CHANNEL
    assert extracted_feed.title == "Test Feed Title"
    assert extracted_feed.description == "Test feed description content"
    assert extracted_feed.author == "Test Uploader Name"  # uploader takes precedence
    assert extracted_feed.remote_image_url == "https://example.com/feed_thumbnail.jpg"
    assert extracted_feed.subtitle is None  # Not available from yt-dlp
    assert extracted_feed.language is None  # Not available from yt-dlp


def test_extract_feed_metadata_author_fallback(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Tests that channel is used as fallback when uploader is not available."""
    feed_id = "test_author_fallback_feed"
    valid_video_entry_data["channel"] = "Fallback Channel Name"
    # Ensure uploader is not present
    valid_video_entry_data.pop("uploader", None)
    ytdlp_info = YtdlpInfo(valid_video_entry_data)
    ref_type = SourceType.SINGLE_VIDEO

    extracted_feed = youtube_handler.extract_feed_metadata(
        feed_id, ytdlp_info, ref_type, "https://example.com/source"
    )

    assert extracted_feed.author == "Fallback Channel Name"


def test_extract_feed_metadata_minimal_data(
    youtube_handler: YoutubeHandler,
):
    """Tests extract_feed_metadata with minimal required data only."""
    feed_id = "test_minimal_feed"
    minimal_data = {
        "id": "minimal_video_id",
        "title": "Minimal Video Title",
        "epoch": 1678886400,  # yt-dlp request timestamp
    }
    ytdlp_info = YtdlpInfo(minimal_data)
    ref_type = SourceType.UNKNOWN

    extracted_feed = youtube_handler.extract_feed_metadata(
        feed_id, ytdlp_info, ref_type, "https://example.com/source"
    )

    assert extracted_feed.id == feed_id
    assert extracted_feed.is_enabled is True
    assert extracted_feed.source_type == SourceType.UNKNOWN
    assert extracted_feed.title == "Minimal Video Title"
    assert extracted_feed.subtitle is None
    assert extracted_feed.description is None
    assert extracted_feed.language is None
    assert extracted_feed.author is None
    assert extracted_feed.remote_image_url is None


# --- Tests for YoutubeHandler.extract_download_metadata (formerly _parse_single_video_entry) ---


@pytest.mark.asyncio
async def test_parse_single_video_entry_success_basic(
    youtube_handler: YoutubeHandler, valid_video_entry_data: dict[str, Any]
):
    """Tests successful parsing of a basic, valid video entry."""
    ytdlp_info = YtdlpInfo(valid_video_entry_data)
    download = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert isinstance(download, Download)
    assert download.id == valid_video_entry_data["id"]
    assert download.title == valid_video_entry_data["title"]
    assert download.published == datetime.fromtimestamp(
        valid_video_entry_data["timestamp"], UTC
    )
    assert download.ext == valid_video_entry_data["ext"]
    assert download.duration == valid_video_entry_data["duration"]
    assert download.source_url == valid_video_entry_data["webpage_url"]
    assert download.status == DownloadStatus.QUEUED
    assert download.remote_thumbnail_url == valid_video_entry_data["thumbnail"]
    assert download.description == valid_video_entry_data["description"]
    assert download.mime_type == "video/mp4"  # Based on ext="mp4"
    assert download.filesize == valid_video_entry_data["filesize"]
    assert download.feed_id == FEED_ID


@pytest.mark.parametrize("filesize", [{}, {"filesize": 0}])
@pytest.mark.asyncio
async def test_parse_single_video_entry_uses_placeholder_without_a_filesize(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
    filesize: dict[str, int],
) -> None:
    """A missing or zero filesize falls back to the placeholder size."""
    del valid_video_entry_data["filesize"]
    ytdlp_info = YtdlpInfo(valid_video_entry_data | filesize)

    download = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert download.filesize == 1


@pytest.mark.parametrize(
    "ext, expected_mime",
    [
        ("mp3", "audio/mpeg"),
        ("m4a", "audio/mp4"),
        ("mp4", "video/mp4"),
        ("webm", "video/webm"),
        ("mkv", "video/x-matroska"),
        ("flac", "audio/flac"),
    ],
)
@pytest.mark.asyncio
async def test_parse_single_video_entry_mime_type_mapping(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
    ext: str,
    expected_mime: str,
):
    """Tests that MIME type is correctly determined from file extension."""
    valid_video_entry_data["ext"] = ext
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    download = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert download.mime_type == expected_mime


@pytest.mark.asyncio
async def test_parse_single_video_entry_mime_type_unknown_type(
    youtube_handler: YoutubeHandler, valid_video_entry_data: dict[str, Any]
):
    """Tests error for unknown extensions."""
    valid_video_entry_data["ext"] = "totallyfakeext"
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDataError) as exc_info:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert exc_info.value.feed_id == FEED_ID
    assert exc_info.value.download_id == valid_video_entry_data["id"]

    assert valid_video_entry_data["ext"] in str(exc_info.value)


@pytest.mark.parametrize(
    ("field", "value", "published"),
    [
        ("upload_date", "20230315", datetime(2023, 3, 15, tzinfo=UTC)),
        ("release_timestamp", 1678881600, datetime(2023, 3, 15, 12, tzinfo=UTC)),
    ],
)
@pytest.mark.asyncio
async def test_parse_single_video_entry_published_without_timestamp(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
    field: str,
    value: Any,
    published: datetime,
):
    """Without a timestamp, the upload date or release timestamp dates the entry."""
    del valid_video_entry_data["timestamp"]
    valid_video_entry_data[field] = value
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    download = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert download.published == published


@pytest.mark.asyncio
async def test_parse_single_video_entry_live_upcoming_video(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Tests parsing for a live/upcoming video."""
    valid_video_entry_data["is_live"] = True
    valid_video_entry_data["live_status"] = "is_upcoming"
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    download = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    assert download.status == DownloadStatus.UPCOMING
    assert download.ext == "live"
    assert download.duration == 0
    assert download.mime_type == "application/octet-stream"  # Special case for live
    assert download.filesize == valid_video_entry_data["filesize"]


@pytest.mark.asyncio
async def test_parse_single_video_entry_source_url_priority(
    youtube_handler: YoutubeHandler, valid_video_entry_data: dict[str, Any]
):
    """Tests the priority for source_url: webpage_url > original_url > default."""
    entry_base_data = valid_video_entry_data.copy()
    del entry_base_data["webpage_url"]
    entry_base_data["id"] = valid_video_entry_data.get("id")

    # Case 1: webpage_url present
    entry1_data = {**entry_base_data, "webpage_url": "https://webpage.url"}
    ytdlp_info1 = YtdlpInfo(entry1_data)
    download1 = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info1)
    assert download1.source_url == "https://webpage.url"

    # Case 2: original_url present, webpage_url missing
    entry2_data = {**entry_base_data, "original_url": "https://original.url"}
    ytdlp_info2 = YtdlpInfo(entry2_data)
    download2 = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info2)
    assert download2.source_url == "https://original.url"

    # Case 3: Both missing, defaults to youtube watch URL
    entry3_data = entry_base_data.copy()
    ytdlp_info3 = YtdlpInfo(entry3_data)
    download3 = await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info3)
    assert (
        download3.source_url == f"https://www.youtube.com/watch?v={entry3_data['id']}"
    )


def test_parse_single_video_entry_error_missing_id(
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDataError when video ID is missing during YoutubeEntry creation."""
    data_no_id = valid_video_entry_data.copy()
    del data_no_id["id"]
    with pytest.raises(YtdlpDataError) as e:
        YoutubeEntry(YtdlpInfo(data_no_id), FEED_ID)
    assert e.value.feed_id == FEED_ID
    assert e.value.download_id == "<missing_id>"


@pytest.mark.asyncio
async def test_parse_single_video_entry_error_video_filtered_out(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDownloadFilteredOutError when video is filtered out (no ext/url/format_id)."""
    del valid_video_entry_data["ext"]
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDownloadFilteredOutError) as e:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)
    assert e.value.feed_id == FEED_ID
    assert e.value.download_id == valid_video_entry_data["id"]


@pytest.mark.parametrize(
    "bad_title",
    [None, "[Deleted video]", "[Private video]"],
)
@pytest.mark.asyncio
async def test_parse_single_video_entry_error_invalid_title(
    youtube_handler: YoutubeHandler,
    bad_title: str | None,
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDataError for missing or invalid titles."""
    entry_id = valid_video_entry_data["id"]
    valid_video_entry_data["title"] = bad_title
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDataError) as e:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)

    if bad_title is None:
        assert "Failed to parse YouTube entry." in str(e.value)
    else:
        assert "Video unavailable or deleted" in str(e.value)
    assert e.value.download_id == entry_id


@pytest.mark.asyncio
async def test_parse_single_video_entry_error_missing_all_dts(
    youtube_handler: YoutubeHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDataError when all date/timestamp fields are missing."""
    del valid_video_entry_data["timestamp"]
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDataError) as e:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)
    assert "Missing published datetime" in str(e.value)


@pytest.mark.parametrize(
    "key, bad_value, expected_msg_part",
    [
        ("timestamp", "not-a-number", "Failed to parse YouTube entry."),
        ("upload_date", "20231301", "Invalid upload date"),
        ("upload_date", "not-a-date", "Invalid upload date"),
        ("release_timestamp", "not-a-number", "Failed to parse YouTube entry."),
    ],
)
@pytest.mark.asyncio
async def test_parse_single_video_entry_error_invalid_date_formats_for_dts(
    youtube_handler: YoutubeHandler,
    key: str,
    bad_value: Any,
    expected_msg_part: str,
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDataError for various invalid date/timestamp formats."""
    del valid_video_entry_data["timestamp"]
    valid_video_entry_data[key] = bad_value
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDataError) as e:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)
    assert expected_msg_part in str(e.value)
    assert e.value.download_id == valid_video_entry_data["id"]


@pytest.mark.parametrize(
    "bad_duration, expected_msg_part",
    [
        ("not-a-float", "Unparsable duration"),
        (None, "Missing duration"),
        (True, "Duration had unexpected type"),
        ({"value": 60}, "Missing duration"),
    ],
)
@pytest.mark.asyncio
async def test_parse_single_video_entry_error_invalid_duration(
    youtube_handler: YoutubeHandler,
    bad_duration: Any,
    expected_msg_part: str,
    valid_video_entry_data: dict[str, Any],
):
    """Tests YtdlpDataError for invalid or unparsable duration values."""
    valid_video_entry_data["duration"] = bad_duration
    ytdlp_info = YtdlpInfo(valid_video_entry_data)

    with pytest.raises(YtdlpDataError) as e:
        await youtube_handler.extract_download_metadata(FEED_ID, ytdlp_info)
    assert expected_msg_part in str(e.value)


# --- Tests for YoutubeHandler.determine_fetch_strategy ---


def _tab(url: str) -> dict[str, Any]:
    """A channel tab as yt-dlp lists it among a channel's entries."""
    return {"_type": "playlist", "id": url, "webpage_url": url}


_CHANNEL = "https://www.youtube.com/@channel"
_PLAYLIST = "https://www.youtube.com/playlist?list=PL123"
_VIDEO = "https://www.youtube.com/watch?v=video123"


@pytest.mark.parametrize(
    ("extractor", "webpage_url", "entries", "expected"),
    [
        ("youtube", _VIDEO, None, (_VIDEO, SourceType.SINGLE_VIDEO)),
        (
            "youtube:tab",
            _CHANNEL,
            [_tab(f"{_CHANNEL}/{tab}") for tab in ("shorts", "videos", "playlists")],
            (f"{_CHANNEL}/videos", SourceType.CHANNEL),
        ),
        (
            "youtube:tab",
            f"{_CHANNEL}/featured",
            [_tab(f"{_CHANNEL}/shorts")],
            (f"{_CHANNEL}/featured", SourceType.CHANNEL),
        ),
        ("youtube:tab", _CHANNEL, [], (_CHANNEL, SourceType.CHANNEL)),
        (
            "youtube:tab",
            f"{_CHANNEL}/videos",
            [],
            (f"{_CHANNEL}/videos", SourceType.PLAYLIST),
        ),
        ("youtube:tab", _PLAYLIST, [{"id": "v1"}], (_PLAYLIST, SourceType.PLAYLIST)),
        (
            "someother:extractor",
            "https://other.site/1",
            None,
            ("https://other.site/1", SourceType.UNKNOWN),
        ),
    ],
    ids=[
        "single_video",
        "channel_videos_tab",
        "channel_without_videos_tab",
        "empty_channel",
        "empty_channel_tab",
        "playlist",
        "unknown_extractor",
    ],
)
@pytest.mark.asyncio
@patch.object(YtdlpCore, "extract_playlist_info")
async def test_determine_fetch_strategy(
    mock_extract_playlist_info: AsyncMock,
    youtube_handler: YoutubeHandler,
    base_args: YtdlpArgs,
    extractor: str,
    webpage_url: str,
    entries: list[dict[str, Any]] | None,
    expected: tuple[str, SourceType],
):
    """The resolved URL and source type follow from what yt-dlp discovered."""
    info: dict[str, Any] = {
        "id": "x",
        "extractor": extractor,
        "webpage_url": webpage_url,
    }
    if entries is not None:
        info |= {"_type": "playlist", "entries": entries}
    mock_extract_playlist_info.return_value = YtdlpRunResult(YtdlpInfo(info), None)

    result = await youtube_handler.determine_fetch_strategy(
        FEED_ID, "https://www.youtube.com/asked", base_args
    )

    assert result == expected


@pytest.mark.asyncio
@patch("anypod.ytdlp_wrapper.handlers.youtube_handler.YtdlpCore.extract_playlist_info")
async def test_determine_fetch_strategy_playlists_tab_error(
    mock_extract_playlist_info: AsyncMock,
    youtube_handler: YoutubeHandler,
    base_args: YtdlpArgs,
):
    """Tests that a 'playlists' tab URL raises YtdlpDataError."""
    initial_url = "https://www.youtube.com/@channelhandle/playlists"
    mock_extract_playlist_info.return_value = YtdlpRunResult(
        YtdlpInfo(
            {
                "extractor": "youtube:tab",
                "webpage_url": initial_url,
                "id": "playlists_page_id",
            }
        ),
        None,
    )
    with pytest.raises(YtdlpDataError):
        await youtube_handler.determine_fetch_strategy(FEED_ID, initial_url, base_args)


@pytest.mark.asyncio
@patch.object(YtdlpCore, "extract_playlist_info")
async def test_determine_fetch_strategy_discovery_fails(
    mock_extract_playlist_info: AsyncMock,
    youtube_handler: YoutubeHandler,
    base_args: YtdlpArgs,
):
    """Tests that yt-dlp discovery failures propagate as API errors."""
    initial_url = "https://www.youtube.com/some_unresolvable_url"
    mock_extract_playlist_info.side_effect = YtdlpApiError(
        message="yt-dlp discovery failed",
        url=initial_url,
    )

    with pytest.raises(YtdlpApiError):
        await youtube_handler.determine_fetch_strategy(FEED_ID, initial_url, base_args)


# --- Tests for thumbnail URL query parameter preservation ---


def test_thumbnail_property_preserves_query_parameters(youtube_handler: YoutubeHandler):
    """Test that the thumbnail property preserves query parameters in URLs."""
    thumbnail_url_with_params = (
        "https://i.ytimg.com/vi/VIDEO_ID/maxresdefault.jpg?sqp=CAE&rs=AOn4CLA"
    )

    # Mock video entry data with thumbnail URL containing query parameters
    video_data = {
        "id": "test_video_123",
        "title": "Test Video",
        "timestamp": 1678886400,
        "ext": "mp4",
        "duration": 120,
        "webpage_url": "https://www.youtube.com/watch?v=test_video_123",
        "thumbnail": thumbnail_url_with_params,
        "epoch": 1678886400,
    }

    video_entry = YoutubeEntry(YtdlpInfo(video_data), "test_feed")
    result_thumbnail = video_entry.thumbnail

    # Query parameters should be preserved
    assert result_thumbnail == thumbnail_url_with_params


# --- Real yt-dlp snapshot tests ---


@pytest.mark.parametrize(
    ("download_id", "source_url", "published", "duration", "uploader"),
    [
        (
            "fa4l_jhT_zE",
            "https://www.youtube.com/watch?v=fa4l_jhT_zE",
            datetime(2026, 11, 25, 20, 30, 15, tzinfo=UTC),
            5484,
            "Lemonade Stand",
        ),
        (
            "i5mxp19n7m8",
            "https://www.youtube.com/watch?v=i5mxp19n7m8",
            datetime(2026, 11, 28, 3, 30, 54, tzinfo=UTC),
            13221,
            "WAN Show",
        ),
    ],
)
@pytest.mark.asyncio
async def test_extract_download_metadata_from_snapshot(
    youtube_handler: YoutubeHandler,
    download_id: str,
    source_url: str,
    published: datetime,
    duration: int,
    uploader: str,
) -> None:
    """Real yt-dlp output for a regular upload and a finished livestream parses."""
    snapshot = Path(__file__).parent / "snapshots" / "youtube_videos.jsonl"
    raw = next(
        info
        for info in map(json.loads, snapshot.read_text().splitlines())
        if info["id"] == download_id
    )

    download = await youtube_handler.extract_download_metadata(FEED_ID, YtdlpInfo(raw))

    assert download.id == download_id
    assert download.source_url == source_url
    assert download.published == published
    assert download.duration == duration
    assert download.uploader == uploader
    assert download.mime_type == "video/webm"
    assert download.status == DownloadStatus.QUEUED
