"""Unit tests for PatreonHandler and related Patreon-specific functionality."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from anypod.db.types import SourceType
from anypod.ffprobe import FFProbe
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore, YtdlpInfo, YtdlpRunResult
from anypod.ytdlp_wrapper.handlers import (
    PatreonHandler,
    YtdlpPatreonDataError,
    YtdlpPatreonPostFilteredOutError,
)

FEED_ID = "patreon_feed"
PATREON_SNAPSHOT = Path(__file__).parent / "snapshots" / "patreon_lemonade_stand.jsonl"


# --- Fixtures ---


@pytest.fixture
def ffprobe_mock() -> MagicMock:
    """Provide a MagicMock for FFProbe."""
    return MagicMock(spec=FFProbe)


@pytest.fixture
def patreon_handler(ffprobe_mock: MagicMock) -> PatreonHandler:
    """Provide a PatreonHandler with injected FFProbe mock."""
    return PatreonHandler(ffprobe=ffprobe_mock)


@pytest.fixture
def base_args() -> YtdlpArgs:
    """Provide a basic YtdlpArgs instance for tests."""
    return YtdlpArgs().quiet().no_warnings()


@pytest.fixture
def minimal_entry_data() -> dict[str, Any]:
    """Provide minimal entry data for tests."""
    return {
        "id": "post123",
        "title": "Test Post Title",
        "timestamp": 1700000000,
        "epoch": 1700000000,
        "filesize": 2_000_000,
    }


@pytest.fixture
def valid_video_entry_data(minimal_entry_data: dict[str, Any]) -> dict[str, Any]:
    """Provide valid video entry data for tests."""
    data = minimal_entry_data.copy()
    data.update(
        {
            "ext": "mp4",
            "duration": 120,
            "webpage_url": "https://www.patreon.com/posts/post123",
            "thumbnail": "https://example.com/thumb.jpg",
            "description": "Test description",
            "channel": "Creator Channel",
            "filesize": 3_000_000,
        }
    )
    return data


# --- Feed metadata tests ---


def test_extract_feed_metadata_full(
    patreon_handler: PatreonHandler, minimal_entry_data: dict[str, Any]
):
    """Test extract_feed_metadata with all available metadata fields."""
    data = minimal_entry_data.copy()
    data.update(
        {
            "description": "Feed description",
            "thumbnail": "https://example.com/feed.jpg",
            "channel": "Creator Channel",  # should take precedence
            "uploader": "Individual Uploader",
        }
    )
    feed = patreon_handler.extract_feed_metadata(
        FEED_ID, YtdlpInfo(data), SourceType.PLAYLIST, "https://patreon.com/creator"
    )

    assert feed.id == FEED_ID
    assert feed.title == data["title"]
    assert feed.description == data["description"]
    assert feed.author == "Creator Channel"  # channel via uploader accessor
    assert feed.remote_image_url == data["thumbnail"]


def test_extract_feed_metadata_minimal(
    patreon_handler: PatreonHandler, minimal_entry_data: dict[str, Any]
):
    """Test extract_feed_metadata with minimal metadata."""
    feed = patreon_handler.extract_feed_metadata(
        FEED_ID,
        YtdlpInfo(minimal_entry_data),
        SourceType.UNKNOWN,
        "https://patreon.com/x",
    )
    assert feed.id == FEED_ID
    assert feed.source_type == SourceType.UNKNOWN
    assert feed.title == minimal_entry_data["title"]
    assert feed.author is None
    assert feed.description is None
    assert feed.remote_image_url is None


# --- Download metadata tests ---


@pytest.mark.asyncio
async def test_extract_download_metadata_success_with_duration(
    patreon_handler: PatreonHandler,
    ffprobe_mock: MagicMock,
    valid_video_entry_data: dict[str, Any],
):
    """Test extract_download_metadata with duration."""
    download = await patreon_handler.extract_download_metadata(
        FEED_ID, YtdlpInfo(valid_video_entry_data)
    )
    assert download.id == valid_video_entry_data["id"]
    assert download.duration == valid_video_entry_data["duration"]
    ffprobe_mock.get_duration_seconds_from_url.assert_not_called()
    assert download.source_url == valid_video_entry_data["webpage_url"]
    assert download.uploader == "Creator Channel"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("download_id", "expected_uploader"),
    [
        # A single-attachment post, listed from the campaign.
        ("176338089", "Lemonade Stand"),
        # A multi-attachment post is its own playlist; the campaign is not given.
        ("176337435", None),
    ],
)
async def test_extract_download_metadata_uploader_is_campaign_not_poster(
    patreon_handler: PatreonHandler,
    ffprobe_mock: MagicMock,
    download_id: str,
    expected_uploader: str | None,
) -> None:
    """A post's uploader is its campaign's name from the listing, never the person who posted it."""
    snapshot = Path(__file__).parent / "snapshots" / "patreon_newest.jsonl"
    entries = [json.loads(line) for line in snapshot.read_text().splitlines()]
    entry = next(e for e in entries if e["id"] == download_id)
    ffprobe_mock.get_duration_seconds_from_url = AsyncMock(return_value=60)

    download = await patreon_handler.extract_download_metadata(
        FEED_ID, YtdlpInfo(entry)
    )

    assert entry["uploader"] == "Abderraheem Abdellaoui"
    assert download.uploader == expected_uploader


@pytest.mark.asyncio
async def test_extract_download_metadata_uses_placeholder_when_filesize_missing(
    patreon_handler: PatreonHandler,
    valid_video_entry_data: dict[str, Any],
) -> None:
    """Missing filesize metadata should fall back to placeholder size."""
    valid_video_entry_data.pop("filesize")
    download_info = YtdlpInfo(valid_video_entry_data)

    download = await patreon_handler.extract_download_metadata(FEED_ID, download_info)

    assert download.filesize == 1


@pytest.mark.asyncio
async def test_extract_download_metadata_uses_placeholder_when_filesize_zero(
    patreon_handler: PatreonHandler,
    valid_video_entry_data: dict[str, Any],
) -> None:
    """Zero filesize should be treated as missing and fall back to placeholder."""
    valid_video_entry_data["filesize"] = 0
    download_info = YtdlpInfo(valid_video_entry_data)

    download = await patreon_handler.extract_download_metadata(FEED_ID, download_info)

    assert download.filesize == 1


@pytest.mark.asyncio
async def test_extract_download_metadata_probes_duration_when_missing(
    patreon_handler: PatreonHandler,
    ffprobe_mock: MagicMock,
    minimal_entry_data: dict[str, Any],
):
    """Test extract_download_metadata with duration missing."""
    data = minimal_entry_data.copy()
    data.update(
        {
            "ext": "mp4",
            "duration": 0,
            # preferred candidate comes from requested_downloads
            "requested_downloads": [
                {"url": "https://mux.com/video.mp4"},
            ],
            "filesize": 3_100_000,
        }
    )
    ffprobe_mock.get_duration_seconds_from_url = AsyncMock(return_value=234)

    download = await patreon_handler.extract_download_metadata(FEED_ID, YtdlpInfo(data))

    assert download.duration == 234
    ffprobe_mock.get_duration_seconds_from_url.assert_awaited_once()
    args, kwargs = ffprobe_mock.get_duration_seconds_from_url.await_args
    assert args[0] == "https://mux.com/video.mp4"
    assert kwargs["headers"]["Referer"] == "https://www.patreon.com"


@pytest.mark.asyncio
async def test_extract_download_metadata_filtered_when_ext_missing(
    patreon_handler: PatreonHandler,
    minimal_entry_data: dict[str, Any],
):
    """Test extract_download_metadata with ext missing."""
    with pytest.raises(YtdlpPatreonPostFilteredOutError):
        await patreon_handler.extract_download_metadata(
            FEED_ID, YtdlpInfo(minimal_entry_data)
        )


@pytest.mark.asyncio
async def test_extract_download_metadata_error_when_timestamp_missing(
    patreon_handler: PatreonHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Test extract_download_metadata with timestamp missing."""
    data = valid_video_entry_data.copy()
    data.pop("timestamp")
    with pytest.raises(YtdlpPatreonDataError) as e:
        await patreon_handler.extract_download_metadata(FEED_ID, YtdlpInfo(data))
    assert e.value.feed_id == FEED_ID
    assert e.value.download_id == data["id"]


@pytest.mark.asyncio
async def test_extract_download_metadata_error_when_mime_unknown(
    patreon_handler: PatreonHandler,
    valid_video_entry_data: dict[str, Any],
):
    """Test extract_download_metadata with mime unknown."""
    data = valid_video_entry_data.copy()
    data["ext"] = "totallyfakeext"
    with pytest.raises(YtdlpPatreonDataError) as e:
        await patreon_handler.extract_download_metadata(FEED_ID, YtdlpInfo(data))
    assert e.value.feed_id == FEED_ID
    assert e.value.download_id == data["id"]


# --- Determine fetch strategy tests ---


@pytest.mark.asyncio
@patch.object(YtdlpCore, "extract_playlist_info", new_callable=AsyncMock)
async def test_determine_fetch_strategy_playlist(
    mock_extract_playlist_info: AsyncMock,
    patreon_handler: PatreonHandler,
    base_args: YtdlpArgs,
):
    """Test determine_fetch_strategy with playlist."""
    initial_url = "https://patreon.com/creator"
    mock_extract_playlist_info.return_value = YtdlpRunResult(
        YtdlpInfo(
            {
                "extractor": "patreon:campaign",
                "_type": "playlist",
                "webpage_url": initial_url,
                "id": "123",
                "epoch": 1700000000,
                "title": "Creator",
            }
        ),
        None,
    )
    fetch_url, st = await patreon_handler.determine_fetch_strategy(
        FEED_ID, initial_url, base_args
    )
    assert fetch_url == initial_url
    assert st == SourceType.PLAYLIST


@pytest.mark.asyncio
@patch.object(YtdlpCore, "extract_playlist_info", new_callable=AsyncMock)
async def test_determine_fetch_strategy_single(
    mock_extract_playlist_info: AsyncMock,
    patreon_handler: PatreonHandler,
    base_args: YtdlpArgs,
):
    """Test determine_fetch_strategy with single video."""
    initial_url = "https://patreon.com/posts/123"
    mock_extract_playlist_info.return_value = YtdlpRunResult(
        YtdlpInfo(
            {
                "extractor": "patreon",
                "_type": "video",
                "webpage_url": initial_url,
                "id": "123",
                "epoch": 1700000000,
                "title": "Post",
            }
        ),
        None,
    )
    fetch_url, st = await patreon_handler.determine_fetch_strategy(
        FEED_ID, initial_url, base_args
    )
    assert fetch_url == initial_url
    assert st == SourceType.SINGLE_VIDEO


# --- Attachment filtering & prefer_audio tests ---


def test_prepare_downloads_info_args_passes_user_match_filters_unchanged(
    patreon_handler: PatreonHandler,
) -> None:
    """A feed's --match-filters reach yt-dlp alone, so yt-dlp cannot OR them wider."""
    user_args = ["--match-filters", "vcodec & vcodec != 'none'"]

    cmd = patreon_handler.prepare_downloads_info_args(YtdlpArgs(user_args)).to_list()

    filters = [cmd[i + 1] for i, arg in enumerate(cmd) if arg == "--match-filters"]
    assert filters == ["vcodec & vcodec != 'none'"]


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_select_post_entries_one_per_post_from_real_creator_dump(
    mock_create_subprocess_exec: AsyncMock,
    tmp_path: Path,
) -> None:
    """A real creator dump, including posts we cannot access, yields one entry per post.

    Video posts carry an m4a attachment that yt-dlp ids ``<post id>-1``; it must
    collapse into its post instead of becoming a second episode. A poster-frame
    image is appended to check images are never chosen.
    """
    proc = MagicMock()
    proc.returncode = 1
    poster_frame = json.dumps(
        {
            "id": "176337435-2",
            "ext": "jpg",
            "vcodec": "none",
            "webpage_url": "https://www.patreon.com/LemonadeStand/posts/we-cant-have-ep-176337435",
        }
    ).encode()
    proc.communicate = AsyncMock(
        return_value=(
            PATREON_SNAPSHOT.read_bytes() + poster_frame,
            PATREON_SNAPSHOT.with_suffix(".stderr").read_bytes(),
        )
    )
    proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = proc
    result = await YtdlpCore.extract_downloads_info(
        YtdlpArgs(), "https://patreon.com/LemonadeStand"
    )
    entries = result.payload.entries

    default = PatreonHandler.select_post_entries(entries)
    audio = PatreonHandler.select_post_entries(entries, prefer_audio=True)

    assert len(entries) == 188
    assert len(default) == 172
    assert not [i for i in default if "-" in i.required("id", str)]
    ep84_video = next(
        i for i in default if i.required("id", str).startswith("176337435")
    )
    assert ep84_video.required("id", str) == "176337435"
    assert ep84_video.required("ext", str) == "mp4"
    assert ep84_video.required("playlist_index", int) == 2
    ep84_audio = next(i for i in audio if i.required("id", str).startswith("176337435"))
    assert ep84_audio.required("id", str) == "176337435-1"
    assert ep84_audio.required("ext", str) == "m4a"


def test_select_post_entries_groups_embed_with_native_attachment() -> None:
    """An embedded video keeps the embed site's URL but still shares a post with its audio."""
    post_url = "https://www.patreon.com/creator/posts/episode-12345"
    embed = YtdlpInfo(
        {
            "id": "987654",
            "ext": "mp4",
            "vcodec": "avc1",
            "webpage_url": "https://vimeo.com/987654",
            "playlist_webpage_url": post_url,
        }
    )
    attachment = YtdlpInfo(
        {
            "id": "12345-1",
            "ext": "m4a",
            "webpage_url": post_url,
            "playlist_webpage_url": post_url,
        }
    )

    selected = PatreonHandler.select_post_entries([attachment, embed])

    assert [i.required("id", str) for i in selected] == ["987654"]
