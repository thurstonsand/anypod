# pyright: reportPrivateUsage=false

"""Tests for the YtdlpWrapper class and its yt-dlp integration functionality."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from anypod.db import events
from anypod.db.app_state_db import AppStateDatabase
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import YtdlpApiError
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.path_manager import PathManager
from anypod.ytdlp_wrapper import YtdlpWrapper
from anypod.ytdlp_wrapper.core import (
    SourceListing,
    YtdlpArgs,
    YtdlpCore,
    YtdlpInfo,
    YtdlpRunResult,
)
from anypod.ytdlp_wrapper.handlers import (
    HandlerSelector,
    PatreonHandler,
    YoutubeHandler,
)
from anypod.ytdlp_wrapper.types import SourceFetch

PATREON_SNAPSHOT = Path(__file__).parent / "snapshots" / "patreon_lemonade_stand.jsonl"


def _return_same_args(
    args: YtdlpArgs,
) -> YtdlpArgs:
    """Return the provided YtdlpArgs instance unchanged."""
    return args


def _mock_prepare_media_download_args(
    args: YtdlpArgs,
    _download: Download,
) -> YtdlpArgs:
    """Mock implementation of prepare_media_download_args that returns args unchanged."""
    return args


@pytest.fixture
def mock_youtube_handler() -> MagicMock:
    """Fixture to provide a mocked YoutubeHandler."""
    handler = MagicMock(spec=YoutubeHandler)
    handler.prepare_playlist_info_args.side_effect = _return_same_args
    handler.prepare_thumbnail_args.side_effect = _return_same_args
    handler.prepare_downloads_info_args.side_effect = _return_same_args
    handler.prepare_media_download_args.side_effect = _mock_prepare_media_download_args
    return handler


@pytest.fixture
def app_state_db_mock() -> MagicMock:
    """Provide a mocked AppStateDatabase with update gating enabled."""
    app_state_db = MagicMock(spec=AppStateDatabase)
    app_state_db.update_yt_dlp_timestamp_if_stale = AsyncMock(return_value=True)
    return app_state_db


@pytest.fixture
def paths(tmp_path_factory: pytest.TempPathFactory) -> PathManager:
    """Provide a PathManager rooted in a temp directory."""
    app_data_dir = tmp_path_factory.mktemp("app_data")
    return PathManager(app_data_dir, "http://localhost")


@pytest.fixture
def handler_selector_mock() -> MagicMock:
    """Provide a handler selector mock."""
    return MagicMock(spec=HandlerSelector)


@pytest.fixture
def ffmpeg_mock() -> MagicMock:
    """Provide a mocked FFmpeg instance."""
    return MagicMock(spec=FFmpeg)


@pytest.fixture
def ffprobe_mock() -> MagicMock:
    """Provide a mocked FFProbe instance."""
    mock = MagicMock(spec=FFProbe)
    mock.get_duration_seconds_from_file = AsyncMock(return_value=321)
    return mock


@pytest.fixture
def ytdlp_wrapper_with_provider(
    paths: PathManager,
    app_state_db_mock: MagicMock,
    mock_youtube_handler: MagicMock,
    handler_selector_mock: MagicMock,
    ffmpeg_mock: MagicMock,
    ffprobe_mock: MagicMock,
) -> YtdlpWrapper:
    """YtdlpWrapper configured with a provider URL and mocked handler."""
    provider_url = "http://bgutil-provider:4416"
    handler_selector_mock.select.return_value = mock_youtube_handler
    wrapper = YtdlpWrapper(
        paths,
        provider_url,
        app_state_db=app_state_db_mock,
        yt_channel="stable",
        yt_update_freq=timedelta(hours=12),
        ffmpeg=ffmpeg_mock,
        ffprobe=ffprobe_mock,
        handler_selector=handler_selector_mock,
    )
    return wrapper


@pytest.fixture
def ytdlp_wrapper(
    paths: PathManager,
    app_state_db_mock: MagicMock,
    mock_youtube_handler: MagicMock,
    handler_selector_mock: MagicMock,
    ffmpeg_mock: MagicMock,
    ffprobe_mock: MagicMock,
) -> YtdlpWrapper:
    """YtdlpWrapper with a mocked YoutubeHandler and shared paths/app state."""
    handler_selector_mock.select.return_value = mock_youtube_handler
    wrapper = YtdlpWrapper(
        paths,
        None,
        app_state_db=app_state_db_mock,
        yt_channel="stable",
        yt_update_freq=timedelta(hours=12),
        ffmpeg=ffmpeg_mock,
        ffprobe=ffprobe_mock,
        handler_selector=handler_selector_mock,
    )
    return wrapper


# --- Tests for POT provider extractor args injection ---


@patch.object(YtdlpCore, "extract_playlist_info")
@pytest.mark.asyncio
async def test_extractor_args_default_none_sets_fetch_pot_never(
    mock_extract_playlist_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
):
    """Verify default behavior injects fetch_pot=never when URL is not set."""
    mock_youtube_handler.extract_feed_metadata = MagicMock(return_value=MagicMock())

    mock_extract_playlist_info.return_value = YtdlpRunResult(
        payload=YtdlpInfo({"id": "x", "title": "t"}),
        logs=None,
    )

    await ytdlp_wrapper.fetch_playlist_metadata(
        feed_id="f",
        source_type=SourceType.CHANNEL,
        source_url="https://example.com",
        resolved_url="https://example.com",
        user_yt_cli_args=[],
    )

    args: YtdlpArgs = mock_extract_playlist_info.call_args[0][0]
    cmd = args.to_list()
    # Find all extractor-args values
    extractor_args_values = [
        v for i, v in enumerate(cmd) if cmd[i - 1] == "--extractor-args"
    ]
    assert len(extractor_args_values) == 1, "Expected exactly one extractor-args flag"
    assert extractor_args_values[0] == "youtube:fetch_pot=never", (
        "Expected fetch_pot=never when pot_provider_url is None"
    )


@patch.object(YtdlpCore, "extract_playlist_info")
@pytest.mark.asyncio
async def test_extractor_args_with_provider_url_sets_http_base_url(
    mock_extract_playlist_info: AsyncMock,
    ytdlp_wrapper_with_provider: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
):
    """Verify provider URL injects youtubepot-bgutilhttp base_url extractor arg."""
    provider_url = "http://bgutil-provider:4416"
    mock_youtube_handler.extract_feed_metadata = MagicMock(return_value=MagicMock())

    mock_extract_playlist_info.return_value = YtdlpRunResult(
        payload=YtdlpInfo({"id": "x", "title": "t"}),
        logs=None,
    )

    await ytdlp_wrapper_with_provider.fetch_playlist_metadata(
        feed_id="f",
        source_type=SourceType.CHANNEL,
        source_url="https://example.com",
        resolved_url="https://example.com",
        user_yt_cli_args=[],
    )

    args: YtdlpArgs = mock_extract_playlist_info.call_args[0][0]
    cmd = args.to_list()
    # Find all extractor-args values
    extractor_args_values = [
        v for i, v in enumerate(cmd) if cmd[i - 1] == "--extractor-args"
    ]
    assert len(extractor_args_values) == 1, "Expected exactly one extractor-args flag"
    assert (
        extractor_args_values[0] == f"youtubepot-bgutilhttp:base_url={provider_url}"
    ), "Expected youtubepot-bgutilhttp base_url when pot_provider_url is set"


# --- Tests for YtdlpWrapper._match_filter_since_date ---


@pytest.mark.parametrize(
    "since_date,expected_expr",
    [
        (datetime(2023, 1, 1, 12, 30, 45, tzinfo=UTC), "upload_date >= 20230101"),
        (datetime(2024, 12, 31, 23, 59, 59, tzinfo=UTC), "upload_date >= 20241231"),
        (datetime(2022, 6, 15, 0, 0, 0, tzinfo=UTC), "upload_date >= 20220615"),
    ],
)
def test_match_filter_since_date(
    ytdlp_wrapper: YtdlpWrapper,
    since_date: datetime,
    expected_expr: str,
):
    """Test date filter expression generation with various dates."""
    result = ytdlp_wrapper._match_filter_since_date(since_date)
    assert result == expected_expr


# --- Tests for YtdlpWrapper.fetch_playlist_metadata, fetch_source and fetch_new_downloads_metadata ---


@patch.object(YtdlpCore, "extract_playlist_info")
@pytest.mark.asyncio
async def test_fetch_playlist_metadata_returns_feed(
    mock_extract_playlist_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
):
    """Tests that fetch_playlist_metadata returns a Feed with proper delegation to handler methods."""
    feed_id = "test_playlist_feed"
    url = "https://www.youtube.com/@test/videos"
    yt_cli_args = ["--format", "best"]

    # Mock the playlist info call to return valid data
    mock_playlist_ytdlp_info = YtdlpInfo(
        {"id": "test_channel", "title": "Test Channel"}
    )
    mock_extract_playlist_info.return_value = YtdlpRunResult(
        payload=mock_playlist_ytdlp_info,
        logs=None,
    )

    # Create expected Feed object that the handler will return
    expected_feed = Feed(
        id=feed_id,
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url=url,
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
        title="Test Channel Title",
        author="Test Author",
    )

    # Mock handler method to return our expected feed
    mock_youtube_handler.extract_feed_metadata.return_value = expected_feed

    # Call the method under test
    result = await ytdlp_wrapper.fetch_playlist_metadata(
        feed_id=feed_id,
        source_type=SourceType.CHANNEL,
        source_url=url,
        resolved_url=url,
        user_yt_cli_args=yt_cli_args,
    )

    # Verify return type
    assert isinstance(result, Feed), (
        "fetch_playlist_metadata should return a Feed object"
    )
    assert result == expected_feed

    # Verify that the handler method was called with correct parameters
    mock_youtube_handler.extract_feed_metadata.assert_called_once_with(
        feed_id, mock_playlist_ytdlp_info, SourceType.CHANNEL, url
    )


def _youtube_entry(video_id: str, title: str, upload_date: str) -> YtdlpInfo:
    """Build a listed YouTube entry with the fields yt-dlp writes at pre_process."""
    return YtdlpInfo(
        {
            "id": video_id,
            "title": title,
            "webpage_url": f"https://www.youtube.com/watch?v={video_id}",
            "upload_date": upload_date,
            "playlist_id": "UCchannel",
        }
    )


@pytest.mark.parametrize(
    "since,breaker_rejection",
    [
        (None, Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"})),
        (
            datetime(2026, 11, 21, tzinfo=UTC),
            Rejection(RejectionRule.BEFORE_SINCE, {"since": "2026-11-21"}),
        ),
    ],
    ids=["older_than_cursor", "older_than_since"],
)
@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_sightings_name_why_each_entry_was_not_taken(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
    since: datetime | None,
    breaker_rejection: Rejection,
):
    """Every entry the listing showed becomes a sighting naming why it was not taken.

    yt-dlp extracted three entries and printed one: the feed's yt_args dropped
    the newer one, and the listing broke on one older than the cursor, which
    is blamed on ``since`` when it is older than that too. A private video
    failed extraction and is known only by its error.
    """
    url = "https://www.youtube.com/@test/videos"
    newer = _youtube_entry("newvid", "Newer", "20261125")
    taken = _youtube_entry("takenvid", "Taken", "20261124")
    breaker = _youtube_entry("oldvid", "Older", "20261120")
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(
            entries=[taken],
            observed=[newer, taken, breaker],
            errors={"privvid": "Video unavailable. This video is private"},
        ),
        logs=None,
    )
    mock_youtube_handler.extract_download_metadata.return_value = Download(
        feed_id="test_feed",
        id="takenvid",
        source_url="https://www.youtube.com/watch?v=takenvid",
        title="Taken",
        published=datetime(2026, 11, 24, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=120,
        status=DownloadStatus.QUEUED,
    )

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.CHANNEL,
        url,
        url,
        ["--match-filters", "duration > 600"],
        datetime(2026, 11, 23, tzinfo=UTC),
        since,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    assert [download.id for download in fetched.downloads] == ["takenvid"]
    assert fetched.sightings == [
        Sighting(
            download_id="newvid",
            title="Newer",
            source_url="https://www.youtube.com/watch?v=newvid",
            upload_date=date(2026, 11, 25),
            rejection=Rejection(RejectionRule.FILTER, {}),
        ),
        Sighting(
            download_id="takenvid",
            title="Taken",
            source_url="https://www.youtube.com/watch?v=takenvid",
            upload_date=date(2026, 11, 24),
            rejection=None,
        ),
        Sighting(
            download_id="oldvid",
            title="Older",
            source_url="https://www.youtube.com/watch?v=oldvid",
            upload_date=date(2026, 11, 20),
            rejection=breaker_rejection,
        ),
        Sighting(
            download_id="privvid",
            title=None,
            source_url=None,
            upload_date=None,
            rejection=Rejection(
                RejectionRule.UNAVAILABLE,
                {"error": "Video unavailable. This video is private"},
            ),
        ),
    ]


@pytest.mark.parametrize(
    "since,rejection,summary",
    [
        (
            None,
            Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"}),
            "Rejected: it has no upload date, and the sync cursor 2026-11-23 takes "
            "only entries uploaded on or after it.",
        ),
        (
            datetime(2026, 11, 23, tzinfo=UTC),
            Rejection(RejectionRule.BEFORE_SINCE, {"since": "2026-11-23"}),
            "Rejected: it has no upload date, and since 2026-11-23 takes only "
            "entries uploaded on or after it.",
        ),
        (
            datetime(2026, 11, 25, tzinfo=UTC),
            Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"}),
            "Rejected: it has no upload date, and the sync cursor 2026-11-23 takes "
            "only entries uploaded on or after it.",
        ),
        (
            datetime(2026, 11, 21, tzinfo=UTC),
            Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"}),
            "Rejected: it has no upload date, and the sync cursor 2026-11-23 takes "
            "only entries uploaded on or after it.",
        ),
    ],
    ids=["cursor", "cursor_at_since", "cursor_rewound_before_since", "since_earlier"],
)
@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_blames_the_date_filter_for_an_entry_with_no_upload_date(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    since: datetime | None,
    rejection: Rejection,
    summary: str,
):
    """yt-dlp's ``upload_date >= <cursor>`` fails for a missing date, so the date rule names it.

    The feed has no yt_args, so nothing else could have dropped the entry. The
    rule is ``before_since`` only when the cursor yt-dlp applied is since itself.
    """
    url = "https://www.youtube.com/@test/videos"
    undated = YtdlpInfo(
        {"id": "nodate", "title": "No Date", "playlist_id": "UCchannel"}
    )
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(entries=[], observed=[undated], errors={}),
        logs=None,
    )

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.CHANNEL,
        url,
        url,
        [],
        datetime(2026, 11, 23, tzinfo=UTC),
        since,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    [sighting] = fetched.sightings
    assert sighting.rejection == rejection
    assert events.rejected("test_feed", sighting, rejection, None).summary == summary


@pytest.mark.parametrize(
    "observed,errors,expected_ids",
    [
        ([], {"UCchannel": "Incomplete data received"}, []),
        ([], {"vod1": "This video is unavailable"}, ["vod1"]),
        (
            ["takenvid"],
            {
                "UUuploads": "Incomplete data received",
                "vod1": "This video is unavailable",
            },
            ["takenvid", "vod1"],
        ),
    ],
    ids=["listing_failed", "every_entry_failed", "listing_reached_entries"],
)
@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_keeps_entry_errors_and_drops_the_listings_own(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    observed: list[str],
    errors: dict[str, str],
    expected_ids: list[str],
):
    """An entry's error is kept, even when no entry succeeded; the listing's own is not.

    The listing's own error names the playlist its entries came from, or, when
    it failed before reaching any, an ID in the URL it was asked for.
    """
    url = "https://www.youtube.com/@test/videos"
    resolved_url = "https://www.youtube.com/channel/UCchannel/videos"
    entries = [
        YtdlpInfo({"id": i, "upload_date": "20261124", "playlist_id": "UUuploads"})
        for i in observed
    ]
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(entries=[], observed=entries, errors=errors),
        logs=None,
    )

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.PLAYLIST,
        url,
        resolved_url,
        [],
        None,
        None,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    assert [s.download_id for s in fetched.sightings] == expected_ids


@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_single_video_is_not_held_to_the_cursor(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """The cursor does not apply to a single video, so an old one not printed was filtered."""
    url = "https://www.youtube.com/watch?v=oldvid"
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(
            entries=[],
            observed=[_youtube_entry("oldvid", "Older", "20261120")],
            errors={},
        ),
        logs=None,
    )

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.SINGLE_VIDEO,
        url,
        url,
        [],
        datetime(2026, 11, 23, tzinfo=UTC),
        None,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    assert fetched.downloads == []
    assert fetched.sightings == [
        Sighting(
            download_id="oldvid",
            title="Older",
            source_url="https://www.youtube.com/watch?v=oldvid",
            upload_date=date(2026, 11, 20),
            rejection=Rejection(RejectionRule.FILTER, {}),
        ),
    ]


@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_single_video_error_is_the_videos_own(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """A single video that fails extraction is seen as unavailable, though its ID is in the URL."""
    url = "https://www.youtube.com/watch?v=abc12345678"
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(
            entries=[],
            observed=[],
            errors={"abc12345678": "This video is private"},
        ),
        logs=None,
    )

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.SINGLE_VIDEO,
        url,
        url,
        [],
        None,
        None,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    assert fetched.sightings == [
        Sighting(
            download_id="abc12345678",
            title=None,
            source_url=None,
            upload_date=None,
            rejection=Rejection(
                RejectionRule.UNAVAILABLE, {"error": "This video is private"}
            ),
        ),
    ]


@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_source_marks_a_posts_other_attachment_as_duplicate(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    handler_selector_mock: MagicMock,
    ffprobe_mock: MagicMock,
):
    """Of a Patreon post's audio and video attachments, the one not kept is a duplicate."""
    url = "https://www.patreon.com/LemonadeStand"
    by_id = {
        info.required("id", str): info
        for info in (
            YtdlpInfo(json.loads(line))
            for line in PATREON_SNAPSHOT.read_text().splitlines()
            if line.strip()
        )
    }
    audio = by_id["176337435-1"]
    video = by_id["176337435"]
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(
            entries=[audio, video], observed=[audio, video], errors={}
        ),
        logs=None,
    )
    handler_selector_mock.select.return_value = PatreonHandler(ffprobe=ffprobe_mock)
    ffprobe_mock.get_duration_seconds_from_url = AsyncMock(return_value=600)

    fetched = await ytdlp_wrapper.fetch_source(
        "test_feed",
        SourceType.PLAYLIST,
        url,
        url,
        [],
        None,
        None,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )

    title = "We Can\u2019t Have Nice Things | Lemonade Stand - Premium Ep. 084 [VIDEO]"
    post_url = "https://www.patreon.com/LemonadeStand/posts/we-cant-have-ep-176337435"
    assert [download.id for download in fetched.downloads] == ["176337435"]
    assert fetched.sightings == [
        Sighting(
            download_id="176337435-1",
            title=title,
            source_url=post_url,
            upload_date=date(2026, 11, 27),
            rejection=Rejection(
                RejectionRule.DUPLICATE, {"kept_download_id": "176337435"}
            ),
        ),
        Sighting(
            download_id="176337435",
            title=title,
            source_url=post_url,
            upload_date=date(2026, 11, 27),
            rejection=None,
        ),
    ]


_RSS_FEEDS = {
    "/feed.rss": (
        ("fresh", "2026-11-25T13:00:00Z"),
        ("taken", "2026-11-24T13:00:00Z"),
        ("gone", "2026-11-24T10:00:00Z"),
        ("old", "2026-11-20T13:00:00Z"),
        ("older", "2026-11-19T13:00:00Z"),
    ),
    "/all-gone.rss": (
        ("gone", "2026-11-24T10:00:00Z"),
        ("vanished", "2026-11-23T10:00:00Z"),
    ),
}
"""Each feed's items; an item whose ID starts with ``gone`` or ``vanished`` has no media."""


def _rss_date(at: str) -> str:
    return format_datetime(datetime.fromisoformat(at), usegmt=True)


class _RssSource(BaseHTTPRequestHandler):
    """Serve ``_RSS_FEEDS`` as podcast RSS, and a few bytes for each enclosure."""

    def _send(self, body: bytes, content_type: str, last_modified: str | None) -> None:
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if last_modified:
            self.send_header("Last-Modified", last_modified)
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    def do_GET(self) -> None:
        """Serve a feed or one enclosure; anything else is not found."""
        base = f"http://{self.headers['Host']}"
        dates = {guid: at for items in _RSS_FEEDS.values() for guid, at in items}
        if (feed := _RSS_FEEDS.get(self.path)) is not None:
            items = "".join(
                f"<item><title>Episode {guid}</title><guid>{guid}</guid>"
                f"<pubDate>{_rss_date(at)}</pubDate>"
                f'<enclosure url="{base}/media/{guid}.mp3" type="audio/mpeg" '
                'length="4"/></item>'
                for guid, at in feed
            )
            body = (
                '<?xml version="1.0"?><rss version="2.0"><channel><title>Demo</title>'
                f"<link>{base}/</link><description>d</description>{items}"
                "</channel></rss>"
            ).encode()
            self._send(body, "application/rss+xml", None)
            return
        guid = self.path.removeprefix("/media/").removesuffix(".mp3")
        if guid in dates and not guid.startswith(("gone", "vanished")):
            self._send(b"ID3\x00", "audio/mpeg", _rss_date(dates[guid]))
            return
        self.send_error(404)

    do_HEAD = do_GET

    def log_message(self, format: str, *args: Any) -> None:
        """Keep the test output quiet."""


@pytest.fixture
def rss_source() -> Iterator[str]:
    """Serve local podcast RSS sources and return their base URL."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RssSource)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    thread.join()
    server.server_close()


@pytest.fixture
def real_ytdlp_wrapper(
    paths: PathManager,
    app_state_db_mock: MagicMock,
    ffmpeg_mock: MagicMock,
    ffprobe_mock: MagicMock,
) -> YtdlpWrapper:
    """A YtdlpWrapper that runs the installed yt-dlp with its real source handlers."""
    return YtdlpWrapper(
        paths,
        None,
        app_state_db=app_state_db_mock,
        yt_channel="stable",
        yt_update_freq=timedelta(hours=12),
        ffmpeg=ffmpeg_mock,
        ffprobe=ffprobe_mock,
        handler_selector=HandlerSelector(ffprobe_mock),
    )


async def _fetch_rss(
    wrapper: YtdlpWrapper, url: str, yt_args: list[str], cursor: datetime | None
) -> SourceFetch:
    return await wrapper.fetch_source(
        "demo",
        SourceType.PLAYLIST,
        url,
        url,
        yt_args,
        cursor,
        None,
        None,
        None,
        None,
        None,
        prefer_audio=False,
    )


_GONE = Rejection(
    RejectionRule.UNAVAILABLE,
    {
        "error": "Unable to download webpage: HTTP Error 404: Not Found (caused by "
        "<HTTPError 404: Not Found>)"
    },
)


@pytest.mark.parametrize(
    "yt_args",
    [[], ["--trim-filenames", "9"], ["--print", 'anypod-observed {"id": "fake"}']],
    ids=["plain", "trim_filenames", "feed_print_like_a_tag"],
)
@pytest.mark.asyncio
async def test_fetch_source_from_real_yt_dlp_is_unchanged_by_a_feeds_output_options(
    rss_source: str, real_ytdlp_wrapper: YtdlpWrapper, yt_args: list[str]
):
    """A feed's yt_args cannot reach what anypod records, so the sync selects the same.

    yt-dlp expands a file path given to it as an output template, which an
    option such as ``--trim-filenames`` rewrites, so observations travel on
    stdout instead, under a tag no ``--print`` of the feed's can imitate.
    Under the cursor the listing breaks on the first entry older than it,
    which is the only older entry seen; an entry whose media is gone is known
    by its error.
    """
    fetched = await _fetch_rss(
        real_ytdlp_wrapper,
        f"{rss_source}/feed.rss",
        yt_args,
        datetime(2026, 11, 23, tzinfo=UTC),
    )

    assert [download.id for download in fetched.downloads] == ["fresh", "taken"]
    assert [(s.download_id, s.rejection) for s in fetched.sightings] == [
        ("fresh", None),
        ("taken", None),
        ("old", Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"})),
        ("gone", _GONE),
    ]


@pytest.mark.parametrize(
    "path,expected",
    [
        ("/all-gone.rss", [("gone", _GONE), ("vanished", _GONE)]),
        ("/no-such-feed.rss", []),
    ],
    ids=["every_entry_failed", "listing_failed"],
)
@pytest.mark.asyncio
async def test_fetch_source_from_real_yt_dlp_keeps_entry_errors_alone(
    rss_source: str,
    real_ytdlp_wrapper: YtdlpWrapper,
    path: str,
    expected: list[tuple[str, Rejection]],
):
    """Entries that all fail are each known by their error; a listing that fails is no entry."""
    fetched = await _fetch_rss(real_ytdlp_wrapper, f"{rss_source}{path}", [], None)

    assert fetched.downloads == []
    assert [(s.download_id, s.rejection) for s in fetched.sightings] == expected


@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_fetch_new_downloads_metadata_returns_downloads(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
):
    """Tests that fetch_new_downloads_metadata returns a list of Downloads with proper delegation to handler methods."""
    feed_id = "test_downloads_feed"
    url = "https://www.youtube.com/@test/videos"
    yt_cli_args = ["--format", "best"]

    # Mock the downloads info call to return valid data
    mock_video_info = YtdlpInfo({"id": "test123", "title": "Test Video"})
    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(
            entries=[mock_video_info],
            observed=[mock_video_info],
            errors={},
        ),
        logs=None,
    )

    # Create expected Download object that the handler will return
    expected_download = Download(
        feed_id=feed_id,
        id="test123",
        source_url="https://www.youtube.com/watch?v=test123",
        title="Test Video",
        published=datetime(2023, 1, 1, 0, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=120,
        status=DownloadStatus.QUEUED,
    )

    # Mock handler method to return our expected download
    mock_youtube_handler.extract_download_metadata.return_value = expected_download

    # Call the method under test
    result = await ytdlp_wrapper.fetch_new_downloads_metadata(
        feed_id=feed_id,
        source_type=SourceType.CHANNEL,
        source_url=url,
        resolved_url=url,
        user_yt_cli_args=yt_cli_args,
    )

    # Verify return type and values
    assert isinstance(result, list), "fetch_new_downloads_metadata should return a list"
    assert len(result) == 1
    assert result[0] == expected_download

    # Verify that the handler method was called with correct parameters
    mock_youtube_handler.extract_download_metadata.assert_called_once_with(
        feed_id, mock_video_info, None, None
    )


# --- Tests for YtdlpWrapper.download_feed_thumbnail ---


@patch.object(YtdlpCore, "download")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source_type, expected_output_method, expected_paths_method",
    [
        (SourceType.SINGLE_VIDEO, "output_thumbnail", "paths_thumbnail"),
        (SourceType.PLAYLIST, "output_pl_thumbnail", "paths_pl_thumbnail"),
        (SourceType.CHANNEL, "output_pl_thumbnail", "paths_pl_thumbnail"),
    ],
)
async def test_download_feed_thumbnail_args(
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    source_type: SourceType,
    expected_output_method: str,
    expected_paths_method: str,
):
    """Tests that download_feed_thumbnail constructs the correct YtdlpArgs."""
    feed_id = "test_feed_thumb"
    url = "http://example.com/video"
    yt_cli_args: list[str] = ["--format", "best"]

    await ytdlp_wrapper.download_feed_thumbnail(
        feed_id=feed_id,
        source_type=source_type,
        source_url=url,
        resolved_url=url,
        user_yt_cli_args=yt_cli_args,
    )

    mock_ytdlcore_download.assert_called_once()
    call_args = mock_ytdlcore_download.call_args[0]
    ytdlp_args: YtdlpArgs = call_args[0]
    cmd_list = ytdlp_args.to_list()

    # Verify common args
    assert "--skip-download" in cmd_list
    assert "--write-thumbnail" in cmd_list
    assert "--convert-thumbnails" in cmd_list
    assert "jpg" in cmd_list
    assert "--format" in cmd_list
    assert "best" in cmd_list

    # Verify source-type specific args
    try:
        output_index = cmd_list.index("--output")
        output_value = cmd_list[output_index + 1]
    except ValueError, IndexError:
        pytest.fail("--output flag not found or has no value")

    if source_type == SourceType.SINGLE_VIDEO:
        expected_template = f"thumbnail:{feed_id}.%(ext)s"
        assert output_value == expected_template
    else:
        expected_template = f"pl_thumbnail:{feed_id}.%(ext)s"
        assert output_value == expected_template


@patch.object(YtdlpCore, "download")
@patch("aiofiles.os.path.isfile")
@pytest.mark.asyncio
async def test_download_feed_thumbnail_success_return_value(
    mock_is_file: AsyncMock,
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """Tests that download_feed_thumbnail returns 'jpg' on successful download."""
    mock_is_file.return_value = True

    result = await ytdlp_wrapper.download_feed_thumbnail(
        feed_id="test_feed",
        source_type=SourceType.SINGLE_VIDEO,
        source_url="http://example.com/video",
        resolved_url=None,
        user_yt_cli_args=[],
    )

    assert result == "jpg"
    mock_ytdlcore_download.assert_called_once()
    # Checks jpg first and finds it
    assert mock_is_file.call_count == 1


@patch.object(YtdlpCore, "download")
@patch("aiofiles.os.path.isfile")
@pytest.mark.asyncio
async def test_download_feed_thumbnail_file_not_found(
    mock_is_file: AsyncMock,
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """Tests that download_feed_thumbnail returns None when file doesn't exist."""
    mock_is_file.return_value = False

    result = await ytdlp_wrapper.download_feed_thumbnail(
        feed_id="test_feed",
        source_type=SourceType.SINGLE_VIDEO,
        source_url="http://example.com/video",
        resolved_url=None,
        user_yt_cli_args=[],
    )

    assert result is None
    mock_ytdlcore_download.assert_called_once()
    # Tries jpg, png, webp (3 calls total)
    assert mock_is_file.call_count == 3


# --- Tests for YtdlpWrapper.download_media_thumbnail ---


@patch.object(YtdlpCore, "download")
@pytest.mark.asyncio
async def test_download_media_thumbnail_success(
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """Verify download_media_thumbnail calls YtdlpCore.download with correct args and returns logs."""
    feed_id = "test_feed"
    download_id = "test_download_id"
    source_url = "https://www.youtube.com/watch?v=test123"
    expected_logs = "STDOUT:\nthumbnail download complete\n"

    download = Download(
        feed_id=feed_id,
        id=download_id,
        source_url=source_url,
        title="Test Video",
        published=datetime(2023, 1, 1, 0, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=120,
        status=DownloadStatus.QUEUED,
    )

    mock_ytdlcore_download.return_value = expected_logs

    result = await ytdlp_wrapper.download_media_thumbnail(
        download=download,
        user_yt_cli_args=["--format", "best"],
    )

    assert result == expected_logs
    mock_ytdlcore_download.assert_called_once()

    call_args = mock_ytdlcore_download.call_args[0]
    ytdlp_args: YtdlpArgs = call_args[0]
    cmd_list = ytdlp_args.to_list()

    assert "--skip-download" in cmd_list
    assert "--write-thumbnail" in cmd_list
    assert "--convert-thumbnails" in cmd_list
    assert "jpg" in cmd_list
    assert call_args[1] == source_url


@patch.object(YtdlpCore, "download")
@pytest.mark.asyncio
async def test_download_media_thumbnail_failure(
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """Verify download_media_thumbnail propagates YtdlpApiError from YtdlpCore.download."""
    feed_id = "test_feed"
    download_id = "test_download_id"
    source_url = "https://www.youtube.com/watch?v=test123"

    download = Download(
        feed_id=feed_id,
        id=download_id,
        source_url=source_url,
        title="Test Video",
        published=datetime(2023, 1, 1, 0, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=120,
        status=DownloadStatus.QUEUED,
    )

    expected_error = YtdlpApiError("thumbnail download failed", logs="STDERR:\nerror\n")
    mock_ytdlcore_download.side_effect = expected_error

    with pytest.raises(YtdlpApiError) as exc_info:
        await ytdlp_wrapper.download_media_thumbnail(
            download=download,
            user_yt_cli_args=[],
        )

    assert exc_info.value is expected_error
    mock_ytdlcore_download.assert_called_once()


# --- Tests for YtdlpWrapper.download_transcript_only ---


@pytest.mark.asyncio
async def test_download_transcript_only_flattens_multiline_cues(
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
    paths: PathManager,
):
    """Each cue's text ends up on one line; header and cue identifiers stay put."""
    download = Download(
        feed_id="test_feed",
        id="post123",
        source_url="https://x.com/someone/status/post123",
        title="Test Post",
        published=datetime(2023, 1, 1, 0, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=120,
        status=DownloadStatus.DOWNLOADED,
    )
    transcripts_dir = await paths.feed_transcripts_dir(download.feed_id)
    raw_vtt = (
        "WEBVTT\r\nKind: captions\r\n\r\n"
        "intro\r\n00:00:00.161 --> 00:00:03.193\r\n"
        "Thorsten: When you can dictate\r\n  features into\r\nexistence,\r\n\r\n"
        "00:00:03.203 --> 00:00:08.861\r\nthe value of features\r\n"
    )

    async def write_raw_vtt(**_kwargs: object) -> bool:
        (transcripts_dir / "post123.EN.vtt").write_text(raw_vtt, newline="")
        return True

    mock_youtube_handler.download_transcript.side_effect = write_raw_vtt

    ext = await ytdlp_wrapper.download_transcript_only(
        download, "en", TranscriptSource.CREATOR
    )

    assert ext == "vtt"
    assert (transcripts_dir / "post123.en.vtt").read_text() == (
        "WEBVTT\nKind: captions\n\n"
        "intro\n00:00:00.161 --> 00:00:03.193\n"
        "Thorsten: When you can dictate features into existence,\n\n"
        "00:00:03.203 --> 00:00:08.861\nthe value of features\n"
    )


# --- Tests for YtdlpWrapper.download_media_to_file ---


@patch.object(YtdlpCore, "download")
@pytest.mark.asyncio
async def test_download_media_to_file_downloads_into_the_target_directory(
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    ffprobe_mock: MagicMock,
    tmp_path: Path,
):
    """yt-dlp writes into the target directory; the served directory is untouched."""
    feed_id = "test_feed_happy"
    download_id = "test_id_happy"
    dummy_download = Download(
        feed_id=feed_id,
        id=download_id,
        source_url="http://example.com/video_happy",
        title="Test Happy Video",
        published=datetime(2023, 2, 1, 0, 0, 0, tzinfo=UTC),
        ext="mkv",
        mime_type="video/x-matroska",
        filesize=12345,
        duration=60,
        status=DownloadStatus.QUEUED,
    )
    served_dir = ytdlp_wrapper._paths.base_data_dir / feed_id
    served_dir.mkdir(parents=True, exist_ok=True)
    served_file = served_dir / f"{download_id}.mp4"
    served_file.write_bytes(b"old media")
    target_dir = tmp_path / "staging"
    target_dir.mkdir()

    async def write_new_file(args: YtdlpArgs, _url: str) -> str:
        assert f"home:{target_dir}" in args.to_list()
        assert f"temp:{target_dir / 'partial'}" in args.to_list()
        (target_dir / f"{download_id}.mkv").write_bytes(b"new")
        return "STDOUT:\nprogress line\n"

    mock_ytdlcore_download.side_effect = write_new_file

    result = await ytdlp_wrapper.download_media_to_file(
        dummy_download, ["--format", "bestvideo+bestaudio/best"], target_dir
    )

    assert result.file_path == target_dir / f"{download_id}.mkv"
    assert result.logs == "STDOUT:\nprogress line\n"
    assert served_file.read_bytes() == b"old media"
    ffprobe_mock.get_duration_seconds_from_file.assert_awaited_once_with(
        result.file_path
    )


@patch.object(YtdlpCore, "download")
@patch("aiofiles.os.path.isfile", return_value=True)
@patch("aiofiles.os.stat")
@pytest.mark.asyncio
async def test_download_media_to_file_propagates_error_when_no_file(
    mock_stat: AsyncMock,
    mock_is_file: AsyncMock,
    mock_ytdlcore_download: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
):
    """Ensure yt-dlp errors still raise when no downloaded file is present."""
    feed_id = "test_feed_error"
    download_id = "test_id_error"

    dummy_download = Download(
        feed_id=feed_id,
        id=download_id,
        source_url="http://example.com/video_error",
        title="Test Error Video",
        published=datetime(2023, 4, 1, 0, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=0,
        duration=0,
        status=DownloadStatus.QUEUED,
    )
    yt_cli_args: list[str] = []

    feed_home_path = ytdlp_wrapper._paths.base_data_dir / feed_id

    download_failure = YtdlpApiError("exit code 1", logs="STDERR:\nerror line\n")
    mock_ytdlcore_download.side_effect = download_failure

    with pytest.raises(YtdlpApiError) as exc_info:
        await ytdlp_wrapper.download_media_to_file(
            dummy_download, yt_cli_args, feed_home_path
        )

    assert exc_info.value is download_failure
    assert exc_info.value.logs == "STDERR:\nerror line\n"
    mock_is_file.assert_not_called()
    mock_stat.assert_not_called()


# --- Tests for date filtering behavior ---


@pytest.mark.parametrize(
    "source_type,url,should_call_set_date_range",
    [
        (SourceType.SINGLE_VIDEO, "https://www.youtube.com/watch?v=test", False),
        (SourceType.PLAYLIST, "https://www.youtube.com/playlist?list=test", True),
        (SourceType.CHANNEL, "https://www.youtube.com/@test/videos", True),
    ],
)
@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_date_filtering_behavior_by_reference_type(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
    source_type: SourceType,
    url: str,
    should_call_set_date_range: bool,
):
    """Test that date filtering is applied correctly based on source type.

    Single videos should skip date filtering to avoid partial metadata,
    while collections and channels should apply date filtering.
    """
    feed_id = "test_feed"

    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(entries=[], observed=[], errors={}),
        logs=None,
    )
    mock_youtube_handler.extract_download_metadata.return_value = MagicMock()

    fetch_since_date = datetime(2023, 1, 1, tzinfo=UTC)

    await ytdlp_wrapper.fetch_new_downloads_metadata(
        feed_id=feed_id,
        source_type=source_type,
        source_url=url,
        resolved_url=url,
        user_yt_cli_args=[],
        fetch_since_date=fetch_since_date,
    )

    call_args = mock_extract_downloads_info.call_args[0]
    ytdlp_args = call_args[0]
    cli_args = ytdlp_args.to_list()

    if should_call_set_date_range:
        assert "--lazy-playlist" in cli_args
        assert "--break-match-filters" in cli_args
        assert "upload_date >= 20230101" in cli_args
    else:
        assert "--lazy-playlist" not in cli_args
        assert "--break-match-filters" not in cli_args


# --- Tests for keep_last filtering behavior ---


@pytest.mark.parametrize(
    "source_type,url,should_call_set_playlist_limit",
    [
        (SourceType.SINGLE_VIDEO, "https://www.youtube.com/watch?v=test", False),
        (SourceType.PLAYLIST, "https://www.youtube.com/playlist?list=test", True),
        (SourceType.CHANNEL, "https://www.youtube.com/@test/videos", True),
    ],
)
@patch.object(YtdlpCore, "extract_downloads_info")
@pytest.mark.asyncio
async def test_keep_last_filtering_behavior_by_reference_type(
    mock_extract_downloads_info: AsyncMock,
    ytdlp_wrapper: YtdlpWrapper,
    mock_youtube_handler: MagicMock,
    source_type: SourceType,
    url: str,
    should_call_set_playlist_limit: bool,
):
    """Test that keep_last filtering is applied correctly based on source type.

    Single videos should skip playlist limiting since they're not playlists,
    while collections and channels should apply playlist limiting.
    """
    feed_id = "test_feed"
    keep_last = 5

    mock_extract_downloads_info.return_value = YtdlpRunResult(
        payload=SourceListing(entries=[], observed=[], errors={}),
        logs=None,
    )
    mock_youtube_handler.extract_download_metadata.return_value = MagicMock()

    await ytdlp_wrapper.fetch_new_downloads_metadata(
        feed_id=feed_id,
        source_type=source_type,
        source_url=url,
        resolved_url=url,
        user_yt_cli_args=[],
        keep_last=keep_last,
    )

    call_args = mock_extract_downloads_info.call_args[0]
    ytdlp_args = call_args[0]
    cli_args = ytdlp_args.to_list()

    if should_call_set_playlist_limit:
        assert "--playlist-items" in cli_args
        assert f":{keep_last}" in cli_args
    else:
        assert "--playlist-items" not in cli_args


# NOTE: More complex fetch_metadata and download_media_to_file scenarios are covered by integration tests
