"""Tests for SourceSelector: which source reads a feed."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio
import respx

from anypod.db.app_state_db import AppStateDatabase
from anypod.db.types import Feed, SourceType
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.http_client import new_http_client
from anypod.path_manager import PathManager
from anypod.podcast_feed import PodcastSource
from anypod.sources import SourceSelector
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper
from anypod.ytdlp_wrapper.handlers import HandlerSelector

PODCAST_RSS = b"""<?xml version="1.0"?>
<rss version="2.0"><channel><title>Show</title>
<item><guid>a</guid><title>A</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
<enclosure url="https://cdn.example.com/a.mp3" type="audio/mpeg"/></item>
</channel></rss>"""


@pytest.fixture
def ytdlp_source(tmp_path: Path) -> MagicMock:
    """Provide a yt-dlp source with yt-dlp's real handler selection and a stubbed discovery."""
    ffprobe = MagicMock(spec=FFProbe)
    wrapper = YtdlpWrapper(
        PathManager(tmp_path / "data", "http://localhost"),
        None,
        app_state_db=MagicMock(spec=AppStateDatabase),
        yt_channel="stable",
        yt_update_freq=timedelta(hours=12),
        ffmpeg=MagicMock(spec=FFmpeg),
        ffprobe=ffprobe,
        handler_selector=HandlerSelector(ffprobe),
    )
    source = MagicMock(spec=YtdlpSource)
    source.has_own_handler.side_effect = wrapper.has_own_handler
    source.discover = AsyncMock(return_value=(SourceType.PLAYLIST, None))
    return source


@pytest_asyncio.fixture
async def selector(
    ytdlp_source: MagicMock, tmp_path: Path
) -> AsyncIterator[SourceSelector]:
    """Provide a selector over a real PodcastSource and the yt-dlp source."""
    async with new_http_client() as client:
        podcast = PodcastSource(
            client,
            PathManager(tmp_path / "data", "http://localhost"),
            MagicMock(spec=FFProbe),
            MagicMock(spec=FFmpeg),
        )
        yield SourceSelector(ytdlp_source, podcast)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "https://www.youtube.com/@channel/videos",
        "https://www.patreon.com/c/creator/posts",
        "https://x.com/someone/status/1",
    ],
)
async def test_discover_sends_nothing_for_a_url_yt_dlp_has_a_handler_for(
    selector: SourceSelector,
    ytdlp_source: MagicMock,
    respx_mock: respx.Router,
    url: str,
) -> None:
    """A YouTube, Patreon or X URL goes to yt-dlp without any request of anypod's own."""
    result = await selector.discover("feed", url)

    assert result == (SourceType.PLAYLIST, None)
    assert len(respx_mock.calls) == 0


@pytest.mark.asyncio
async def test_discover_finds_a_podcast_feed(
    selector: SourceSelector, ytdlp_source: MagicMock, respx_mock: respx.Router
) -> None:
    """RSS with an enclosure is a podcast feed, and yt-dlp is not asked."""
    url = "https://feeds.example.com/show.xml"
    respx_mock.get(url).mock(return_value=httpx.Response(200, content=PODCAST_RSS))

    result = await selector.discover("feed", url)

    assert result == (SourceType.PODCAST, None)
    ytdlp_source.discover.assert_not_awaited()


@pytest.mark.asyncio
async def test_discover_leaves_any_other_page_to_yt_dlp(
    selector: SourceSelector, respx_mock: respx.Router
) -> None:
    """A page that is not a podcast feed goes down yt-dlp's generic path."""
    url = "https://videos.example.com/watch/1"
    route = respx_mock.get(url).mock(
        return_value=httpx.Response(200, content=b"<html><body>Video</body></html>")
    )

    result = await selector.discover("feed", url)

    assert result == (SourceType.PLAYLIST, None)
    assert route.call_count == 1


def test_for_feed_chooses_by_the_source_type_on_the_row(
    selector: SourceSelector, ytdlp_source: MagicMock
) -> None:
    """A PODCAST row is read by the mirror; every other type, manual included, by yt-dlp."""
    for source_type in SourceType:
        feed = Feed(
            id="feed",
            is_enabled=True,
            source_type=source_type,
            source_url="https://example.com/",
            last_successful_sync=datetime(2026, 12, 1, tzinfo=UTC),
        )
        chosen = selector.for_feed(feed)
        if source_type == SourceType.PODCAST:
            assert isinstance(chosen, PodcastSource)
        else:
            assert chosen is ytdlp_source
