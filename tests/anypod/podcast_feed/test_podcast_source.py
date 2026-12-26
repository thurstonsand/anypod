# pyright: reportPrivateUsage=false

"""Tests for PodcastSource, against hand-written feeds served by respx."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from xml.etree import ElementTree as ET

import httpx
import pytest
import pytest_asyncio
import respx
from respx.models import Call, CallList

from anypod.config import FeedConfig
from anypod.db.types import (
    Download,
    EpisodeType,
    RejectionRule,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import SourceFetchError
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.http_client import USER_AGENT, new_http_client
from anypod.path_manager import PathManager
from anypod.podcast_feed import PodcastSource
from anypod.podcast_feed.document import episode_id
from anypod.rss.feedgen_core import FeedgenCore

FEED_ID = "show"
FEED_URL = "https://feeds.example.com/show.xml"

SHOW = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"
     xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
     xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>Example Show</title>
    <link>https://show.example.com/</link>
    <language>en</language>
    <description>About the show.</description>
    <itunes:author>Host</itunes:author>
    <itunes:image href="https://cdn.example.com/show.jpg"/>
    {items}
  </channel>
</rss>
"""


def _item(
    guid: str,
    day: int,
    file_url: str,
    *,
    link: str | None = None,
    extra: str = "",
) -> str:
    link_tag = f"<link>{link}</link>" if link else ""
    return f"""
    <item>
      <guid>{guid}</guid>
      <title>Episode {guid}</title>
      {link_tag}
      <pubDate>{day:02} Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="{file_url}" type="audio/mpeg"/>
      {extra}
    </item>
    """


def _feed(*items: str) -> bytes:
    return SHOW.format(items="".join(items)).encode()


def _config(
    keep_last: int | None = None,
    since: datetime | None = None,
    transcript_lang: str | None = None,
) -> FeedConfig:
    return FeedConfig(
        url=FEED_URL,
        schedule="0 3 * * *",
        yt_args="",  # type: ignore # this gets preprocessed into a dict
        keep_last=keep_last,
        since=since,
        transcript_lang=transcript_lang,
        transcript_source_priority=[TranscriptSource.CREATOR],
    )


OLD_CURSOR = datetime(2000, 1, 1, tzinfo=UTC)


def _requests(calls: CallList) -> list[httpx.Request]:
    """Return the requests a respx route or router received, in order."""
    recorded: list[Call] = list(calls)
    return [call.request for call in recorded]


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Provide a PathManager rooted at a temporary directory."""
    return PathManager(tmp_path / "data", "http://localhost")


@pytest.fixture
def ffprobe() -> MagicMock:
    """Provide an FFProbe that finds every image is already JPG."""
    mock = MagicMock(spec=FFProbe)
    mock.is_jpg_file = AsyncMock(return_value=True)
    return mock


@pytest_asyncio.fixture
async def source(
    paths: PathManager, ffprobe: MagicMock
) -> AsyncIterator[PodcastSource]:
    """Provide a PodcastSource with anypod's own HTTP client."""
    async with new_http_client() as client:
        yield PodcastSource(client, paths, ffprobe, MagicMock(spec=FFmpeg))


async def _list(
    source: PodcastSource, config: FeedConfig, cursor: datetime = OLD_CURSOR
) -> list[Download]:
    feed = await source.fetch_feed(FEED_ID, config, SourceType.PODCAST, None)
    return (await source.list_episodes(feed, config, cursor)).downloads


# --- is_podcast_feed ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "content_type", "expected"),
    [
        (
            _feed(_item("a", 1, "https://cdn.example.com/a.mp3")),
            "application/rss+xml",
            True,
        ),
        (_feed("<item><title>Blog post</title></item>"), "application/rss+xml", False),
        (b"<!DOCTYPE html><html><body>Show</body></html>", "text/html", False),
    ],
)
async def test_is_podcast_feed_needs_rss_with_an_enclosure(
    source: PodcastSource,
    respx_mock: respx.Router,
    content: bytes,
    content_type: str,
    expected: bool,
) -> None:
    """Only RSS with at least one item that has an enclosure is a podcast feed."""
    route = respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200, content=content, headers={"Content-Type": content_type}
        )
    )

    assert await source.is_podcast_feed(FEED_ID, FEED_URL) is expected
    assert route.call_count == 1


@pytest.mark.asyncio
async def test_is_podcast_feed_raises_when_the_host_cannot_answer_now(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """A timeout, a server error or a 429 fails discovery, so a later apply tries again."""
    respx_mock.get(FEED_URL).mock(side_effect=httpx.ReadTimeout("slow"))
    respx_mock.get("https://feeds.example.com/down.xml").mock(
        return_value=httpx.Response(503)
    )
    respx_mock.get("https://feeds.example.com/busy.xml").mock(
        return_value=httpx.Response(429)
    )

    for url in (
        FEED_URL,
        "https://feeds.example.com/down.xml",
        "https://feeds.example.com/busy.xml",
    ):
        with pytest.raises(SourceFetchError):
            await source.is_podcast_feed(FEED_ID, url)


@pytest.mark.asyncio
async def test_is_podcast_feed_is_false_for_a_refusal_that_may_be_yt_dlps(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """A 403 is not a podcast feed, even with RSS in its body, so yt-dlp gets its turn."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            403, content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3"))
        )
    )

    assert await source.is_podcast_feed(FEED_ID, FEED_URL) is False


class _GuardedStream(httpx.AsyncByteStream):
    """A body that counts how many chunks were read from it."""

    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.read = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            self.read += 1
            yield chunk


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content_type", "chunks", "chunks_read"),
    [
        ("audio/mpeg", [b"ID3\x04", b"frames"], 0),
        ("application/octet-stream", [b"\xef\xbb\xbf \nID3", b"frames"], 1),
    ],
)
async def test_is_podcast_feed_does_not_read_a_body_that_cannot_be_a_feed(
    source: PodcastSource,
    respx_mock: respx.Router,
    content_type: str,
    chunks: list[bytes],
    chunks_read: int,
) -> None:
    """Audio or video is not read at all; a body whose first byte is not markup is not read on."""
    body = _GuardedStream(chunks)
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200, headers={"Content-Type": content_type}, stream=body
        )
    )

    assert await source.is_podcast_feed(FEED_ID, FEED_URL) is False
    assert body.read == chunks_read


# --- fetch_feed and the conditional read ---


@pytest.mark.asyncio
async def test_fetch_feed_reads_the_show(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """The show's fields come from the channel."""
    respx_mock.get(FEED_URL).mock(return_value=httpx.Response(200, content=_feed()))

    feed = await source.fetch_feed(FEED_ID, _config(), SourceType.PODCAST, None)

    assert feed.source_type == SourceType.PODCAST
    assert feed.source_url == FEED_URL
    assert feed.link == "https://show.example.com/"
    assert feed.title == "Example Show"
    assert feed.author == "Host"
    assert feed.language == "en"
    assert feed.remote_image_url == "https://cdn.example.com/show.jpg"


@pytest.mark.asyncio
async def test_an_unchanged_feed_is_read_from_a_304(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """The second read sends the host's validators, and a 304 answers with the copy held."""
    route = respx_mock.get(FEED_URL)
    route.side_effect = [
        httpx.Response(
            200,
            content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3")),
            headers={"ETag": '"v1"', "Last-Modified": "Mon, 14 Dec 2026 08:00:00 GMT"},
        ),
        httpx.Response(304),
    ]
    config = _config()

    feed = await source.fetch_feed(FEED_ID, config, SourceType.PODCAST, None)
    listed = await source.list_episodes(feed, config, OLD_CURSOR)

    assert "If-None-Match" not in _requests(route.calls)[0].headers
    assert _requests(route.calls)[1].headers["If-None-Match"] == '"v1"'
    assert (
        _requests(route.calls)[1].headers["If-Modified-Since"]
        == "Mon, 14 Dec 2026 08:00:00 GMT"
    )
    assert [d.id for d in listed.downloads] == [episode_id("a", "")]


@pytest.mark.asyncio
async def test_a_304_without_a_held_copy_fails_the_read(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """A 304 to a request that sent no validators is an error, not an empty feed."""
    respx_mock.get(FEED_URL).mock(return_value=httpx.Response(304))

    with pytest.raises(SourceFetchError):
        await source.fetch_feed(FEED_ID, _config(), SourceType.PODCAST, None)


@pytest.mark.asyncio
async def test_a_new_url_is_read_without_the_old_urls_validators(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """When a feed's url changes, the first read of the new one is unconditional."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3")),
            headers={"ETag": '"v1"', "Last-Modified": "Mon, 14 Dec 2026 08:00:00 GMT"},
        )
    )
    moved = respx_mock.get("https://feeds.example.com/moved.xml").mock(
        return_value=httpx.Response(
            200, content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3"))
        )
    )
    await source.fetch_feed(FEED_ID, _config(), SourceType.PODCAST, None)
    new_config = _config().model_copy(
        update={"url": "https://feeds.example.com/moved.xml"}
    )

    await source.fetch_feed(FEED_ID, new_config, SourceType.PODCAST, None)

    headers = _requests(moved.calls)[0].headers
    assert "If-None-Match" not in headers
    assert "If-Modified-Since" not in headers


@pytest.mark.asyncio
async def test_a_feed_that_is_not_rss_fails_the_read(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """A podcast feed whose url now answers with HTML fails, rather than listing nothing."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(200, content=b"<html><body>Moved</body></html>")
    )

    with pytest.raises(SourceFetchError):
        await source.fetch_feed(FEED_ID, _config(), SourceType.PODCAST, None)


# --- list_episodes ---


@pytest.mark.asyncio
async def test_list_episodes_sends_nothing_to_file_addresses(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """Listing reads only the feed; an unstated duration and size get the one-second, one-byte stand-ins."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("b", 2, "https://track.example/r/cdn.example.com/b.mp3"),
                _item("a", 1, "https://track.example/r/cdn.example.com/a.mp3"),
            ),
        )
    )

    downloads = await _list(source, _config())

    assert [d.id for d in downloads] == [episode_id("b", ""), episode_id("a", "")]
    assert [(d.duration, d.filesize) for d in downloads] == [(1, 1), (1, 1)]
    assert len(respx_mock.calls) == 2  # fetch_feed and list_episodes, both the feed


@pytest.mark.asyncio
async def test_list_episodes_points_source_url_at_the_page_never_the_file(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """source_url is the item's link, else the show's link, else anypod's own feed."""
    show_without_link = SHOW.replace("<link>https://show.example.com/</link>", "")
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item(
                    "b",
                    2,
                    "https://cdn.example.com/b.mp3",
                    link="https://show.example.com/b",
                ),
                _item("a", 1, "https://cdn.example.com/a.mp3"),
            ),
        )
    )
    respx_mock.get("https://feeds.example.com/bare.xml").mock(
        return_value=httpx.Response(
            200,
            content=show_without_link.format(
                items=_item("c", 1, "https://cdn.example.com/c.mp3")
            ).encode(),
        )
    )
    bare = _config().model_copy(update={"url": "https://feeds.example.com/bare.xml"})

    linked = await _list(source, _config())
    unlinked = await _list(source, bare)

    assert [d.source_url for d in linked] == [
        "https://show.example.com/b",
        "https://show.example.com/",
    ]
    assert [d.source_url for d in unlinked] == ["http://localhost/feeds/show.xml"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("show_link", "expected_link"),
    [
        ("https://show.example.com/", "https://show.example.com/"),
        (None, "http://localhost/feeds/show.xml"),
    ],
)
async def test_a_mirrors_rss_never_publishes_the_feeds_url(
    source: PodcastSource,
    paths: PathManager,
    respx_mock: respx.Router,
    show_link: str | None,
    expected_link: str,
) -> None:
    """A paid feed's url is a secret: its RSS links the show's page, else anypod's feed."""
    secret = "s3cr3t-7f3a9c2e1b"
    paid = _config().model_copy(
        update={"url": f"https://feeds.example.com/show.xml?token={secret}"}
    )
    show = SHOW.replace(
        "<link>https://show.example.com/</link>",
        f"<link>{show_link}</link>" if show_link else "",
    )
    respx_mock.get(paid.url).mock(
        return_value=httpx.Response(
            200,
            content=show.format(
                items=_item(
                    "b",
                    2,
                    "https://cdn.example.com/b.mp3",
                    link="https://show.example.com/b",
                )
                + _item("a", 1, "https://cdn.example.com/a.mp3")
            ).encode(),
        )
    )

    feed = await source.fetch_feed(FEED_ID, paid, SourceType.PODCAST, None)
    downloads = (await source.list_episodes(feed, paid, OLD_CURSOR)).downloads
    xml = FeedgenCore(paths, FEED_ID, feed).with_downloads(downloads).xml()

    assert secret.encode() not in xml
    channel = ET.fromstring(xml).find("channel")
    assert channel is not None
    assert channel.findtext("link") == expected_link
    assert channel.findtext("image/link") == expected_link
    assert [item.findtext("link") for item in channel.iter("item")] == [
        "https://show.example.com/b",
        expected_link,
    ]
    assert {source_tag.get("url") for source_tag in channel.iter("source")} == {
        expected_link
    }


@pytest.mark.asyncio
async def test_list_episodes_takes_keep_last_and_stops_before_the_cursor(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """keep_last counts from the top; the first episode before the cursor's day is seen, not taken."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("d", 4, "https://cdn.example.com/d.mp3"),
                _item("c", 3, "https://cdn.example.com/c.mp3"),
                _item("b", 2, "https://cdn.example.com/b.mp3"),
                _item("a", 1, "https://cdn.example.com/a.mp3"),
            ),
        )
    )
    config = _config()
    feed = await source.fetch_feed(FEED_ID, config, SourceType.PODCAST, None)

    kept = await source.list_episodes(feed, _config(keep_last=2), OLD_CURSOR)
    since_cursor = await source.list_episodes(
        feed, config, datetime(2026, 12, 3, 12, tzinfo=UTC)
    )

    assert [d.id for d in kept.downloads] == [episode_id("d", ""), episode_id("c", "")]
    assert [d.id for d in since_cursor.downloads] == [
        episode_id("d", ""),
        episode_id("c", ""),
    ]
    stopped = since_cursor.sightings[-1]
    assert stopped.download_id == episode_id("b", "")
    assert stopped.rejection is not None
    assert stopped.rejection.rule == RejectionRule.BEFORE_CURSOR
    assert len(since_cursor.sightings) == 3


@pytest.mark.asyncio
async def test_list_episodes_reads_a_feed_listed_oldest_first_newest_first(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """keep_last takes the newest episodes even when the feed lists the oldest first."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3"),
                _item("b", 2, "https://cdn.example.com/b.mp3"),
                _item("c", 3, "https://cdn.example.com/c.mp3"),
            ),
        )
    )

    downloads = await _list(source, _config(keep_last=2))

    assert [d.id for d in downloads] == [episode_id("c", ""), episode_id("b", "")]


# --- download_media ---


@pytest.mark.asyncio
async def test_download_media_fetches_the_address_the_feed_lists_now(
    source: PodcastSource, respx_mock: respx.Router, tmp_path: Path
) -> None:
    """A signed file address that changed since listing is read again, and its redirects followed."""
    signed = "https://cdn.example.com/a.mp3?sig={}"
    feed_route = respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200, content=_feed(_item("a", 1, signed.format("old")))
        )
    )
    old_file = respx_mock.get(signed.format("old")).mock(
        return_value=httpx.Response(403)
    )
    respx_mock.get(signed.format("new")).mock(
        return_value=httpx.Response(
            302, headers={"Location": "https://storage.example.com/a.mp3"}
        )
    )
    file_bytes = b"ID3\x04\x00 audio bytes \xff\xfb"
    stored = respx_mock.get("https://storage.example.com/a.mp3").mock(
        return_value=httpx.Response(200, content=file_bytes)
    )
    (download,) = await _list(source, _config())
    feed_route.mock(
        return_value=httpx.Response(
            200, content=_feed(_item("a", 1, signed.format("new")))
        )
    )
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    media = await source.download_media(_config(), download, target_dir)

    assert old_file.call_count == 0
    assert stored.call_count == 1
    assert _requests(stored.calls)[0].headers["Accept-Encoding"] == "identity"
    assert media.file_path == target_dir / f"{download.id}.mp3"
    assert media.file_path.read_bytes() == file_bytes


@pytest.mark.asyncio
async def test_download_media_puts_the_episode_artwork_in_place(
    source: PodcastSource,
    respx_mock: respx.Router,
    paths: PathManager,
    tmp_path: Path,
) -> None:
    """The item's itunes:image is fetched as the episode's thumbnail."""
    image = '<itunes:image href="https://cdn.example.com/a.jpg"/>'
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3", extra=image)),
        )
    )
    respx_mock.get("https://cdn.example.com/a.mp3").mock(
        return_value=httpx.Response(200, content=b"audio")
    )
    respx_mock.get("https://cdn.example.com/a.jpg").mock(
        return_value=httpx.Response(200, content=b"\xff\xd8 jpg")
    )
    (download,) = await _list(source, _config())
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    await source.download_media(_config(), download, target_dir)

    thumbnail = await paths.image_path(FEED_ID, download.id, "jpg")
    assert thumbnail.read_bytes() == b"\xff\xd8 jpg"


@pytest.mark.asyncio
async def test_an_episode_that_left_the_feed_fails_and_refreshes_to_nothing(
    source: PodcastSource, respx_mock: respx.Router, tmp_path: Path
) -> None:
    """Once the feed no longer lists an episode, its file and transcript fail and a refresh finds nothing."""
    feed_route = respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200, content=_feed(_item("a", 1, "https://cdn.example.com/a.mp3"))
        )
    )
    (download,) = await _list(source, _config(transcript_lang="en"))
    feed_route.mock(
        return_value=httpx.Response(
            200, content=_feed(_item("b", 2, "https://cdn.example.com/b.mp3"))
        )
    )
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    with pytest.raises(SourceFetchError):
        await source.download_media(_config(), download, target_dir)
    with pytest.raises(SourceFetchError):
        await source.download_transcript(
            _config(), download, "en", TranscriptSource.CREATOR
        )
    assert await source.refresh_episode(_config(), download) is None
    assert list(target_dir.iterdir()) == []


@pytest.mark.asyncio
async def test_refresh_episode_takes_the_type_season_and_number_the_feed_gives_now(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """A listed episode carries its type and numbers; a refresh takes the feed's current ones, an absent number included."""
    numbered = (
        "<itunes:episodeType>bonus</itunes:episodeType>"
        "<itunes:season>2</itunes:season><itunes:episode>5</itunes:episode>"
    )
    feed_route = respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=numbered)
            ),
        )
    )
    (download,) = await _list(source, _config())
    feed_route.mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item(
                    "a",
                    1,
                    "https://cdn.example.com/a.mp3",
                    extra="<itunes:episodeType>Trailer</itunes:episodeType>"
                    "<itunes:season>3</itunes:season>",
                )
            ),
        )
    )

    refreshed = await source.refresh_episode(_config(), download)

    assert (download.episode_type, download.season, download.episode_number) == (
        EpisodeType.BONUS,
        2,
        5,
    )
    assert refreshed is not None
    assert (refreshed.episode_type, refreshed.season, refreshed.episode_number) == (
        EpisodeType.TRAILER,
        3,
        None,
    )


@pytest.mark.asyncio
async def test_a_file_address_httpx_cannot_read_fails_the_episode(
    source: PodcastSource, respx_mock: respx.Router, tmp_path: Path
) -> None:
    """An enclosure URL with a port that is not a number fails as a fetch, not as a crash."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200, content=_feed(_item("a", 1, "https://cdn.example.com:abc/a.mp3"))
        )
    )
    (download,) = await _list(source, _config())
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    with pytest.raises(SourceFetchError):
        await source.download_media(_config(), download, target_dir)


@pytest.mark.asyncio
async def test_an_undated_item_is_never_listed_and_takes_no_place_in_keep_last(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """An item with no date between dated ones is skipped; keep_last takes the real episodes."""
    undated = _item("x", 1, "https://cdn.example.com/x.mp3").replace(
        "<pubDate>01 Dec 2026 08:00:00 +0000</pubDate>", ""
    )
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("c", 3, "https://cdn.example.com/c.mp3"),
                undated,
                _item("b", 2, "https://cdn.example.com/b.mp3"),
                _item("a", 1, "https://cdn.example.com/a.mp3"),
            ),
        )
    )

    downloads = await _list(source, _config(keep_last=2))

    assert [d.id for d in downloads] == [episode_id("c", ""), episode_id("b", "")]


@pytest.mark.asyncio
async def test_relative_file_and_transcript_urls_resolve_against_the_redirected_feed(
    source: PodcastSource, respx_mock: respx.Router, tmp_path: Path, paths: PathManager
) -> None:
    """A relative enclosure and transcript are fetched from beside where the feed was finally read."""
    relative = _item(
        "a",
        1,
        "media/a.mp3",
        extra='<podcast:transcript url="text/a.vtt" type="text/vtt"/>',
    )
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            301, headers={"Location": "https://new.example.com/feeds/show.xml"}
        )
    )
    respx_mock.get("https://new.example.com/feeds/show.xml").mock(
        return_value=httpx.Response(200, content=_feed(relative))
    )
    file = respx_mock.get("https://new.example.com/feeds/media/a.mp3").mock(
        return_value=httpx.Response(200, content=b"audio")
    )
    respx_mock.get("https://new.example.com/feeds/text/a.vtt").mock(
        return_value=httpx.Response(
            200, text="WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nHi.\n"
        )
    )
    config = _config(transcript_lang="en")
    (download,) = await _list(source, config)
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    await source.download_media(config, download, target_dir)
    ext = await source.download_transcript(
        config, download, "en", TranscriptSource.CREATOR
    )

    assert file.call_count == 1
    assert ext == "vtt"


# --- download_transcript ---


TRANSCRIPTS = """
      <podcast:transcript url="https://cdn.example.com/a.srt" type="application/srt"/>
      <podcast:transcript url="https://cdn.example.com/a.vtt" type="text/vtt"/>
"""


@pytest.mark.asyncio
async def test_download_transcript_takes_webvtt_over_srt(
    source: PodcastSource, respx_mock: respx.Router, paths: PathManager
) -> None:
    """The WebVTT transcript is fetched and stored; the SubRip one is not fetched."""
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=TRANSCRIPTS)
            ),
        )
    )
    srt = respx_mock.get("https://cdn.example.com/a.srt")
    respx_mock.get("https://cdn.example.com/a.vtt").mock(
        return_value=httpx.Response(
            200, text="WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nHello there.\n"
        )
    )
    config = _config(transcript_lang="en")
    (download,) = await _list(source, config)

    assert download.transcript_source == TranscriptSource.CREATOR
    ext = await source.download_transcript(
        config, download, "en", TranscriptSource.CREATOR
    )

    assert ext == "vtt"
    assert srt.call_count == 0
    stored = await paths.transcript_path(FEED_ID, download.id, "en", "vtt")
    assert (
        stored.read_text() == "WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nHello there.\n"
    )


@pytest.mark.asyncio
async def test_download_transcript_converts_srt(
    source: PodcastSource, respx_mock: respx.Router, paths: PathManager
) -> None:
    """A SubRip transcript is stored as WebVTT."""
    srt_only = '<podcast:transcript url="https://cdn.example.com/a.srt" type="application/x-subrip"/>'
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=srt_only)
            ),
        )
    )
    respx_mock.get("https://cdn.example.com/a.srt").mock(
        return_value=httpx.Response(
            200,
            text="\ufeff1\r\n0:01:02,500 --> 0:01:04,000\r\nHello\r\nthere.\r\n",
        )
    )
    config = _config(transcript_lang="en")
    (download,) = await _list(source, config)

    await source.download_transcript(config, download, "en", TranscriptSource.CREATOR)

    stored = await paths.transcript_path(FEED_ID, download.id, "en", "vtt")
    assert stored.read_text() == (
        "WEBVTT\n\n1\n00:01:02.500 --> 00:01:04.000\nHello there.\n"
    )


@pytest.mark.asyncio
async def test_a_webvtt_transcript_that_starts_with_white_space_is_taken(
    source: PodcastSource, respx_mock: respx.Router, paths: PathManager
) -> None:
    """White space before the WEBVTT header does not make the transcript unreadable."""
    vtt_tag = (
        '<podcast:transcript url="https://cdn.example.com/a.vtt" type="text/vtt"/>'
    )
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=vtt_tag)
            ),
        )
    )
    respx_mock.get("https://cdn.example.com/a.vtt").mock(
        return_value=httpx.Response(
            200, text="\n\nWEBVTT\n\n00:00:01.000 --> 00:00:02.000\nHi.\n"
        )
    )
    config = _config(transcript_lang="en")
    (download,) = await _list(source, config)

    ext = await source.download_transcript(
        config, download, "en", TranscriptSource.CREATOR
    )

    assert ext == "vtt"
    stored = await paths.transcript_path(FEED_ID, download.id, "en", "vtt")
    assert stored.read_text().startswith("WEBVTT")


@pytest.mark.asyncio
async def test_a_transcript_in_another_language_is_not_taken(
    source: PodcastSource, respx_mock: respx.Router
) -> None:
    """With transcript_lang en, a Spanish transcript is no transcript and is never fetched."""
    spanish = '<podcast:transcript url="https://cdn.example.com/a.es.vtt" type="text/vtt" language="es"/>'
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=spanish)
            ),
        )
    )
    vtt = respx_mock.get("https://cdn.example.com/a.es.vtt")
    config = _config(transcript_lang="en")
    (download,) = await _list(source, config)

    ext = await source.download_transcript(
        config, download, "en", TranscriptSource.CREATOR
    )

    assert download.transcript_source == TranscriptSource.NOT_AVAILABLE
    assert ext is None
    assert vtt.call_count == 0


# --- the requests anypod sends ---


@pytest.mark.asyncio
async def test_every_request_names_anypod(
    source: PodcastSource, respx_mock: respx.Router, tmp_path: Path
) -> None:
    """The feed, the file and the chapters file are all asked for as anypod, by its name and version."""
    chapters = '<podcast:chapters url="https://cdn.example.com/a.json" type="application/json+chapters"/>'
    respx_mock.get(FEED_URL).mock(
        return_value=httpx.Response(
            200,
            content=_feed(
                _item("a", 1, "https://cdn.example.com/a.mp3", extra=chapters)
            ),
        )
    )
    respx_mock.get("https://cdn.example.com/a.mp3").mock(
        return_value=httpx.Response(200, content=b"audio")
    )
    respx_mock.get("https://cdn.example.com/a.json").mock(
        return_value=httpx.Response(
            200, json={"chapters": [{"startTime": 0, "title": "A"}]}
        )
    )
    (download,) = await _list(source, _config())
    target_dir = tmp_path / "work"
    target_dir.mkdir()

    await source.download_media(_config(), download, target_dir)
    await source.fetch_chapters(_config(), download)

    agents = {r.headers["User-Agent"] for r in _requests(respx_mock.calls)}
    assert agents == {USER_AGENT}
    assert USER_AGENT.startswith("anypod/")
    assert "bot" not in USER_AGENT.lower()
