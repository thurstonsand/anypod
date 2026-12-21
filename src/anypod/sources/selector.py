"""The one place that decides which source a feed's episodes come from."""

from typing import TYPE_CHECKING

from ..db.types import Feed, SourceType
from .feed_source import FeedSource

if TYPE_CHECKING:
    from ..podcast_feed import PodcastSource
    from ..ytdlp_wrapper.ytdlp_source import YtdlpSource


class SourceSelector:
    """Choose the source for a feed: from its URL when it is discovered, then from its row.

    A YouTube, Patreon or X URL is read by yt-dlp, with no other request. Any
    other URL is fetched once: a podcast feed is mirrored by anypod itself,
    and everything else goes to yt-dlp's generic handler. Discovery's answer
    is stored on the feed's row as its source type, which every later call
    chooses by.

    Attributes:
        _ytdlp: The source that reaches everything through yt-dlp.
        _podcast: The source that mirrors plain podcast feeds.
    """

    def __init__(self, ytdlp: YtdlpSource, podcast: PodcastSource) -> None:
        self._ytdlp = ytdlp
        self._podcast = podcast

    async def is_podcast_feed(self, feed_id: str, url: str) -> bool:
        """Tell whether a feed's ``url`` is a podcast feed anypod mirrors.

        Args:
            feed_id: The feed identifier.
            url: The feed's ``url``.

        Returns:
            Whether it is; a URL yt-dlp has a handler of its own for is not,
            and is not fetched.

        Raises:
            YtdlpError: If the URL has no hostname.
        """
        return not self._ytdlp.has_own_handler(
            url
        ) and await self._podcast.is_podcast_feed(feed_id, url)

    async def discover(self, feed_id: str, url: str) -> tuple[SourceType, str | None]:
        """Classify a feed's ``url`` and find where its episodes are listed.

        Args:
            feed_id: The feed identifier.
            url: The feed's ``url``.

        Returns:
            The source type, and the URL to list episodes from when it is not
            ``url`` itself.

        Raises:
            YtdlpError: If yt-dlp's discovery fails.
        """
        if await self.is_podcast_feed(feed_id, url):
            return SourceType.PODCAST, None
        return await self._ytdlp.discover(feed_id, url)

    def for_type(self, source_type: SourceType) -> FeedSource:
        """Return the source that reads feeds of a source type.

        Args:
            source_type: The type discovery found, or the feed's row records.

        Returns:
            The source.
        """
        if source_type == SourceType.PODCAST:
            return self._podcast
        return self._ytdlp

    def for_feed(self, feed: Feed) -> FeedSource:
        """Return the source the feed's row records, for every call after discovery.

        Args:
            feed: The feed's row, or the feed as discovery just found it.

        Returns:
            The feed's source.
        """
        return self.for_type(feed.source_type)
