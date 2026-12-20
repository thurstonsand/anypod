"""The one place that decides which source a feed's episodes come from."""

from ..db.types import Feed
from .feed_source import FeedSource


class SourceSelector:
    """Choose the source for a feed: from its URL when it is discovered, then from its row.

    yt-dlp is the only source, so both choices return it.

    Attributes:
        _ytdlp: The source that reaches everything through yt-dlp.
    """

    def __init__(self, ytdlp: FeedSource) -> None:
        self._ytdlp = ytdlp

    def for_url(self, url: str) -> FeedSource:
        """Return the source that discovers a feed at ``url``.

        Args:
            url: The feed's ``url``.

        Returns:
            The source to discover the feed with.
        """
        return self._ytdlp

    def for_feed(self, feed: Feed) -> FeedSource:
        """Return the source the feed's row records, for every call after discovery.

        Args:
            feed: The feed's row, or the feed as discovery just found it.

        Returns:
            The feed's source.
        """
        return self._ytdlp
