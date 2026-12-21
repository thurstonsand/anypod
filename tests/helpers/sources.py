"""Stand-in feed sources for tests whose feeds are all read by yt-dlp."""

from unittest.mock import AsyncMock, MagicMock

from anypod.podcast_feed import PodcastSource


def no_podcast_source() -> MagicMock:
    """Return a podcast source that finds no URL is a podcast feed.

    A bare mock would answer ``is_podcast_feed`` with a truthy mock, so
    discovery would take every URL yt-dlp has no handler of its own for as a
    podcast feed.

    Returns:
        The stand-in.
    """
    source = MagicMock(spec=PodcastSource)
    source.is_podcast_feed = AsyncMock(return_value=False)
    return source
