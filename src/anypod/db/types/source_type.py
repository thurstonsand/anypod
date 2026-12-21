"""Enumeration of feed source types."""

from enum import Enum


class SourceType(Enum):
    """Represent the type of source for a feed.

    Indicates what kind of source the feed represents for proper handling
    and metadata extraction. PODCAST is a plain podcast feed, which anypod
    reads itself; every other type is read through yt-dlp.
    """

    CHANNEL = "CHANNEL"
    PLAYLIST = "PLAYLIST"
    SINGLE_VIDEO = "SINGLE_VIDEO"
    MANUAL = "MANUAL"
    PODCAST = "PODCAST"
    UNKNOWN = "UNKNOWN"

    def __str__(self) -> str:
        return self.value
