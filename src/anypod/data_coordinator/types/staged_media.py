"""Type for a download's media between its fetch and its place in the feed."""

from dataclasses import dataclass
from pathlib import Path

from ...config import FeedConfig
from ...db.types import Download, Feed


@dataclass(frozen=True, slots=True)
class StagedMedia:
    """One download's media in its staging directory, fetched and maybe converted.

    Attributes:
        download: The download, as read just before its media was fetched.
        feed: The download's feed.
        feed_config: The feed's configuration when the media was fetched.
        directory: The staging directory, whose holder deletes it.
        media_path: The media file in it.
        logs: What the source, and then the conversion, printed.
        seconds: How long fetching and converting took so far, waits left out.
        run_id: The run that fetched it, if any.
    """

    download: Download
    feed: Feed
    feed_config: FeedConfig
    directory: Path
    media_path: Path
    logs: str
    seconds: float
    run_id: str | None
