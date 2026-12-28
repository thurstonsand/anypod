"""What a feed's source returns besides feeds and downloads."""

from dataclasses import dataclass
from pathlib import Path

from ..db.types import Download, Sighting


@dataclass(frozen=True, slots=True)
class SourceFetch:
    """A sync's fetch of a feed's source.

    Attributes:
        downloads: The downloads the sync takes, in source order.
        sightings: Every entry the listing showed, with why it was not taken
            when it was not.
        truncated: Whether the source stopped answering partway, so older
            entries went unlisted.
    """

    downloads: list[Download]
    sightings: list[Sighting]
    truncated: bool


@dataclass(frozen=True, slots=True)
class DownloadedMedia:
    """An episode's media, fetched from its source.

    Attributes:
        file_path: Path to the downloaded media file.
        logs: What the source printed while it downloaded.
    """

    file_path: Path
    logs: str
