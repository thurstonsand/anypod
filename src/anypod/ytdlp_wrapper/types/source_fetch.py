"""What a source handler kept from a listing, and what a sync took from it."""

from dataclasses import dataclass

from ...db.types import Download, Sighting
from ..core import YtdlpInfo


@dataclass(frozen=True, slots=True)
class EntrySelection:
    """The source handler's choice among the entries yt-dlp printed.

    Attributes:
        selected: The entries kept, in source order.
        duplicates: Each entry dropped in favour of another attachment of the
            same post, mapped to the ID of the entry kept; None when the post
            kept nothing.
    """

    selected: list[YtdlpInfo]
    duplicates: dict[str, str | None]


@dataclass(frozen=True, slots=True)
class SourceFetch:
    """A sync's fetch of a feed's source.

    Attributes:
        downloads: The downloads parsed from the selected entries, in source order.
        sightings: Every entry the listing showed, with why it was not taken
            when it was not.
    """

    downloads: list[Download]
    sightings: list[Sighting]
