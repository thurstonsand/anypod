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


@dataclass(frozen=True, slots=True)
class SourceReplay:
    """A replay of a feed's config over stored entries, decided as a sync decides.

    Attributes:
        sightings: Every entry the listing reached, with why a sync would not
            take it when it would not, in the order of the stored entries.
        taken: The entries a sync would take, by ID, as yt-dlp printed them
            with the format a download of each fetches.
        stopped_at: The ID of the entry at which ``since`` ended the
            listing, which a sync reaches nothing after; None when the
            listing ran to its end.
    """

    sightings: list[Sighting]
    taken: dict[str, YtdlpInfo]
    stopped_at: str | None
