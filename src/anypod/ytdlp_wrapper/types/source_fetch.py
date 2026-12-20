"""What a source handler kept from a listing, and what a replay of stored entries takes."""

from dataclasses import dataclass

from ...db.types import Sighting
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
class SourceReplay:
    """A replay of a feed's config over stored entries, decided as a sync decides.

    Attributes:
        sightings: Every entry the listing reached, with why a sync would not
            take it when it would not, in the order of the stored entries.
        taken: The entries a sync would take, as yt-dlp printed them, by ID.
        stopped_at: The ID of the entry at which ``since`` ended the
            listing, which a sync reaches nothing after; None when the
            listing ran to its end.
    """

    sightings: list[Sighting]
    taken: dict[str, YtdlpInfo]
    stopped_at: str | None
