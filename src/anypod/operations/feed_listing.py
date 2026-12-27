"""A feed's download counts by status, as the admin operations report them."""

from pydantic import BaseModel

from ..db.types import ShownStatus


class FeedDownloadCounts(BaseModel):
    """Per-status download counts for a single feed.

    Attributes:
        upcoming: Number of upcoming/scheduled downloads.
        queued: Number of queued downloads awaiting download.
        processing: Number of downloads held out of the RSS while they are
            processed.
        downloaded: Number of completed downloads currently available.
        error: Number of downloads in ERROR state.
        skipped: Number of skipped downloads.
        archived: Number of pruned/archived downloads.
    """

    upcoming: int = 0
    queued: int = 0
    processing: int = 0
    downloaded: int = 0
    error: int = 0
    skipped: int = 0
    archived: int = 0

    @classmethod
    def from_counts(cls, counts: dict[ShownStatus, int]) -> FeedDownloadCounts:
        """Build the counts from a feed's count of downloads in each shown status.

        Args:
            counts: How many downloads show each status; a status left out
                has none.

        Returns:
            The counts.
        """
        return cls(**{status.value.lower(): count for status, count in counts.items()})
