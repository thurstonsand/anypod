"""Shared feed listing query logic for the public listings and the admin API.

Provides a single query flow for listing feeds from SQLite so the public HTML
listings and the admin feed listing stay consistent and only differ in
filtering and output formatting.
"""

from datetime import datetime

from pydantic import BaseModel

from ..db import FeedDatabase
from ..db.types import ShownStatus, SourceType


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


class FeedSummary(BaseModel):
    """Structured summary of a feed for public and admin listing endpoints.

    Attributes:
        id: Unique feed identifier.
        title: Human-readable feed title, if known.
        is_enabled: Whether the feed is currently enabled.
        source_type: Categorized feed source type.
        source_url: Configured source URL, or None for manual feeds.
        last_successful_sync: Timestamp of last successful sync.
        last_failed_sync: Timestamp of last failed sync, if any.
        consecutive_failures: Count of consecutive sync failures.
        last_rss_generation: Timestamp of last RSS generation, if any.
        total_downloads: Total downloaded items recorded for the feed.
    """

    id: str
    title: str | None
    is_enabled: bool
    source_type: SourceType
    source_url: str | None
    last_successful_sync: datetime
    last_failed_sync: datetime | None
    consecutive_failures: int
    last_rss_generation: datetime | None
    total_downloads: int


async def list_feeds(
    feed_db: FeedDatabase,
    *,
    enabled_only: bool = False,
) -> list[FeedSummary]:
    """Query feeds from the database.

    Args:
        feed_db: Feed database instance.
        enabled_only: If True, return only enabled feeds (for public routes).

    Returns:
        Ordered list of FeedSummary records.

    Raises:
        DatabaseOperationError: If database queries fail.
    """
    feeds = await feed_db.get_feeds(enabled=True if enabled_only else None)
    return [
        FeedSummary(
            id=feed.id,
            title=feed.title,
            is_enabled=feed.is_enabled,
            source_type=feed.source_type,
            source_url=feed.source_url,
            last_successful_sync=feed.last_successful_sync,
            last_failed_sync=feed.last_failed_sync,
            consecutive_failures=feed.consecutive_failures,
            last_rss_generation=feed.last_rss_generation,
            total_downloads=feed.total_downloads,
        )
        for feed in feeds
    ]
