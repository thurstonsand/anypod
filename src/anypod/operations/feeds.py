"""Feed-level admin operations: list feeds, process a feed now, reset its sync time."""

from datetime import datetime
import logging

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase
from ..manual_feed_runner import ManualFeedRunner
from .feed_checks import require_enabled_feed
from .feed_listing import FeedSummary, list_feeds

logger = logging.getLogger(__name__)


class FeedListResponse(BaseModel):
    """Response model for listing all feeds with status and download counts.

    Attributes:
        feeds: Ordered list of feed summaries.
    """

    feeds: list[FeedSummary]


class ListFeeds:
    """List every feed in the database, enabled or not, with download counts.

    Attributes:
        _feed_db: Feed database.
        _download_db: Download database.
    """

    def __init__(self, feed_db: FeedDatabase, download_db: DownloadDatabase) -> None:
        self._feed_db = feed_db
        self._download_db = download_db

    async def __call__(self) -> FeedListResponse:
        """List all feeds with sync state and per-status download counts.

        Returns:
            Summaries of every feed in the database.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        logger.debug("Admin feed list request received.")
        feeds = await list_feeds(self._feed_db, self._download_db, enabled_only=False)
        return FeedListResponse(feeds=feeds)


class RefreshFeedResponse(BaseModel):
    """Response model for manually triggering feed processing.

    Attributes:
        feed_id: The feed identifier.
        message: Human-readable status message.
    """

    feed_id: str
    message: str


class RefreshFeed:
    """Trigger a feed's processing outside its normal schedule.

    Processing (enqueue, download, prune, RSS) runs in the background. Works
    for both scheduled and manual feeds.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _manual_feed_runner: Background runner for feed processing.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        manual_feed_runner: ManualFeedRunner,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._manual_feed_runner = manual_feed_runner

    async def __call__(self, feed_id: str) -> RefreshFeedResponse:
        """Queue background processing for the feed.

        Args:
            feed_id: The feed identifier.

        Returns:
            Confirmation that processing was triggered.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedDisabledError: If the feed is disabled.
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If the database query fails.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Admin refresh request received.", extra=log_params)

        require_enabled_feed(self._config_store, feed_id)
        await self._feed_db.get_feed_by_id(feed_id)
        await self._manual_feed_runner.trigger(feed_id)

        logger.info("Feed refresh triggered.", extra=log_params)
        return RefreshFeedResponse(
            feed_id=feed_id,
            message="Feed processing triggered",
        )


class ResetSyncResponse(BaseModel):
    """Response model for resetting a feed's last_successful_sync timestamp.

    Attributes:
        feed_id: The feed identifier.
        sync_time: The timestamp that was set.
    """

    feed_id: str
    sync_time: datetime


class ResetSync:
    """Set a feed's last successful sync time so the next sync rediscovers later content.

    Also resets the feed's consecutive failure count to 0.

    Attributes:
        _feed_db: Feed database.
    """

    def __init__(self, feed_db: FeedDatabase) -> None:
        self._feed_db = feed_db

    async def __call__(self, feed_id: str, sync_time: datetime) -> ResetSyncResponse:
        """Set the feed's last successful sync time.

        Args:
            feed_id: The feed identifier.
            sync_time: Timezone-aware timestamp to store as the last successful sync.

        Returns:
            The feed and the timestamp that was set.

        Raises:
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If the database update fails.
        """
        log_params = {"feed_id": feed_id, "sync_time": sync_time.isoformat()}
        logger.debug("Admin reset-sync request received.", extra=log_params)

        await self._feed_db.mark_sync_success(feed_id, sync_time=sync_time)

        logger.info("Reset sync timestamp for feed.", extra=log_params)
        return ResetSyncResponse(feed_id=feed_id, sync_time=sync_time)
