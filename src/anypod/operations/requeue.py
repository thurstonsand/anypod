"""Requeue operations: send failed downloads back through the download pipeline."""

import logging

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import DownloadStatus
from ..exceptions import DownloadStatusError
from ..manual_feed_runner import ManualFeedRunner
from .feed_checks import require_enabled_feed

logger = logging.getLogger(__name__)


class RequeueResponse(BaseModel):
    """Response model for requeue operations.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier (for download-level requeue), or None.
        requeue_count: Number of downloads transitioned from ERROR to QUEUED.
    """

    feed_id: str
    download_id: str | None = None
    requeue_count: int


class RequeueErrorDownloads:
    """Requeue every ERROR download of a feed and trigger processing.

    Idempotent: a feed without ERROR downloads requeues nothing and is not
    processed.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _manual_feed_runner: Background runner for feed processing.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        manual_feed_runner: ManualFeedRunner,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._manual_feed_runner = manual_feed_runner

    async def __call__(self, feed_id: str) -> RequeueResponse:
        """Requeue the feed's ERROR downloads.

        Args:
            feed_id: The feed identifier.

        Returns:
            The feed and the number of downloads requeued.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedDisabledError: If the feed is disabled.
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If a database operation fails.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Admin requeue request received.", extra=log_params)

        require_enabled_feed(self._config_store, feed_id)
        await self._feed_db.get_feed_by_id(feed_id)
        count = await self._download_db.requeue_downloads(
            feed_id=feed_id,
            download_ids=None,
            from_status=DownloadStatus.ERROR,
        )
        if count > 0:
            await self._manual_feed_runner.trigger(feed_id)

        logger.info(
            "Requeued errors for feed.", extra={**log_params, "requeue_count": count}
        )
        return RequeueResponse(feed_id=feed_id, requeue_count=count)


class RequeueDownload:
    """Requeue one ERROR download and trigger processing.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _manual_feed_runner: Background runner for feed processing.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        manual_feed_runner: ManualFeedRunner,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._manual_feed_runner = manual_feed_runner

    async def __call__(self, feed_id: str, download_id: str) -> RequeueResponse:
        """Requeue the download, which must be in ERROR status.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.

        Returns:
            The feed, the download, and the number of downloads requeued.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedDisabledError: If the feed is disabled.
            FeedNotFoundError: If the feed is not in the database.
            DownloadNotFoundError: If the download does not exist.
            DownloadStatusError: If the download is not in ERROR status.
            DatabaseOperationError: If a database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Admin download requeue request received.", extra=log_params)

        require_enabled_feed(self._config_store, feed_id)
        await self._feed_db.get_feed_by_id(feed_id)
        download = await self._download_db.get_download_by_id(feed_id, download_id)
        if download.status != DownloadStatus.ERROR:
            raise DownloadStatusError(
                "Download is not in ERROR status.",
                feed_id=feed_id,
                download_id=download_id,
                status=download.status.value,
            )

        count = await self._download_db.requeue_downloads(
            feed_id=feed_id,
            download_ids=download_id,
            from_status=DownloadStatus.ERROR,
        )
        if count > 0:
            await self._manual_feed_runner.trigger(feed_id)

        logger.info("Requeued download.", extra={**log_params, "requeue_count": count})
        return RequeueResponse(
            feed_id=feed_id, download_id=download_id, requeue_count=count
        )
