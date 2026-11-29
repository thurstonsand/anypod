"""Manual submission: add one video URL to a manual feed."""

import logging
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import DownloadStatus
from ..exceptions import DownloadNotFoundError, FeedNotManualError
from ..manual_feed_runner import ManualFeedRunner
from ..manual_submission_service import ManualSubmissionService
from .feed_checks import require_enabled_feed

logger = logging.getLogger(__name__)


class ManualDownloadResponse(BaseModel):
    """Response schema for manual video submissions."""

    feed_id: str
    download_id: str
    status: DownloadStatus
    new: bool
    message: str


class SubmitDownload:
    """Add a video URL to a manual feed and queue it for download.

    A URL already in the feed is not added twice: a downloaded one is left
    as it is, and one in any other status is requeued.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _manual_submission_service: Fetches the submission's metadata.
        _manual_feed_runner: Background runner for feed processing.
        _cookies_path: Optional cookies file for yt-dlp authentication.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        manual_submission_service: ManualSubmissionService,
        manual_feed_runner: ManualFeedRunner,
        cookies_path: Path | None,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._manual_submission_service = manual_submission_service
        self._manual_feed_runner = manual_feed_runner
        self._cookies_path = cookies_path

    async def __call__(self, feed_id: str, url: str) -> ManualDownloadResponse:
        """Store the URL's download and trigger processing when it needs downloading.

        Args:
            feed_id: The manual feed's identifier.
            url: Video URL supported by yt-dlp.

        Returns:
            The download, its status, and whether it is new to the feed.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedDisabledError: If the feed is disabled.
            FeedNotManualError: If the feed is not a manual feed.
            FeedNotFoundError: If the feed is not in the database.
            ManualSubmissionUnavailableError: If the URL is not yet downloadable.
            ManualSubmissionError: If yt-dlp cannot process the URL.
            DatabaseOperationError: If a database operation fails.
        """
        log_params: dict[str, Any] = {"feed_id": feed_id, "url": url}
        feed_config = require_enabled_feed(self._config_store, feed_id)
        if not feed_config.is_manual:
            raise FeedNotManualError(
                "Feed does not accept manual submissions.", feed_id=feed_id
            )
        await self._feed_db.get_feed_by_id(feed_id)

        download = await self._manual_submission_service.fetch_submission_download(
            feed_id=feed_id,
            feed_config=feed_config,
            url=url,
            cookies_path=self._cookies_path,
        )

        try:
            existing_download = await self._download_db.get_download_by_id(
                feed_id, download.id
            )
        except DownloadNotFoundError:
            is_new = True
            existing_status = None
        else:
            is_new = False
            existing_status = existing_download.status
            download.status = existing_status

        await self._download_db.upsert_download(download)

        match existing_status:
            case None:
                final_status = DownloadStatus.QUEUED
                message = "Download queued"
                should_trigger = True
                logger.info(
                    "Manual submission queued.",
                    extra={**log_params, "download_id": download.id},
                )
            case DownloadStatus.DOWNLOADED:
                final_status = DownloadStatus.DOWNLOADED
                message = "Download already completed"
                should_trigger = False
                logger.info(
                    "Manual submission already downloaded.",
                    extra={**log_params, "download_id": download.id},
                )
            case _:
                await self._download_db.requeue_downloads(
                    feed_id=feed_id,
                    download_ids=download.id,
                )
                final_status = DownloadStatus.QUEUED
                message = "Existing download requeued"
                should_trigger = True
                logger.info(
                    "Manual submission requeued existing download.",
                    extra={
                        **log_params,
                        "download_id": download.id,
                        "from_status": existing_status.value,
                    },
                )

        if should_trigger:
            await self._manual_feed_runner.trigger(feed_id)

        return ManualDownloadResponse(
            feed_id=feed_id,
            download_id=download.id,
            status=final_status,
            new=is_new,
            message=message,
        )
