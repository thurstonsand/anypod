"""Main orchestrator for the work runs do on a feed.

This module defines the DataCoordinator class, which carries out each kind
of run (sync, import, retry, metadata refresh) as a sequence of phases:
enqueue, download, prune, and RSS generation. Every step is reported to the
run's RunTracker as it happens.
"""

from datetime import datetime
import logging
from pathlib import Path

from ..config import FeedConfig
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import Download, DownloadStatus, RunPhase
from ..exceptions import (
    DatabaseOperationError,
    DownloadError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    EnqueueError,
    FeedNotFoundError,
    PruneError,
    RSSGenerationError,
)
from ..rss import RSSFeedGenerator
from .downloader import Downloader
from .enqueuer import Enqueuer
from .pruner import Pruner
from .run_tracker import RunTracker

logger = logging.getLogger(__name__)


class DataCoordinator:
    """Carry out runs on a feed through the enqueue, download, prune and RSS phases.

    Each run method expects the caller to hold the feed lock and to finish
    the run afterwards; it records errors on the run and continues with the
    next phase where that still makes sense.

    Attributes:
        _enqueuer: Service for enqueueing new downloads from feed sources.
        _downloader: Service for downloading queued media files.
        _pruner: Service for pruning old downloads based on retention policies.
        _rss_generator: Service for generating RSS feed XML.
        _download_db: Database manager for download record operations.
        _feed_db: Database manager for feed record operations.
        _cookies_path: Path to cookies.txt file for yt-dlp authentication.
    """

    def __init__(
        self,
        enqueuer: Enqueuer,
        downloader: Downloader,
        pruner: Pruner,
        rss_generator: RSSFeedGenerator,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        cookies_path: Path | None = None,
    ):
        self._enqueuer = enqueuer
        self._downloader = downloader
        self._pruner = pruner
        self._rss_generator = rss_generator
        self._download_db = download_db
        self._feed_db = feed_db
        self._cookies_path = cookies_path
        logger.debug("DataCoordinator initialized.")

    async def _enqueue_from_source(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        since: datetime | None,
    ) -> None:
        """Fetch the feed's new entries from its source and queue them.

        Rewinds the sync cursor to ``since`` first when given. A successful
        fetch moves the cursor to the time the fetch started; a failed one
        counts as a sync failure on the feed.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            since: Rewind the sync cursor to this time first; None keeps it.

        Raises:
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If reading or updating the feed fails.
        """
        await run.enter_phase(RunPhase.ENQUEUE)
        if since is not None:
            await self._feed_db.rewind_sync_cursor(feed_id, since)
        cursor = (await self._feed_db.get_feed_by_id(feed_id)).last_successful_sync

        try:
            result = await self._enqueuer.enqueue_new_downloads(
                feed_id, feed_config, cursor, self._cookies_path
            )
        except EnqueueError as e:
            logger.error(
                "Enqueue phase failed.", extra={"feed_id": feed_id}, exc_info=e
            )
            await run.record_error(e)
            await run.record_sync_cursor(before=cursor, after=None)
            await self._feed_db.mark_sync_failure(feed_id)
            return

        await run.count(seen=result.seen, queued=result.queued)
        await self._feed_db.mark_sync_success(feed_id, result.sync_time)
        await run.record_sync_cursor(before=cursor, after=result.sync_time)

    async def _requeue(
        self, feed_id: str, run: RunTracker, download_ids: list[str] | None
    ) -> None:
        """Queue downloads to be fetched again.

        Args:
            feed_id: The feed identifier.
            run: The run to record progress on.
            download_ids: These downloads, whatever their status; None for every
                download of the feed in ERROR.

        Raises:
            DatabaseOperationError: If the requeue fails.
        """
        await run.enter_phase(RunPhase.ENQUEUE)
        if download_ids is None:
            count = await self._download_db.requeue_downloads(
                feed_id, download_ids=None, from_status=DownloadStatus.ERROR
            )
        else:
            count = await self._download_db.requeue_downloads(feed_id, download_ids)
        await run.count(queued=count)

    async def _queue_added_download(
        self, feed_id: str, download: Download, run: RunTracker
    ) -> None:
        """Store a download added by URL and queue it unless it is already downloaded.

        Args:
            feed_id: The feed identifier.
            download: The download built from the URL's metadata.
            run: The run to record progress on.

        Raises:
            DatabaseOperationError: If a database operation fails.
        """
        await run.enter_phase(RunPhase.ENQUEUE)
        log_params = {"feed_id": feed_id, "download_id": download.id}
        try:
            existing = await self._download_db.get_download_by_id(feed_id, download.id)
        except DownloadNotFoundError:
            await self._download_db.upsert_download(download)
            await run.count(queued=1)
            logger.info("Added download queued.", extra=log_params)
            return

        if existing.status == DownloadStatus.DOWNLOADED:
            logger.info("Added download is already downloaded.", extra=log_params)
            return

        download.status = existing.status
        await self._download_db.upsert_download(download)
        await self._download_db.requeue_downloads(feed_id, download.id)
        await run.count(queued=1)
        logger.info(
            "Added download requeued.",
            extra={**log_params, "from_status": existing.status.value},
        )

    async def _download(
        self, feed_id: str, feed_config: FeedConfig, run: RunTracker
    ) -> None:
        """Download every ready queued download of the feed, one at a time.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.

        Raises:
            DownloadNotFoundError: If a listed download is deleted meanwhile.
            DatabaseOperationError: If reading a download fails.
        """
        await run.enter_phase(RunPhase.DOWNLOAD)
        try:
            ready = await self._downloader.get_ready_downloads(feed_id, feed_config)
        except DownloadError as e:
            await run.record_error(e)
            return

        for listed in ready:
            # A download removed or otherwise changed since the list was read,
            # such as during an earlier download of this run, is left alone.
            download = await self._download_db.get_download_by_id(feed_id, listed.id)
            if download.status != DownloadStatus.QUEUED:
                logger.info(
                    "Download is no longer queued; not downloading it.",
                    extra={
                        "feed_id": feed_id,
                        "download_id": download.id,
                        "status": download.status,
                    },
                )
                continue
            await run.start_download(download)
            try:
                downloaded = await self._downloader.download_one(
                    download, feed_config, self._cookies_path
                )
            except DownloadError as e:
                await run.record_error(e, download_id=download.id)
                await run.count(failed=1)
            else:
                await run.count(downloaded=int(downloaded))
            await run.end_download()

    async def _prune(
        self, feed_id: str, feed_config: FeedConfig, run: RunTracker
    ) -> None:
        """Archive downloads that fall outside the feed's keep_last or since.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
        """
        await run.enter_phase(RunPhase.PRUNE)
        try:
            archived_count, _ = await self._pruner.prune_feed_downloads(
                feed_id, feed_config.keep_last, feed_config.since
            )
        except PruneError as e:
            logger.error("Prune phase failed.", extra={"feed_id": feed_id}, exc_info=e)
            await run.record_error(e)
            return
        await run.count(archived=archived_count)

    async def _generate_rss(self, feed_id: str, run: RunTracker) -> None:
        """Write the feed's RSS from its downloads.

        Args:
            feed_id: The feed identifier.
            run: The run to record progress on.
        """
        await run.enter_phase(RunPhase.RSS)
        try:
            await self.regenerate_rss(feed_id)
        except (RSSGenerationError, FeedNotFoundError, DatabaseOperationError) as e:
            logger.error(
                "RSS generation phase failed.", extra={"feed_id": feed_id}, exc_info=e
            )
            await run.record_error(e)

    async def regenerate_rss(self, feed_id: str) -> None:
        """Write the feed's RSS from its downloads and record when it was written.

        Args:
            feed_id: The feed identifier.

        Raises:
            RSSGenerationError: If generating the RSS fails.
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If a database operation fails.
        """
        feed = await self._feed_db.get_feed_by_id(feed_id)
        await self._rss_generator.update_feed(feed_id, feed)
        await self._feed_db.mark_rss_generated(feed_id)

    async def sync(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        since: datetime | None,
    ) -> None:
        """Sync a feed: fetch and queue new entries, download, prune, write RSS.

        Each phase runs even when an earlier one failed, so a failed fetch
        still downloads what is already queued and rewrites the RSS.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            since: Rewind the sync cursor to this time first; None keeps it.

        Raises:
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If reading or updating the feed fails.
        """
        await self._enqueue_from_source(feed_id, feed_config, run, since)
        await self._download(feed_id, feed_config, run)
        await self._prune(feed_id, feed_config, run)
        await self._generate_rss(feed_id, run)

    async def retry(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        download_ids: list[str] | None,
    ) -> None:
        """Queue downloads again, then download, prune and write RSS.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            download_ids: These downloads, whatever their status; None for every
                download of the feed in ERROR.

        Raises:
            DatabaseOperationError: If the requeue fails.
        """
        await self._requeue(feed_id, run, download_ids)
        await self._download(feed_id, feed_config, run)
        await self._prune(feed_id, feed_config, run)
        await self._generate_rss(feed_id, run)

    async def add_download(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        download: Download,
    ) -> None:
        """Store a download added by URL, then download, prune and write RSS.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            download: The download built from the URL's metadata.

        Raises:
            DatabaseOperationError: If storing the download fails.
        """
        await self._queue_added_download(feed_id, download, run)
        await self._download(feed_id, feed_config, run)
        await self._prune(feed_id, feed_config, run)
        await self._generate_rss(feed_id, run)

    async def refresh_metadata(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        download_ids: list[str],
        include_transcript: bool,
    ) -> None:
        """Re-fetch downloads' metadata without their media, then write RSS.

        A changed thumbnail URL fetches the thumbnail again, and changed
        transcript metadata, or ``include_transcript``, fetches the transcript.
        The downloads keep their status and media files; one whose status
        changes during its refresh, such as by being removed, is left as it is.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            download_ids: The downloads to refresh.
            include_transcript: Fetch each transcript even if its metadata is unchanged.
        """
        await run.enter_phase(RunPhase.DOWNLOAD)
        for download_id in download_ids:
            log_params = {"feed_id": feed_id, "download_id": download_id}
            try:
                download = await self._download_db.get_download_by_id(
                    feed_id, download_id
                )
            except DownloadNotFoundError as e:
                await run.record_error(e, download_id=download_id)
                await run.count(failed=1)
                continue

            await run.start_download(download)
            try:
                (
                    updated_download,
                    changed_fields,
                    thumbnail_url_changed,
                    transcript_metadata_changed,
                ) = await self._enqueuer.refresh_metadata(
                    existing_download=download,
                    yt_args=feed_config.yt_args,
                    transcript_lang=feed_config.transcript_lang,
                    transcript_source_priority=feed_config.transcript_source_priority,
                    cookies_path=self._cookies_path,
                )
                (
                    _,
                    thumbnail_refreshed,
                    transcript_refreshed,
                ) = await self._downloader.refresh_artifacts(
                    download=updated_download,
                    feed_config=feed_config,
                    thumbnail_url_changed=thumbnail_url_changed,
                    transcript_metadata_changed=transcript_metadata_changed,
                    force_transcript=include_transcript,
                    cookies_path=self._cookies_path,
                )
            except DownloadStatusChangedError:
                logger.info(
                    "Download changed status while it was refreshed; left alone.",
                    extra=log_params,
                )
            except (EnqueueError, DownloadError) as e:
                await run.record_error(e, download_id=download_id)
                await run.count(failed=1)
            else:
                if thumbnail_refreshed is False:
                    await run.record_error(
                        "The new thumbnail could not be downloaded.",
                        download_id=download_id,
                    )
                if transcript_refreshed is False:
                    await run.record_error(
                        "The transcript could not be downloaded.",
                        download_id=download_id,
                    )
                logger.info(
                    "Download metadata refreshed.",
                    extra={**log_params, "updated_fields": changed_fields},
                )
            await run.end_download()

        await self._generate_rss(feed_id, run)
