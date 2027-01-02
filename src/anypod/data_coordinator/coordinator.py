"""Main orchestrator for the work runs do on a feed.

This module defines the DataCoordinator class, which carries out each kind
of run (sync, import, retry, metadata refresh) as a sequence of phases:
enqueue, download (and convert, while an episode's media converts), prune,
and RSS generation. Every step is reported to the run's RunTracker as it
happens.
"""

from datetime import datetime
import logging

from ..config import FeedConfig
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import Download, DownloadStatus, Feed, QueueCause, RunPhase
from ..exceptions import (
    DatabaseOperationError,
    DownloadError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    EnqueueError,
    FeedNotFoundError,
    PruneError,
    RSSGenerationError,
    describe_error,
)
from ..rss import RSSFeedGenerator
from ..transcripts import TranscriptIndex
from .conversion_queue import ConversionQueue
from .downloader import Downloader
from .enqueuer import Enqueuer
from .pruner import Pruner
from .run_tracker import RunTracker
from .types import Refresh, StagedMedia

logger = logging.getLogger(__name__)


class DataCoordinator:
    """Carry out runs on a feed through the enqueue, download, prune and RSS phases.

    Each run method expects the caller to hold the feed lock and to finish
    the run afterwards; it records errors on the run and continues with the
    next phase where that still makes sense.

    Attributes:
        _enqueuer: Service for enqueueing new downloads from feed sources.
        _downloader: Service for downloading queued media files.
        _conversions: Takes over media whose conversion is slow.
        _pruner: Service for pruning old downloads based on retention policies.
        _rss_generator: Service for generating RSS feed XML.
        _download_db: Database manager for download record operations.
        _feed_db: Database manager for feed record operations.
        _transcript_index: The search index, asked to catch up whenever a
            feed's RSS is written, since its episodes or their transcripts
            may have changed.
    """

    def __init__(
        self,
        enqueuer: Enqueuer,
        downloader: Downloader,
        conversions: ConversionQueue,
        pruner: Pruner,
        rss_generator: RSSFeedGenerator,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        transcript_index: TranscriptIndex,
    ):
        self._enqueuer = enqueuer
        self._downloader = downloader
        self._conversions = conversions
        self._pruner = pruner
        self._rss_generator = rss_generator
        self._download_db = download_db
        self._feed_db = feed_db
        self._transcript_index = transcript_index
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
        fetch moves the cursor to where the next one must start; a failed one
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
            await self._feed_db.rewind_sync_cursor(feed_id, since, run.run_id)
        cursor = (await self._feed_db.get_feed_by_id(feed_id)).last_successful_sync

        try:
            result = await self._enqueuer.enqueue_new_downloads(
                feed_id, feed_config, cursor, run.run_id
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
        await self._feed_db.mark_sync_success(feed_id, result.sync_time, run.run_id)
        await run.record_sync_cursor(before=cursor, after=result.sync_time)

    async def _requeue(
        self, feed_id: str, run: RunTracker, download_ids: list[str] | None
    ) -> list[str]:
        """Queue downloads to be fetched again.

        A DOWNLOADED download is not queued: it stays DOWNLOADED, and in the
        feed, while its replacement is fetched, so a failed retry keeps it.

        Args:
            feed_id: The feed identifier.
            run: The run to record progress on.
            download_ids: These downloads, whatever their status; None for every
                download of the feed in ERROR.

        Returns:
            The DOWNLOADED downloads among ``download_ids``, to fetch again in place.

        Raises:
            DownloadNotFoundError: If one of ``download_ids`` does not exist.
            DatabaseOperationError: If the requeue fails.
        """
        await run.enter_phase(RunPhase.ENQUEUE)
        if download_ids is None:
            count = await self._download_db.requeue_downloads(
                feed_id,
                download_ids=None,
                from_status=DownloadStatus.ERROR,
                cause=QueueCause.RETRY,
                run_id=run.run_id,
            )
            await run.count(queued=count)
            return []

        redownload_ids: list[str] = []
        requeue_ids: list[str] = []
        for download_id in download_ids:
            download = await self._download_db.get_download_by_id(feed_id, download_id)
            if download.status == DownloadStatus.DOWNLOADED:
                redownload_ids.append(download_id)
            else:
                requeue_ids.append(download_id)
        count = await self._download_db.requeue_downloads(
            feed_id,
            requeue_ids,
            from_status=None,
            cause=QueueCause.RETRY,
            run_id=run.run_id,
        )
        await run.count(queued=count + len(redownload_ids))
        return redownload_ids

    async def _download(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        redownload_ids: list[str],
    ) -> list[tuple[str, str]]:
        """Download every ready queued download of the feed, one at a time.

        One whose conversion is slow is fetched and handed to the conversion
        queue, which the run does not wait for and counts as no download; one
        already there is not fetched again.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            redownload_ids: DOWNLOADED downloads to fetch again in place, after
                the queued ones.

        Returns:
            The media files the downloads superseded, as (download ID,
            extension), to delete once the RSS no longer links to them.

        Raises:
            DownloadNotFoundError: If a listed download is deleted meanwhile.
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If reading a download or the feed fails.
        """
        await run.enter_phase(RunPhase.DOWNLOAD)
        try:
            ready = await self._downloader.get_ready_downloads(feed_id, feed_config)
        except DownloadError as e:
            await run.record_error(e)
            ready = []

        superseded: list[tuple[str, str]] = []
        candidates = [(d.id, DownloadStatus.QUEUED) for d in ready] + [
            (download_id, DownloadStatus.DOWNLOADED) for download_id in redownload_ids
        ]
        candidates = [
            (download_id, expected)
            for download_id, expected in candidates
            if not self._conversions.holds(feed_id, download_id)
        ]
        if not candidates:
            return superseded
        feed = await self._feed_db.get_feed_by_id(feed_id)
        for download_id, expected in candidates:
            # A download removed or otherwise changed since the list was read,
            # such as during an earlier download of this run, is left alone.
            download = await self._download_db.get_download_by_id(feed_id, download_id)
            if download.status != expected:
                logger.info(
                    "Download changed status before its turn; not downloading it.",
                    extra={
                        "feed_id": feed_id,
                        "download_id": download.id,
                        "status": download.status,
                    },
                )
                continue
            await run.start_download(download)
            try:
                result = await self._downloader.download_one(
                    download, feed, feed_config, run
                )
            except DownloadError as e:
                await run.record_error(e, download_id=download.id)
                await run.count(failed=1)
            else:
                if isinstance(result, StagedMedia):
                    await self._conversions.add(result)
                elif result is not None:
                    await run.count(downloaded=1)
                    if result.superseded_media_ext is not None:
                        superseded.append((download.id, result.superseded_media_ext))
            # A failed conversion leaves the run in convert until its error is
            # recorded; the run is back in download once it leaves the episode.
            await run.enter_phase(RunPhase.DOWNLOAD)
            await run.end_download()
        return superseded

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
                feed_id, feed_config.keep_last, feed_config.since, run.run_id
            )
        except PruneError as e:
            logger.error("Prune phase failed.", extra={"feed_id": feed_id}, exc_info=e)
            await run.record_error(e)
            return
        await run.count(archived=archived_count)

    async def _generate_rss(self, feed_id: str, run: RunTracker) -> bool:
        """Write the feed's RSS from its downloads.

        Args:
            feed_id: The feed identifier.
            run: The run to record progress on.

        Returns:
            Whether the RSS was written.
        """
        await run.enter_phase(RunPhase.RSS)
        try:
            await self.regenerate_rss(feed_id)
        except (RSSGenerationError, FeedNotFoundError, DatabaseOperationError) as e:
            logger.error(
                "RSS generation phase failed.", extra={"feed_id": feed_id}, exc_info=e
            )
            await run.record_error(e)
            return False
        return True

    async def _download_prune_and_publish(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        redownload_ids: list[str],
    ) -> None:
        """Download, prune, write the RSS, then delete superseded media.

        A file a download superseded stays until the RSS that links to its
        replacement is written, so the published feed never links to a
        missing file. When the RSS cannot be written it stays on disk.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            redownload_ids: DOWNLOADED downloads to fetch again in place.
        """
        superseded = await self._download(feed_id, feed_config, run, redownload_ids)
        await self._prune(feed_id, feed_config, run)
        if not await self._generate_rss(feed_id, run):
            if superseded:
                logger.warning(
                    "RSS not written; superseded media files are kept.",
                    extra={"feed_id": feed_id, "superseded": superseded},
                )
            return
        for download_id, ext in superseded:
            await self._downloader.delete_media_file(feed_id, download_id, ext)

    async def regenerate_rss(self, feed_id: str) -> None:
        """Write the feed's RSS from its downloads and record when it was written.

        The search index is asked to catch up with the feed's downloads too, in the
        background, whether or not the RSS is written.

        Args:
            feed_id: The feed identifier.

        Raises:
            RSSGenerationError: If generating the RSS fails.
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If a database operation fails.
        """
        self._transcript_index.request_sync(feed_id)
        feed = await self._feed_db.get_feed_by_id(feed_id)
        await self._rss_generator.update_feed(feed_id, feed)
        await self._feed_db.mark_rss_generated(feed_id)

    async def release_held(self, feed_id: str | None) -> None:
        """Write the RSS of each feed that leaves out a download no longer held.

        A feed holds a new episode while it is processed; whatever ends that,
        an outcome of the transcription or editor queue, a change of
        ``editor``, or ``transcribe`` turned off, releases it at the
        feed's next RSS write, which this makes now. Each feed is written
        even when another's write fails.

        Args:
            feed_id: Only this feed; None for every feed.

        Raises:
            RSSGenerationError: If generating an RSS fails; the first such
                failure, once every feed was tried.
            FeedNotFoundError: If a feed is not in the database.
            DatabaseOperationError: If a database operation fails.
        """
        feeds = await self._rss_generator.feeds_to_release()
        failures: list[RSSGenerationError] = []
        for releasing in sorted(feeds if feed_id is None else feeds & {feed_id}):
            try:
                await self.regenerate_rss(releasing)
            except RSSGenerationError as e:
                logger.error(
                    "Could not write the RSS to release held episodes.",
                    extra={"feed_id": releasing},
                    exc_info=e,
                )
                failures.append(e)
        if failures:
            raise failures[0]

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
        await self._download_prune_and_publish(feed_id, feed_config, run, [])

    async def retry(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        download_ids: list[str] | None,
    ) -> None:
        """Fetch downloads again, then prune and write RSS.

        A DOWNLOADED download is fetched again in place and keeps its row and
        file if the fetch fails; any other is queued again.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            download_ids: These downloads, whatever their status; None for every
                download of the feed in ERROR.

        Raises:
            DatabaseOperationError: If the requeue fails.
        """
        redownload_ids = await self._requeue(feed_id, run, download_ids)
        await self._download_prune_and_publish(
            feed_id, feed_config, run, redownload_ids
        )

    async def add_download(
        self, feed_id: str, feed_config: FeedConfig, run: RunTracker
    ) -> None:
        """Download a download just added by URL, then prune and write RSS.

        The download is already stored as QUEUED when the run starts; this
        downloads every ready queued download of the feed, it included.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
        """
        await run.enter_phase(RunPhase.ENQUEUE)
        await run.count(queued=1)
        await self._download_prune_and_publish(feed_id, feed_config, run, [])

    async def _queue_chapters(
        self, feed_config: FeedConfig, download: Download
    ) -> str | None:
        """Queue one episode's chapters to be written again from its transcript.

        Returns:
            Why they were not queued, as the run records it; None when they were.
        """
        if not feed_config.transcribe:
            return (
                "The chapters were not written: this feed does not have transcribe on."
            )
        if download.status != DownloadStatus.DOWNLOADED:
            return (
                "The chapters were not written: this episode's media is not "
                f"stored. Its status is {download.status}."
            )
        if download.transcribed_at is None:
            return (
                "The chapters were not written: this server has not transcribed "
                "this episode. Ask for transcript instead, which also writes the "
                "chapters."
            )
        await self._download_db.queue_chapters(download.feed_id, [download.id])
        return None

    async def _queue_edit(
        self, feed_config: FeedConfig, download: Download
    ) -> str | None:
        """Queue one episode's transcript to be edited again; the edit's commit queues its chapters.

        Returns:
            Why it was not queued, as the run records it; None when it was.
        """
        if not feed_config.transcribe:
            return (
                "The transcript was not edited: this feed does not have transcribe on."
            )
        if download.status != DownloadStatus.DOWNLOADED:
            return (
                "The transcript was not edited: this episode's media is not "
                f"stored. Its status is {download.status}."
            )
        if download.transcribed_at is None:
            return (
                "The transcript was not edited: this server has not transcribed "
                "this episode. Ask for transcript instead, which also edits it."
            )
        await self._download_db.queue_edits(download.feed_id, [download.id])
        return None

    async def _refresh_from_source(
        self,
        feed: Feed,
        feed_config: FeedConfig,
        run: RunTracker,
        download: Download,
        what: frozenset[Refresh],
        redoing: bool,
        log_params: dict[str, str],
    ) -> None:
        """Re-fetch what ``what`` asks of the source for one download, recording what failed.

        Args:
            feed: The download's feed.
            feed_config: The feed's configuration.
            run: The run to record errors on.
            download: The download, as read when its refresh started.
            what: What the refresh redoes.
            redoing: Whether anypod is transcribing it again.
            log_params: The feed and download, for the log.
        """
        try:
            if Refresh.METADATA in what:
                (
                    updated,
                    changed_fields,
                    thumbnail_url_changed,
                    transcript_metadata_changed,
                ) = await self._enqueuer.refresh_metadata(
                    feed, feed_config, download, run.run_id
                )
            else:
                updated, changed_fields = download, []
                thumbnail_url_changed = transcript_metadata_changed = False
            (
                thumbnail_refreshed,
                transcript_refreshed,
            ) = await self._downloader.refresh_artifacts(
                download=updated,
                feed=feed,
                feed_config=feed_config,
                thumbnail_url_changed=thumbnail_url_changed,
                transcript_metadata_changed=transcript_metadata_changed,
                force_transcript=Refresh.TRANSCRIPT in what
                and not feed_config.transcribe,
            )
        except DownloadStatusChangedError:
            logger.info(
                "Download changed status while it was refreshed; left alone.",
                extra=log_params,
            )
            return
        except (EnqueueError, DownloadError) as e:
            await run.record_error(
                f"{describe_error(e)} The transcript is still being redone, "
                "from the stored media."
                if redoing
                else e,
                download_id=download.id,
            )
            await run.count(failed=1)
            return
        if thumbnail_refreshed is False:
            await run.record_error(
                "The new thumbnail could not be downloaded.",
                download_id=download.id,
            )
        if transcript_refreshed is False:
            await run.record_error(
                "The transcript could not be downloaded.",
                download_id=download.id,
            )
        logger.info(
            "Download metadata refreshed.",
            extra={**log_params, "updated_fields": changed_fields},
        )

    async def refresh_metadata(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        run: RunTracker,
        download_ids: list[str],
        what: frozenset[Refresh],
    ) -> None:
        """Refresh downloads without their media: their metadata, transcript, its edit or chapters, then write RSS.

        ``METADATA`` re-fetches what the source says: a changed thumbnail URL
        fetches the thumbnail again, changed transcript metadata fetches the
        source's captions, and a chapter list that changed in the description
        of an episode that has chapters, or waits for them, has them written
        again.
        ``TRANSCRIPT`` on a feed that transcribes queues the episode to be
        transcribed again from its stored media, which also edits it and
        writes its chapters, even when its metadata cannot be refreshed; on
        any other feed it fetches the source's captions again. ``EDIT``
        queues anypod's transcript to be edited again, whether its last edit
        failed or not; an edit that commits has its chapters written again,
        and one that fails leaves them as they are.
        ``CHAPTERS`` queues the chapters to be written from the transcript
        as it stands.
        The run's errors say what could not be done and why. The downloads
        keep their status and media files; one whose status changes during
        its refresh, such as by being removed, is left as it is.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration.
            run: The run to record progress on.
            download_ids: The downloads to refresh.
            what: What to redo for each.
        """
        transcribes = feed_config.transcribe
        fetch_captions = Refresh.TRANSCRIPT in what and not transcribes
        await run.enter_phase(RunPhase.DOWNLOAD)
        feed: Feed | None = None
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

            # Transcribing again needs only the media, so it is queued even
            # when the source can no longer be read.
            redoing = False
            if Refresh.TRANSCRIPT in what and transcribes:
                redoing = bool(
                    await self._download_db.queue_transcriptions(feed_id, [download_id])
                )
                if not redoing:
                    await run.record_error(
                        "The transcript was not redone: this episode's media is "
                        f"not stored. Its status is {download.status}.",
                        download_id=download_id,
                    )
            await run.start_download(download)
            if Refresh.METADATA in what or fetch_captions:
                if feed is None:
                    feed = await self._feed_db.get_feed_by_id(feed_id)
                await self._refresh_from_source(
                    feed, feed_config, run, download, what, redoing, log_params
                )
            # After the metadata, so the edit and the chapters read the
            # description it stored. A transcript redone is edited and has
            # its chapters written once it is stored, and an edit's commit
            # queues the chapters.
            refused = None
            if not redoing and Refresh.EDIT in what:
                refused = await self._queue_edit(feed_config, download)
            elif not redoing and Refresh.CHAPTERS in what:
                refused = await self._queue_chapters(feed_config, download)
            if refused is not None:
                await run.record_error(refused, download_id=download_id)
            await run.end_download()

        await self._generate_rss(feed_id, run)
