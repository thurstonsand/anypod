"""Operations that start runs on a feed, and the operations that read runs.

Each operation that starts a run checks its request, starts the run, and
holds for up to ``wait_seconds`` for it to finish before returning it in
whatever state it reached.
"""

from datetime import UTC, date, datetime, time
import logging

from pydantic import BaseModel

from ..config import ConfigStore
from ..data_coordinator.types import Refresh
from ..db import DownloadDatabase, EventDatabase, FeedDatabase, RunDatabase
from ..db.types import (
    DownloadStatus,
    QueueCause,
    RunKind,
    RunStatus,
    RunTrigger,
    SourceType,
)
from ..exceptions import (
    InvalidArgumentsError,
    ManualSubmissionUnavailableError,
    ManualSubmissionUnsupportedURLError,
    OperationRefusedError,
    RunNotFoundError,
    UnknownRunError,
)
from ..manual_submission_service import ManualSubmissionService
from ..run_manager import RunManager
from .feed_checks import (
    refusals_recorded,
    require_downloads,
    require_known_feed,
    require_runnable_feed,
)
from .run_result import RunResult, run_result, run_results

logger = logging.getLogger(__name__)


class SyncFeed:
    """Sync a feed now: fetch and download its new entries from the source.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _event_db: Event database.
        _run_manager: Starts and executes runs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        event_db: EventDatabase,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._event_db = event_db
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        since: date | None,
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> RunResult:
        """Start a sync, rewinding the sync cursor to ``since`` first when given.

        Args:
            feed_id: The feed to sync.
            since: Move the sync cursor back to the start of this day (UTC) first,
                so entries uploaded on or after it are reconsidered.
            trigger: What asked for the sync.
            wait_seconds: Seconds to hold for the run to finish.

        Returns:
            The sync run.

        Raises:
            UnknownFeedError: If the configuration does not define the feed.
            OperationRefusedError: If the feed cannot sync now, or ``since`` is
                after the sync cursor or given for a manual feed.
            DatabaseOperationError: If a database operation fails.
        """
        async with refusals_recorded(self._event_db, feed_id, "sync_feed", None):
            feed_config, feed = await require_runnable_feed(
                self._config_store, self._feed_db, self._run_manager, feed_id
            )
            cursor: datetime | None = None
            if since is not None:
                if feed_config.is_manual:
                    raise OperationRefusedError(
                        f'Feed "{feed_id}" is manual and has no sync cursor. Omit since.'
                    )
                if feed is None:
                    raise OperationRefusedError(
                        f'Feed "{feed_id}" has no sync cursor yet, because its '
                        "config has never applied. Omit since."
                    )
                cursor = datetime.combine(since, time.min, tzinfo=UTC)
                if cursor > feed.last_successful_sync:
                    raise OperationRefusedError(
                        f"since is {since.isoformat()}, after the sync cursor "
                        f"{feed.last_successful_sync.date().isoformat()}; since can "
                        "only move the cursor back. Omit since to sync from the cursor."
                    )

        run = await self._run_manager.start_sync(feed_id, trigger, since=cursor)
        return await run_result(
            self._event_db,
            await self._run_manager.wait(run.id, wait_seconds),
            self._run_manager.running_id,
        )


class RetryDownloads:
    """Queue downloads to be fetched again, and fetch them.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _event_db: Event database.
        _run_manager: Starts and executes runs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        event_db: EventDatabase,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._event_db = event_db
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        download_ids: list[str] | None,
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> RunResult:
        """Start a retry of the named downloads, or of every download in ERROR.

        Named downloads are queued whatever their status, so a retry also
        replaces a downloaded file or restores a removed or archived download.

        Args:
            feed_id: The feed whose downloads to retry.
            download_ids: The downloads to retry; None for every download in ERROR.
            trigger: What asked for the retry.
            wait_seconds: Seconds to hold for the run to finish.

        Returns:
            The retry run.

        Raises:
            InvalidArgumentsError: If ``download_ids`` is empty.
            UnknownFeedError: If the configuration does not define the feed.
            UnknownDownloadError: If a named download does not exist.
            OperationRefusedError: If the feed cannot run now.
            DatabaseOperationError: If a database operation fails.
        """
        if download_ids == []:
            raise InvalidArgumentsError(
                "download_ids has 0 items; the minimum is 1. Omit it to retry "
                "every download in ERROR."
            )
        async with refusals_recorded(self._event_db, feed_id, "retry_downloads", None):
            await require_runnable_feed(
                self._config_store, self._feed_db, self._run_manager, feed_id
            )
            unique_ids = (
                None if download_ids is None else list(dict.fromkeys(download_ids))
            )
            if unique_ids is not None:
                await require_downloads(self._download_db, feed_id, unique_ids)

        run = await self._run_manager.start_retry(feed_id, trigger, unique_ids)
        return await run_result(
            self._event_db,
            await self._run_manager.wait(run.id, wait_seconds),
            self._run_manager.running_id,
        )


class RefreshMetadata:
    """Refresh downloads without downloading their media again: metadata, transcript, its edit or chapters.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _event_db: Event database.
        _run_manager: Starts and executes runs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        event_db: EventDatabase,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._event_db = event_db
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        download_ids: list[str] | None,
        what: frozenset[Refresh],
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> RunResult:
        """Start a refresh of the named downloads, or of every download in DOWNLOADED.

        Args:
            feed_id: The feed whose downloads to refresh.
            download_ids: The downloads to refresh; None for every download
                in DOWNLOADED.
            what: What to redo for each.
            trigger: What asked for the refresh.
            wait_seconds: Seconds to hold for the run to finish.

        Returns:
            The refresh run.

        Raises:
            InvalidArgumentsError: If ``download_ids`` is empty.
            UnknownFeedError: If the configuration does not define the feed.
            UnknownDownloadError: If a named download does not exist.
            OperationRefusedError: If the feed cannot run now, or ``what``
                asks for an edit with no ``editor_model`` set.
            DatabaseOperationError: If a database operation fails.
        """
        if download_ids == []:
            raise InvalidArgumentsError("download_ids has 0 items; the minimum is 1.")
        async with refusals_recorded(self._event_db, feed_id, "refresh_metadata", None):
            await require_runnable_feed(
                self._config_store, self._feed_db, self._run_manager, feed_id
            )
            if (
                Refresh.EDIT in what
                and self._config_store.settings.editor_model is None
            ):
                raise OperationRefusedError(
                    "No `editor_model` is set, so nothing was queued."
                )
            if download_ids is None:
                unique_ids = await self._download_db.get_download_ids_by_status(
                    feed_id, DownloadStatus.DOWNLOADED
                )
            else:
                unique_ids = list(dict.fromkeys(download_ids))
                await require_downloads(self._download_db, feed_id, unique_ids)

        run = await self._run_manager.start_refresh_metadata(
            feed_id, trigger, unique_ids, what
        )
        return await run_result(
            self._event_db,
            await self._run_manager.wait(run.id, wait_seconds),
            self._run_manager.running_id,
        )


class AddDownloadResult(RunResult):
    """The import run, with the download the URL resolved to.

    Attributes:
        download_id: The download the URL resolved to.
        new: Whether the feed did not have this download before.
    """

    download_id: str
    new: bool


class AddDownload:
    """Add one video or post to a feed by URL and download it.

    The URL's metadata is fetched before the run starts, so a URL yt-dlp
    cannot read is refused at once. A download the feed already has, in any
    status, is left exactly as it is and the import ends at once; retrying
    it is what queues it again.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _event_db: Event database.
        _manual_submission_service: Fetches the URL's metadata.
        _run_manager: Starts and executes runs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        event_db: EventDatabase,
        manual_submission_service: ManualSubmissionService,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._event_db = event_db
        self._manual_submission_service = manual_submission_service
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        url: str,
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> AddDownloadResult:
        """Start an import of the URL into the feed.

        Args:
            feed_id: The feed receiving the download.
            url: URL of one video or post that yt-dlp supports.
            trigger: What asked for the import.
            wait_seconds: Seconds to hold for the run to finish.

        Returns:
            The import run, the download ID, and whether the download is new.

        Raises:
            UnknownFeedError: If the configuration does not define the feed.
            OperationRefusedError: If the feed cannot run now, is a podcast
                feed, or the URL cannot be read or is not downloadable yet.
            DatabaseOperationError: If a database operation fails.
        """
        async with refusals_recorded(self._event_db, feed_id, "add_download", url):
            feed_config, feed = await require_runnable_feed(
                self._config_store, self._feed_db, self._run_manager, feed_id
            )
            if feed is None:
                raise OperationRefusedError(
                    f'Feed "{feed_id}" has never taken its config, so it cannot '
                    "hold downloads yet. Call sync_feed to apply it, then add the "
                    "URL again."
                )
            if feed.source_type == SourceType.PODCAST:
                raise OperationRefusedError(
                    f'Feed "{feed_id}" is a podcast feed: its episodes come only '
                    "from its url."
                )
            try:
                download = (
                    await self._manual_submission_service.fetch_submission_download(
                        feed=feed,
                        feed_config=feed_config,
                        url=url,
                    )
                )
            except ManualSubmissionUnsupportedURLError as e:
                logger.warning(
                    "Added URL could not be read.",
                    extra={"feed_id": feed_id, "url": url},
                    exc_info=e,
                )
                raise OperationRefusedError(
                    f"yt-dlp could not read {url}. Check that it is the URL of one "
                    "video or post and that it is public or covered by the cookies "
                    "file."
                ) from e
            except ManualSubmissionUnavailableError as e:
                raise OperationRefusedError(
                    f"{url} is not downloadable yet, such as a premiere or live "
                    "stream that has not started. Add it again once it is available."
                ) from e

        # Inserting decides `new` in one statement, so two imports of one URL
        # cannot both see it absent. The run's ID is chosen first so the
        # download's queued event names the import that queued it.
        run_id = RunManager.new_run_id()
        new = await self._download_db.insert_download_if_absent(
            download, QueueCause.IMPORT, run_id
        )
        if new:
            run = await self._run_manager.start_import(feed_id, trigger, run_id)
            finished = await self._run_manager.wait(run.id, wait_seconds)
        else:
            logger.info(
                "Added URL is already a download of the feed; nothing changes.",
                extra={"feed_id": feed_id, "download_id": download.id},
            )
            finished = await self._run_manager.record_import_of_existing(
                feed_id, trigger, run_id
            )
        return AddDownloadResult(
            **(
                await run_result(self._event_db, finished, self._run_manager.running_id)
            ).model_dump(),
            download_id=download.id,
            new=new,
        )


class GetRun:
    """Read one run, holding for a run still going.

    Attributes:
        _run_manager: Executes runs and lets callers wait on them.
        _event_db: Event database.
    """

    def __init__(self, run_manager: RunManager, event_db: EventDatabase) -> None:
        self._run_manager = run_manager
        self._event_db = event_db

    async def __call__(self, run_id: str, wait_seconds: float) -> RunResult:
        """Return the run once it finishes or ``wait_seconds`` pass.

        Args:
            run_id: The run identifier.
            wait_seconds: Seconds to hold for a run still going.

        Returns:
            The run in whatever state it reached.

        Raises:
            UnknownRunError: If no run has this ID.
            DatabaseOperationError: If reading the run fails.
        """
        try:
            run = await self._run_manager.wait(run_id, wait_seconds)
        except RunNotFoundError as e:
            raise UnknownRunError(f'No run "{run_id}".', run_id=run_id) from e
        return await run_result(self._event_db, run, self._run_manager.running_id)


class RunList(BaseModel):
    """Runs matching a query, newest first.

    Attributes:
        runs: The matching runs.
    """

    runs: list[RunResult]


class ListRuns:
    """List runs, newest first.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _run_db: Run database.
        _event_db: Event database.
        _run_manager: Says which run holds the run slot.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        run_db: RunDatabase,
        event_db: EventDatabase,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._run_db = run_db
        self._event_db = event_db
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str | None,
        kind: RunKind | None,
        status: RunStatus | None,
        since: datetime | None,
        limit: int,
    ) -> RunList:
        """Return the runs matching every given filter.

        Args:
            feed_id: Only runs of this feed; None for every feed.
            kind: Only runs of this kind; None for every kind.
            status: Only runs in this status; None for every status.
            since: Only runs requested at or after this time; None for all time.
            limit: Maximum number of runs to return.

        Returns:
            The matching runs, most recently requested first.

        Raises:
            UnknownFeedError: If ``feed_id`` names a feed that does not exist.
            DatabaseOperationError: If a database query fails.
        """
        if feed_id is not None:
            await require_known_feed(self._config_store, self._feed_db, feed_id)
        runs = await self._run_db.list_runs(
            feed_id=feed_id, kind=kind, status=status, since=since, limit=limit
        )
        return RunList(
            runs=await run_results(self._event_db, runs, self._run_manager.running_id)
        )
