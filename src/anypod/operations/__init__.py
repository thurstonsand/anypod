"""Admin jobs as services, independent of the interface that exposes them.

Each service performs one admin job with typed inputs and a typed result,
and raises Anypod exceptions for every refusal or failure. A refusal's
message is written for the caller and is passed through unchanged. Adapters
such as the REST admin router translate requests into service calls and
results or exceptions into responses; no service depends on an adapter's
types.
"""

from dataclasses import dataclass
from pathlib import Path

from ..config import ConfigStore
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase, RunDatabase
from ..file_manager import FileManager
from ..manual_submission_service import ManualSubmissionService
from ..path_manager import PathManager
from ..run_manager import RunManager
from ..schedule import FeedScheduler
from ..ytdlp_wrapper import YtdlpWrapper
from .downloads import (
    DOWNLOAD_COLUMNS,
    DownloadList,
    DownloadRow,
    DownloadSummary,
    GetDownload,
    ListDownloads,
    RemovedDownload,
    RemoveDownload,
)
from .feed_listing import FeedDownloadCounts, FeedSummary, list_feeds
from .run_result import CurrentDownload, RunCounts, RunResult, SyncCursor
from .runs import (
    AddDownload,
    AddDownloadResult,
    GetRun,
    ListRuns,
    RefreshMetadata,
    RetryDownloads,
    RunList,
    SyncFeed,
)
from .status import (
    FeedList,
    FeedState,
    FeedStatus,
    GetStatus,
    LastRun,
    ListFeeds,
    Status,
)


@dataclass(frozen=True, slots=True)
class Operations:
    """Every admin job's service, built once at startup and shared by the adapters.

    Attributes:
        get_status: Reports the server's state and every feed's.
        list_feeds: Reports every feed's state.
        sync_feed: Syncs a feed now.
        retry_downloads: Queues downloads to be fetched again.
        refresh_metadata: Re-fetches downloads' metadata.
        add_download: Adds one video or post to a feed by URL.
        list_downloads: Lists a feed's downloads.
        get_download: Reads a download's stored columns.
        remove_download: Removes a download from its feed and RSS.
        get_run: Reads one run, holding for a run still going.
        list_runs: Lists runs.
    """

    get_status: GetStatus
    list_feeds: ListFeeds
    sync_feed: SyncFeed
    retry_downloads: RetryDownloads
    refresh_metadata: RefreshMetadata
    add_download: AddDownload
    list_downloads: ListDownloads
    get_download: GetDownload
    remove_download: RemoveDownload
    get_run: GetRun
    list_runs: ListRuns

    @classmethod
    def create(
        cls,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        run_db: RunDatabase,
        file_manager: FileManager,
        path_manager: PathManager,
        data_coordinator: DataCoordinator,
        run_manager: RunManager,
        scheduler: FeedScheduler,
        manual_submission_service: ManualSubmissionService,
        ytdlp_wrapper: YtdlpWrapper,
        cookies_path: Path | None,
    ) -> Operations:
        """Build every service from the application's shared components.

        Args:
            config_store: Source of every feed's configuration.
            feed_db: Feed database.
            download_db: Download database.
            run_db: Run database.
            file_manager: File manager for media, images, and transcripts.
            path_manager: Builds feed URLs.
            data_coordinator: Rewrites RSS outside a run.
            run_manager: Starts and executes runs.
            scheduler: Schedules each feed's syncs.
            manual_submission_service: Fetches the metadata of URLs added to feeds.
            ytdlp_wrapper: Reports the installed yt-dlp version.
            cookies_path: Optional cookies file for yt-dlp authentication.

        Returns:
            The services, ready to be exposed by adapters.
        """
        list_feeds = ListFeeds(
            config_store, feed_db, download_db, run_db, scheduler, path_manager
        )
        return cls(
            get_status=GetStatus(list_feeds, run_db, ytdlp_wrapper),
            list_feeds=list_feeds,
            sync_feed=SyncFeed(config_store, feed_db, run_manager),
            retry_downloads=RetryDownloads(
                config_store, feed_db, download_db, run_manager
            ),
            refresh_metadata=RefreshMetadata(
                config_store, feed_db, download_db, run_manager
            ),
            add_download=AddDownload(
                config_store,
                feed_db,
                download_db,
                manual_submission_service,
                run_manager,
                cookies_path,
            ),
            list_downloads=ListDownloads(config_store, feed_db, download_db),
            get_download=GetDownload(config_store, feed_db, download_db),
            remove_download=RemoveDownload(
                config_store,
                feed_db,
                download_db,
                run_db,
                file_manager,
                data_coordinator,
            ),
            get_run=GetRun(run_manager),
            list_runs=ListRuns(config_store, feed_db, run_db),
        )


__all__ = [
    "DOWNLOAD_COLUMNS",
    "AddDownload",
    "AddDownloadResult",
    "CurrentDownload",
    "DownloadList",
    "DownloadRow",
    "DownloadSummary",
    "FeedDownloadCounts",
    "FeedList",
    "FeedState",
    "FeedStatus",
    "FeedSummary",
    "GetDownload",
    "GetRun",
    "GetStatus",
    "LastRun",
    "ListDownloads",
    "ListFeeds",
    "ListRuns",
    "Operations",
    "RefreshMetadata",
    "RemoveDownload",
    "RemovedDownload",
    "RetryDownloads",
    "RunCounts",
    "RunList",
    "RunResult",
    "Status",
    "SyncCursor",
    "SyncFeed",
    "list_feeds",
]
