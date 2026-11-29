"""Admin jobs as services, independent of the interface that exposes them.

Each service performs one admin job with typed inputs and a typed result,
and raises Anypod exceptions for every refusal or failure. Adapters such as
the REST admin router translate requests into service calls and results or
exceptions into responses; no service depends on an adapter's types.
"""

from dataclasses import dataclass
from pathlib import Path

from ..config import ConfigStore
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase
from ..file_manager import FileManager
from ..manual_feed_runner import ManualFeedRunner
from ..manual_submission_service import ManualSubmissionService
from .downloads import (
    DeleteDownload,
    DownloadFieldsResponse,
    DownloadListResponse,
    DownloadSummary,
    GetDownloadFields,
    ListDownloads,
    RefreshDownloadMetadata,
    RefreshMetadataResponse,
)
from .feed_listing import FeedDownloadCounts, FeedSummary, list_feeds
from .feeds import (
    FeedListResponse,
    ListFeeds,
    RefreshFeed,
    RefreshFeedResponse,
    ResetSync,
    ResetSyncResponse,
)
from .requeue import RequeueDownload, RequeueErrorDownloads, RequeueResponse
from .submit_download import ManualDownloadResponse, SubmitDownload


@dataclass(frozen=True, slots=True)
class Operations:
    """Every admin job's service, built once at startup and shared by the adapters.

    Attributes:
        list_feeds: Lists every feed with download counts.
        list_downloads: Lists a feed's downloads.
        refresh_feed: Triggers a feed's processing now.
        requeue_error_downloads: Requeues a feed's ERROR downloads.
        requeue_download: Requeues one ERROR download.
        reset_sync: Sets a feed's last successful sync time.
        submit_download: Adds a URL to a manual feed.
        get_download_fields: Reads selected fields of a download.
        refresh_download_metadata: Re-fetches a download's metadata.
        delete_download: Deletes a manual feed's download and its files.
    """

    list_feeds: ListFeeds
    list_downloads: ListDownloads
    refresh_feed: RefreshFeed
    requeue_error_downloads: RequeueErrorDownloads
    requeue_download: RequeueDownload
    reset_sync: ResetSync
    submit_download: SubmitDownload
    get_download_fields: GetDownloadFields
    refresh_download_metadata: RefreshDownloadMetadata
    delete_download: DeleteDownload

    @classmethod
    def create(
        cls,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        file_manager: FileManager,
        data_coordinator: DataCoordinator,
        manual_feed_runner: ManualFeedRunner,
        manual_submission_service: ManualSubmissionService,
        cookies_path: Path | None,
    ) -> Operations:
        """Build every service from the application's shared components.

        Args:
            config_store: Source of every feed's configuration.
            feed_db: Feed database.
            download_db: Download database.
            file_manager: File manager for media, images, and transcripts.
            data_coordinator: Coordinator for feed processing phases.
            manual_feed_runner: Background runner for feed processing.
            manual_submission_service: Fetches manual submission metadata.
            cookies_path: Optional cookies file for yt-dlp authentication.

        Returns:
            The services, ready to be exposed by adapters.
        """
        return cls(
            list_feeds=ListFeeds(feed_db, download_db),
            list_downloads=ListDownloads(feed_db, download_db),
            refresh_feed=RefreshFeed(config_store, feed_db, manual_feed_runner),
            requeue_error_downloads=RequeueErrorDownloads(
                config_store, feed_db, download_db, manual_feed_runner
            ),
            requeue_download=RequeueDownload(
                config_store, feed_db, download_db, manual_feed_runner
            ),
            reset_sync=ResetSync(feed_db),
            submit_download=SubmitDownload(
                config_store,
                feed_db,
                download_db,
                manual_submission_service,
                manual_feed_runner,
                cookies_path,
            ),
            get_download_fields=GetDownloadFields(download_db),
            refresh_download_metadata=RefreshDownloadMetadata(
                config_store, feed_db, data_coordinator
            ),
            delete_download=DeleteDownload(
                config_store, feed_db, download_db, file_manager, data_coordinator
            ),
        )


__all__ = [
    "DeleteDownload",
    "DownloadFieldsResponse",
    "DownloadListResponse",
    "DownloadSummary",
    "FeedDownloadCounts",
    "FeedListResponse",
    "FeedSummary",
    "GetDownloadFields",
    "ListDownloads",
    "ListFeeds",
    "ManualDownloadResponse",
    "Operations",
    "RefreshDownloadMetadata",
    "RefreshFeed",
    "RefreshFeedResponse",
    "RefreshMetadataResponse",
    "RequeueDownload",
    "RequeueErrorDownloads",
    "RequeueResponse",
    "ResetSync",
    "ResetSyncResponse",
    "SubmitDownload",
    "list_feeds",
]
