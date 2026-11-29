"""Download-level admin operations: list, inspect, refresh metadata, delete."""

from datetime import datetime
import logging
from typing import Any

from pydantic import BaseModel

from ..config import ConfigStore
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import Download, DownloadStatus
from ..exceptions import (
    DatabaseOperationError,
    DownloadFileDeletionError,
    DownloadNotFoundError,
    EnqueueError,
    FeedNotFoundError,
    FeedNotManualError,
    FileOperationError,
    RSSGenerationError,
    UnsupportedDownloadFieldsError,
)
from ..file_manager import FileManager
from .feed_checks import require_configured_feed, require_enabled_feed

logger = logging.getLogger(__name__)


class DownloadSummary(BaseModel):
    """Summary of a download record returned by the admin listing endpoint.

    Attributes:
        id: Download identifier.
        title: Episode title.
        status: Current download state machine status.
        published: Published timestamp.
        ext: Media file extension.
        filesize: Media size in bytes.
        duration: Media duration in seconds.
        retries: Consecutive failure count.
        last_error: Most recent error message, if any.
        source_url: Original source URL.
    """

    id: str
    title: str
    status: DownloadStatus
    published: datetime
    ext: str
    filesize: int
    duration: int
    retries: int
    last_error: str | None
    source_url: str


class DownloadListResponse(BaseModel):
    """Response model for listing downloads belonging to a feed.

    Attributes:
        feed_id: The feed identifier.
        count: Number of downloads returned in this page.
        downloads: List of download summaries, newest first.
    """

    feed_id: str
    count: int
    downloads: list[DownloadSummary]


class ListDownloads:
    """List a feed's downloads, newest first, optionally filtered by status.

    Attributes:
        _feed_db: Feed database.
        _download_db: Download database.
    """

    def __init__(self, feed_db: FeedDatabase, download_db: DownloadDatabase) -> None:
        self._feed_db = feed_db
        self._download_db = download_db

    async def __call__(
        self,
        feed_id: str,
        status: DownloadStatus | None,
        limit: int,
        offset: int,
    ) -> DownloadListResponse:
        """List one page of the feed's downloads.

        Args:
            feed_id: The feed identifier.
            status: Only list downloads in this status; None lists every status.
            limit: Maximum number of downloads to return.
            offset: Number of downloads to skip.

        Returns:
            The page of download summaries.

        Raises:
            FeedNotFoundError: If the feed is not in the database.
            DatabaseOperationError: If a database query fails.
        """
        logger.debug(
            "Admin download list request received.",
            extra={
                "feed_id": feed_id,
                "status": status,
                "limit": limit,
                "offset": offset,
            },
        )
        await self._feed_db.get_feed_by_id(feed_id)
        downloads = await self._download_db.get_downloads_for_feed(
            feed_id=feed_id,
            status=status,
            limit=limit,
            offset=offset,
        )

        summaries = [
            DownloadSummary(
                id=dl.id,
                title=dl.title,
                status=dl.status,
                published=dl.published,
                ext=dl.ext,
                filesize=dl.filesize,
                duration=dl.duration,
                retries=dl.retries,
                last_error=dl.last_error,
                source_url=dl.source_url,
            )
            for dl in downloads
        ]
        return DownloadListResponse(
            feed_id=feed_id,
            count=len(summaries),
            downloads=summaries,
        )


EXCLUDED_FIELD_NAMES = frozenset({"feed", "id"})
DOWNLOAD_FIELD_NAMES = frozenset(
    field_name
    for field_name in Download.model_fields
    if field_name not in EXCLUDED_FIELD_NAMES
)


class DownloadFieldsResponse(BaseModel):
    """Provide the requested fields for a download record."""

    feed_id: str
    download_id: str
    download: dict[str, Any]


class GetDownloadFields:
    """Read selected fields of a download record.

    Attributes:
        _download_db: Download database.
    """

    def __init__(self, download_db: DownloadDatabase) -> None:
        self._download_db = download_db

    async def __call__(
        self, feed_id: str, download_id: str, fields: list[str] | None
    ) -> DownloadFieldsResponse:
        """Return the requested fields of the download.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            fields: Field names to include; None includes every field.

        Returns:
            The requested fields, serialized to JSON-compatible values.

        Raises:
            UnsupportedDownloadFieldsError: If a requested field does not exist.
            DownloadNotFoundError: If the download does not exist.
            DatabaseOperationError: If the database query fails.
        """
        requested_fields = sorted(DOWNLOAD_FIELD_NAMES) if fields is None else fields
        invalid_fields = [
            field for field in requested_fields if field not in DOWNLOAD_FIELD_NAMES
        ]
        if invalid_fields:
            raise UnsupportedDownloadFieldsError(
                "Unsupported download fields requested.",
                fields=sorted(invalid_fields),
            )

        download = await self._download_db.get_download_by_id(feed_id, download_id)
        filtered_data = download.model_dump(
            mode="json",
            include=set(requested_fields),
            exclude=set(EXCLUDED_FIELD_NAMES),
        )
        return DownloadFieldsResponse(
            feed_id=feed_id,
            download_id=download_id,
            download=filtered_data,
        )


class RefreshMetadataResponse(BaseModel):
    """Response model for metadata refresh operations.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        metadata_changed: Whether any metadata fields were updated.
        updated_fields: List of field names that were updated.
        thumbnail_refreshed: Thumbnail refresh result (True=success, False=failed,
            None=not needed).
        transcript_refreshed: Transcript refresh result (True=success, False=failed,
            None=not needed).
    """

    feed_id: str
    download_id: str
    metadata_changed: bool
    updated_fields: list[str]
    thumbnail_refreshed: bool | None
    transcript_refreshed: bool | None


class RefreshDownloadMetadata:
    """Re-fetch a download's metadata from its source and store any changes.

    Keeps the download's status and file paths. Works on a download in any
    status.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _data_coordinator: Coordinator that performs the refresh.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        data_coordinator: DataCoordinator,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._data_coordinator = data_coordinator

    async def __call__(
        self, feed_id: str, download_id: str, refresh_transcript: bool
    ) -> RefreshMetadataResponse:
        """Refresh the download's metadata, thumbnail, and optionally its transcript.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            refresh_transcript: Re-download the transcript even if its metadata is unchanged.

        Returns:
            Which fields changed and which artifacts were refreshed.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedDisabledError: If the feed is disabled.
            FeedNotFoundError: If the feed is not in the database.
            DownloadNotFoundError: If the download does not exist.
            DatabaseOperationError: If the feed lookup fails.
            EnqueueError: If the refresh fails for any other reason.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Admin refresh-metadata request received.", extra=log_params)

        feed_config = require_enabled_feed(self._config_store, feed_id)
        await self._feed_db.get_feed_by_id(feed_id)

        try:
            (
                _,
                updated_fields,
                thumbnail_refreshed,
                transcript_refreshed,
            ) = await self._data_coordinator.refresh_download_metadata(
                feed_id=feed_id,
                download_id=download_id,
                feed_config=feed_config,
                refresh_transcript=refresh_transcript,
            )
        except EnqueueError as e:
            if isinstance(e.__cause__, DownloadNotFoundError):
                raise DownloadNotFoundError(
                    "Download not found for metadata refresh.",
                    feed_id=feed_id,
                    download_id=download_id,
                ) from e
            raise

        logger.info(
            "Download metadata refreshed.",
            extra={**log_params, "updated_fields": updated_fields},
        )
        return RefreshMetadataResponse(
            feed_id=feed_id,
            download_id=download_id,
            metadata_changed=len(updated_fields) > 0,
            updated_fields=updated_fields,
            thumbnail_refreshed=thumbnail_refreshed,
            transcript_refreshed=transcript_refreshed,
        )


class DeleteDownload:
    """Delete a manual feed's download with its media, thumbnail, and transcript.

    Removes the download row, regenerates the feed's RSS, then deletes the
    download's files. A file that is already missing is logged and skipped.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _file_manager: File manager for deleting the download's files.
        _data_coordinator: Coordinator used to regenerate the RSS feed.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        file_manager: FileManager,
        data_coordinator: DataCoordinator,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._file_manager = file_manager
        self._data_coordinator = data_coordinator

    async def __call__(self, feed_id: str, download_id: str) -> None:
        """Delete the download and its files.

        Args:
            feed_id: The manual feed's identifier.
            download_id: The download identifier.

        Raises:
            FeedNotConfiguredError: If the configuration does not define the feed.
            FeedNotManualError: If the feed is not a manual feed.
            FeedNotFoundError: If the feed is not in the database.
            DownloadNotFoundError: If the download does not exist.
            DatabaseOperationError: If a database operation fails.
            RSSGenerationError: If regenerating the RSS feed fails.
            DownloadFileDeletionError: If deleting one of the download's files fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}

        feed_config = require_configured_feed(self._config_store, feed_id)
        if not feed_config.is_manual:
            raise FeedNotManualError(
                "Download deletion is only supported for manual feeds.",
                feed_id=feed_id,
            )
        await self._feed_db.get_feed_by_id(feed_id)
        download = await self._download_db.delete_download(feed_id, download_id)

        try:
            rss_result = await self._data_coordinator.regenerate_rss(feed_id)
        except (FeedNotFoundError, DatabaseOperationError) as e:
            raise RSSGenerationError(
                "Failed to regenerate RSS feed.", feed_id=feed_id
            ) from e
        if not rss_result.overall_success:
            raise RSSGenerationError("Failed to regenerate RSS feed.", feed_id=feed_id)

        try:
            await self._file_manager.delete_download_file(
                feed_id, download.id, download.ext
            )
        except FileNotFoundError:
            logger.warning(
                "Download file missing during deletion; continuing.", extra=log_params
            )
        except FileOperationError as e:
            raise DownloadFileDeletionError(
                "Failed to delete download file.",
                feed_id=feed_id,
                download_id=download_id,
                artifact="media",
            ) from e

        if download.thumbnail_ext:
            try:
                await self._file_manager.delete_image(
                    feed_id, download.id, download.thumbnail_ext
                )
            except FileNotFoundError:
                logger.warning(
                    "Thumbnail missing during deletion; continuing.", extra=log_params
                )
            except FileOperationError as e:
                raise DownloadFileDeletionError(
                    "Failed to delete thumbnail.",
                    feed_id=feed_id,
                    download_id=download_id,
                    artifact="thumbnail",
                ) from e

        transcript_deleted = False
        if download.transcript_lang and download.transcript_ext:
            try:
                await self._file_manager.delete_transcript(
                    feed_id,
                    download.id,
                    download.transcript_lang,
                    download.transcript_ext,
                )
                transcript_deleted = True
            except FileNotFoundError:
                logger.warning(
                    "Transcript missing during deletion; continuing.", extra=log_params
                )
            except FileOperationError as e:
                raise DownloadFileDeletionError(
                    "Failed to delete transcript.",
                    feed_id=feed_id,
                    download_id=download_id,
                    artifact="transcript",
                ) from e

        logger.info(
            "Download deleted for manual feed.",
            extra={
                **log_params,
                "thumbnail_deleted": bool(download.thumbnail_ext),
                "transcript_deleted": transcript_deleted,
                "total_duration_seconds": rss_result.total_duration_seconds,
            },
        )
