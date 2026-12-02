"""Download-level operations: list a feed's downloads, read one, remove some."""

from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime, time, timedelta
from functools import partial
import logging
from typing import Any, Literal

from pydantic import BaseModel

from ..config import ConfigStore
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, EventDatabase, FeedDatabase
from ..db.types import Download, DownloadStatus
from ..exceptions import InvalidArgumentsError
from ..file_manager import FileManager
from ..transcripts import TranscriptKind, transcript_kind
from .feed_checks import refusals_recorded, require_downloads, require_known_feed

logger = logging.getLogger(__name__)


class DownloadSummary(BaseModel):
    """One download as listed.

    Attributes:
        download_id: The download identifier.
        title: Episode title.
        status: Where the download is in its lifecycle.
        published: When the source published it.
        duration: Media duration in seconds.
        ext: Media file extension.
        filesize: Media size in bytes.
        discovered_at: When anypod first stored it.
        downloaded_at: When its media was downloaded.
        retries: Consecutive failed attempts.
        last_error: The most recent failure, if any.
        source_url: The download's URL at its source.
        transcript: Which transcript it has: none, the source's, or anypod's.
    """

    download_id: str
    title: str
    status: DownloadStatus
    published: datetime
    duration: int
    ext: str
    filesize: int
    discovered_at: datetime | None
    downloaded_at: datetime | None
    retries: int
    last_error: str | None
    source_url: str
    transcript: TranscriptKind

    @classmethod
    def from_download(cls, download: Download) -> DownloadSummary:
        """Build the summary from a download's row.

        Args:
            download: The download's database row.

        Returns:
            The download as listed.
        """
        return cls(
            download_id=download.id,
            title=download.title,
            status=download.status,
            published=download.published,
            duration=download.duration,
            ext=download.ext,
            filesize=download.filesize,
            discovered_at=download.discovered_at,
            downloaded_at=download.downloaded_at,
            retries=download.retries,
            last_error=download.last_error,
            source_url=download.source_url,
            transcript=transcript_kind(download),
        )


class DownloadList(BaseModel):
    """One page of a feed's downloads, newest first.

    Attributes:
        feed_id: The feed identifier.
        downloads: The downloads on this page.
        total: How many downloads match the filters across all pages.
        truncated: When more downloads match than are shown, how to see them.
    """

    feed_id: str
    downloads: list[DownloadSummary]
    total: int
    truncated: str | None


def published_range(
    published_after: date | None, published_before: date | None
) -> tuple[datetime | None, datetime | None]:
    """Turn inclusive publish days into the instants a publish time falls between.

    Args:
        published_after: The first day included (UTC), or None.
        published_before: The last day included (UTC), or None.

    Returns:
        Midnight UTC at the start of ``published_after``, and midnight UTC
        after ``published_before``, the end being exclusive; None for a bound
        not given or past the last representable day.
    """

    def start_of(day: date) -> datetime:
        return datetime.combine(day, time.min, tzinfo=UTC)

    return (
        start_of(published_after) if published_after else None,
        start_of(published_before + timedelta(days=1))
        if published_before and published_before < date.max
        else None,
    )


class ListDownloads:
    """List a feed's downloads, newest first, filtered by status, title and date.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db

    async def __call__(
        self,
        feed_id: str,
        status: DownloadStatus | None,
        query: str | None,
        published_after: date | None,
        published_before: date | None,
        limit: int,
        offset: int,
    ) -> DownloadList:
        """Return one page of the feed's downloads.

        Args:
            feed_id: The feed identifier.
            status: Only downloads in this status; None for every status.
            query: Only downloads whose title contains this, ignoring case.
            published_after: Only downloads published on or after this day (UTC).
            published_before: Only downloads published on or before this day (UTC).
            limit: Maximum number of downloads to return.
            offset: Number of matching downloads to skip.

        Returns:
            The page of downloads and how many match in total.

        Raises:
            UnknownFeedError: If the feed does not exist.
            DatabaseOperationError: If a database query fails.
        """
        await require_known_feed(self._config_store, self._feed_db, feed_id)
        after, before = published_range(published_after, published_before)
        downloads, total = await self._download_db.list_downloads(
            feed_id,
            status=status,
            title_query=query,
            published_after=after,
            published_before=before,
            limit=limit,
            offset=offset,
        )
        truncated = (
            f"{total} downloads match and {len(downloads)} are shown. Narrow by "
            "status, title or publish date to see the others."
            if offset + len(downloads) < total
            else None
        )
        return DownloadList(
            feed_id=feed_id,
            downloads=[DownloadSummary.from_download(d) for d in downloads],
            total=total,
            truncated=truncated,
        )


_HIDDEN_COLUMNS = frozenset({"feed", "feed_id", "id"})
DOWNLOAD_COLUMNS = tuple(
    sorted(name for name in Download.model_fields if name not in _HIDDEN_COLUMNS)
)


class DownloadRow(BaseModel):
    """A download's stored columns.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        download: The requested columns, by name.
    """

    feed_id: str
    download_id: str
    download: dict[str, Any]


class GetDownload:
    """Read a download's stored columns.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db

    async def __call__(
        self, feed_id: str, download_id: str, fields: list[str] | None
    ) -> DownloadRow:
        """Return the requested columns of the download.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            fields: Column names to include; None for every column.

        Returns:
            The requested columns, as JSON-compatible values.

        Raises:
            InvalidArgumentsError: If ``fields`` is empty or names a column that
                does not exist.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            DatabaseOperationError: If a database query fails.
        """
        if fields is not None:
            if not fields:
                raise InvalidArgumentsError(
                    "fields is empty; omit it to get every column."
                )
            unknown = [field for field in fields if field not in DOWNLOAD_COLUMNS]
            if unknown:
                raise InvalidArgumentsError(
                    f"fields has {', '.join(unknown)}, which "
                    f"{'is not a column' if len(unknown) == 1 else 'are not columns'} "
                    f"of a download. Columns: {', '.join(DOWNLOAD_COLUMNS)}."
                )

        await require_known_feed(self._config_store, self._feed_db, feed_id)
        [download] = await require_downloads(self._download_db, feed_id, [download_id])
        return DownloadRow(
            feed_id=feed_id,
            download_id=download_id,
            download=download.model_dump(
                mode="json", include=set(fields or DOWNLOAD_COLUMNS)
            ),
        )


type DownloadFile = Literal["media", "thumbnail", "transcript", "raw transcript"]


class RemovedDownload(BaseModel):
    """A download removed from its feed.

    Attributes:
        download_id: The download identifier.
        title: Episode title.
        status: The download's status now, SKIPPED.
        previous_status: The download's status before it was removed.
        deleted_files: The download's files that were deleted.
    """

    download_id: str
    title: str
    status: DownloadStatus
    previous_status: DownloadStatus
    deleted_files: list[DownloadFile]


class RemovedDownloads(BaseModel):
    """Downloads removed from one feed, and the rewrite of its RSS without them.

    Attributes:
        feed_id: The feed identifier.
        reason: Why they were removed.
        downloads: The removed downloads, in the order they were named.
        rss_generated_at: When the feed's RSS was rewritten without them.
    """

    feed_id: str
    reason: str
    downloads: list[RemovedDownload]
    rss_generated_at: datetime


class RemoveDownloads:
    """Remove downloads from their feed and RSS, delete their files, and keep them skipped.

    The rows stay, as SKIPPED, so later syncs do not fetch the downloads
    again; retrying one restores it.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _event_db: Event database.
        _file_manager: Deletes the downloads' files.
        _data_coordinator: Rewrites the feed's RSS.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        event_db: EventDatabase,
        file_manager: FileManager,
        data_coordinator: DataCoordinator,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._event_db = event_db
        self._file_manager = file_manager
        self._data_coordinator = data_coordinator

    async def _delete_files(self, download: Download) -> list[DownloadFile]:
        """Delete the download's media, thumbnail, captions and raw transcript where they exist.

        Args:
            download: The download whose files to delete.

        Returns:
            The files that were deleted.

        Raises:
            FileOperationError: If deleting a file that exists fails.
        """
        deletions: list[tuple[DownloadFile, Callable[[], Awaitable[None]]]] = [
            (
                "media",
                partial(
                    self._file_manager.delete_download_file,
                    download.feed_id,
                    download.id,
                    download.ext,
                ),
            )
        ]
        if download.thumbnail_ext:
            deletions.append(
                (
                    "thumbnail",
                    partial(
                        self._file_manager.delete_image,
                        download.feed_id,
                        download.id,
                        download.thumbnail_ext,
                    ),
                )
            )
        if download.transcript_lang and download.transcript_ext:
            deletions.append(
                (
                    "transcript",
                    partial(
                        self._file_manager.delete_transcript,
                        download.feed_id,
                        download.id,
                        download.transcript_lang,
                        download.transcript_ext,
                    ),
                )
            )

        deletions.append(
            (
                "raw transcript",
                partial(
                    self._file_manager.delete_raw_transcript,
                    download.feed_id,
                    download.id,
                ),
            )
        )

        deleted: list[DownloadFile] = []
        for name, delete in deletions:
            try:
                await delete()
            except FileNotFoundError:
                continue
            deleted.append(name)
        return deleted

    async def __call__(
        self, feed_id: str, download_ids: list[str], reason: str
    ) -> RemovedDownloads:
        """Skip the downloads, rewrite the feed's RSS once, then delete their files.

        Every named download must exist before any is removed. A file outlives
        the RSS that links to it: if the rewrite fails, no file is deleted.

        Args:
            feed_id: The feed identifier.
            download_ids: The download identifiers.
            reason: Why the downloads are removed.

        Returns:
            The removed downloads, the files deleted, and when the RSS was rewritten.

        Raises:
            InvalidArgumentsError: If ``download_ids`` is empty.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If any of the downloads does not exist.
            DatabaseOperationError: If a database operation fails.
            RSSGenerationError: If rewriting the RSS fails.
            FileOperationError: If deleting one of the downloads' files fails.
        """
        if not download_ids:
            raise InvalidArgumentsError("download_ids has 0 items; the minimum is 1.")
        async with refusals_recorded(self._event_db, feed_id, "remove_downloads", None):
            await require_known_feed(self._config_store, self._feed_db, feed_id)
            downloads = await require_downloads(
                self._download_db, feed_id, list(dict.fromkeys(download_ids))
            )

        skipped: list[Download] = []
        for download in downloads:
            await self._download_db.skip_download(feed_id, download.id, reason)
            # A run that finished downloading it just before the skip may have
            # changed its file; once skipped, no run writes it again.
            skipped.append(
                await self._download_db.get_download_by_id(feed_id, download.id)
            )
        await self._data_coordinator.regenerate_rss(feed_id)
        rss_generated_at = datetime.now(UTC)

        removed: list[RemovedDownload] = []
        for download, current in zip(downloads, skipped, strict=True):
            deleted_files = await self._delete_files(current)
            logger.info(
                "Download removed.",
                extra={
                    "feed_id": feed_id,
                    "download_id": download.id,
                    "previous_status": download.status,
                    "reason": reason,
                    "deleted_files": deleted_files,
                },
            )
            removed.append(
                RemovedDownload(
                    download_id=download.id,
                    title=download.title,
                    status=DownloadStatus.SKIPPED,
                    previous_status=download.status,
                    deleted_files=deleted_files,
                )
            )
        return RemovedDownloads(
            feed_id=feed_id,
            reason=reason,
            downloads=removed,
            rss_generated_at=rss_generated_at,
        )
