"""Database management for Anypod downloads.

This module provides database operations for managing download records,
including the Download dataclass, DownloadStatus enum, and DownloadDatabase
class for all database interactions.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable, Collection
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from typing import Any

from sqlalchemy import String, and_, case, cast, delete, func, or_, update
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement
from sqlmodel import col, select

from ..chapters.description import creator_chapters
from ..exceptions import (
    DatabaseOperationError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    NotFoundError,
)
from ..metrics import MetricEvent
from . import events
from .decorators import (
    handle_db_errors,
    handle_download_db_errors,
    handle_feed_db_errors,
)
from .layer_db import Recogniser, replace_voices
from .sqlalchemy_core import SqlalchemyCore
from .types import (
    ArchiveRule,
    Chapter,
    Download,
    DownloadStatus,
    Event,
    EventType,
    Feed,
    QueueCause,
    ShownStatus,
    TranscriptSource,
)

logger = logging.getLogger(__name__)

_MEDIA_GONE: dict[str, object] = {
    "transcribed_at": None,
    "transcription_queued_at": None,
    "chapters_queued_at": None,
    "chapters": None,
    "chapters_written_at": None,
    "chapters_failed_at": None,
}
"""What a transition that removes a download's media clears: anypod's transcript
of it, its places in the transcription and chapters queues, and the chapters
timed against it. ``released_at`` stays: an episode once in the RSS is never
held again."""


@dataclass(frozen=True, slots=True)
class EditorFailures:
    """The DOWNLOADED episodes of transcribing feeds whose edit or chapters failed and stand that way.

    Attributes:
        failed: Each feed's failed episodes, by feed ID and then download ID.
        error: The error of the most recent of those failures, as its event
            recorded it; None when there are none.
    """

    failed: dict[str, list[str]]
    error: str | None


class DownloadDatabase:
    """Manage all database operations for downloads.

    Handles database initialization, CRUD operations, status transitions,
    and queries for download records using SQLAlchemy as the backend.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        """Create a new DownloadDatabase instance.

        Args:
            db_core: The core SQLAlchemy database manager.
        """
        self._db = db_core

    # --- Transaction Support ---
    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession]:
        """Provide a transactional session.

        This is a passthrough to the core SQLAlchemy session manager.
        Use as an async context manager for database transactions.

        Yields:
            An active, transactional AsyncSession.
        """
        async with self._db.session() as session:
            yield session

    # --- Writes ---
    #
    # Every method that changes a download's status adds the event for the
    # change in the same transaction, so no status changes without one.

    @handle_download_db_errors(
        "insert download",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def insert_download_if_absent(
        self, download: Download, cause: QueueCause, run_id: str | None
    ) -> bool:
        """Insert a new QUEUED or UPCOMING download unless the feed already has it.

        Args:
            download: The download to insert.
            cause: Why a QUEUED download is queued.
            run_id: The run inserting it, if any.

        Returns:
            True if it was inserted, False if the feed already had it, which is
            left unchanged.

        Raises:
            DatabaseOperationError: If the download is in another status or the
                database operation fails.
        """
        if download.status not in (DownloadStatus.QUEUED, DownloadStatus.UPCOMING):
            raise DatabaseOperationError(
                f"A new download must be queued or upcoming, not {download.status}.",
                feed_id=download.feed_id,
                download_id=download.id,
            )
        async with self._db.session() as session:
            stmt = (
                insert(Download)
                .values(**download.model_dump_for_insert())
                .on_conflict_do_nothing(index_elements=["feed_id", "id"])
            )
            result = await session.execute(stmt)
            inserted = self._db.as_cursor_result(result).rowcount == 1
            if inserted:
                session.add(
                    events.queued(download, cause, None, run_id)
                    if download.status == DownloadStatus.QUEUED
                    else events.upcoming(download, run_id)
                )
            await session.commit()
        logger.debug(
            "Insert-if-absent of download complete.",
            extra={
                "feed_id": download.feed_id,
                "download_id": download.id,
                "inserted": inserted,
            },
        )
        return inserted

    async def _guarded_update(
        self,
        session: AsyncSession,
        feed_id: str,
        download_id: str,
        from_status: DownloadStatus,
        values: dict[str, object],
    ) -> Download:
        """Update a download only if it is in ``from_status``, within ``session``.

        Args:
            session: The session to update in; the caller commits.
            feed_id: The feed identifier.
            download_id: The download identifier.
            from_status: The status the download must be in.
            values: Column values to set.

        Returns:
            The download as updated.

        Raises:
            DownloadNotFoundError: If the download does not exist.
            DownloadStatusChangedError: If the download is in another status.
        """
        stmt = (
            update(Download)
            .where(
                col(Download.feed_id) == feed_id,
                col(Download.id) == download_id,
                col(Download.status) == from_status,
            )
            .values(**values)
        )
        if self._db.as_cursor_result(await session.execute(stmt)).rowcount == 1:
            return await session.get_one(
                Download, (feed_id, download_id), populate_existing=True
            )
        existing = await session.get(Download, (feed_id, download_id))
        if existing is None:
            raise DownloadNotFoundError(
                "Download not found.", feed_id=feed_id, download_id=download_id
            )
        raise DownloadStatusChangedError(
            f"Download is {existing.status}, not {from_status}.",
            feed_id=feed_id,
            download_id=download_id,
            expected=from_status,
            actual=existing.status,
        )

    async def _update(
        self,
        session: AsyncSession,
        download: Download,
        from_status: DownloadStatus,
    ) -> Download:
        """Store every column of ``download``, provided it is still in ``from_status``.

        Args:
            session: The session to update in; the caller commits.
            download: The download with its new column values.
            from_status: The status the caller read the download in.

        Returns:
            The download as updated.

        Raises:
            DownloadNotFoundError: If the download does not exist.
            DownloadStatusChangedError: If the download is in another status.
        """
        data = download.model_dump_for_insert()
        data.pop("feed_id", None)
        data.pop("id", None)
        # Transcription, the editor and the RSS writer that releases held
        # episodes run beside syncs, so a row read before they finished must
        # not write their state back.
        data.pop("transcription_queued_at", None)
        data.pop("transcribed_at", None)
        data.pop("edited_at", None)
        data.pop("edit_failed_at", None)
        data.pop("chapters", None)
        data.pop("chapters_queued_at", None)
        data.pop("chapters_written_at", None)
        data.pop("chapters_failed_at", None)
        data.pop("released_at", None)
        return await self._guarded_update(
            session, download.feed_id, download.id, from_status, data
        )

    @handle_download_db_errors(
        "update download",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def update_download(
        self,
        download: Download,
        from_status: DownloadStatus,
        changed: list[str],
        run_id: str | None,
    ) -> None:
        """Store what a sync found for a download it already has.

        The status may stay, or become QUEUED or UPCOMING as the source now
        shows it. A changed status writes its event, and changed metadata
        writes ``metadata_refreshed``.

        Args:
            download: The download with its new column values.
            from_status: The status the caller read the download in.
            changed: The metadata fields whose value changed.
            run_id: The sync's run, if any.

        Raises:
            DownloadNotFoundError: If no download with matching (feed_id, id) exists.
            DownloadStatusChangedError: If the download's status changed since
                it was read, such as by being removed.
            DatabaseOperationError: If the new status is not QUEUED or UPCOMING,
                or the database operation fails.
        """
        if download.status != from_status and download.status not in (
            DownloadStatus.QUEUED,
            DownloadStatus.UPCOMING,
        ):
            raise DatabaseOperationError(
                f"A sync can only queue a download or mark it upcoming, not {download.status}.",
                feed_id=download.feed_id,
                download_id=download.id,
            )
        async with self._db.session() as session:
            updated = await self._update(session, download, from_status)
            if updated.status != from_status:
                session.add(
                    events.queued(updated, QueueCause.DISCOVERED, from_status, run_id)
                    if updated.status == DownloadStatus.QUEUED
                    else events.upcoming(updated, run_id)
                )
            if changed:
                session.add(events.metadata_refreshed(updated, changed, run_id))
            await session.commit()
        logger.debug(
            "Update download record complete.",
            extra={"feed_id": download.feed_id, "download_id": download.id},
        )

    @handle_download_db_errors(
        "refresh download metadata",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def refresh_download_metadata(
        self,
        download: Download,
        changed: list[str],
        run_id: str | None,
    ) -> bool:
        """Store a download's re-fetched metadata, keeping its status.

        Writes ``metadata_refreshed`` even when nothing changed, since the
        metadata was fetched again either way. When the creator's chapter
        list in the description differs from the one stored, and the episode
        has chapters or waits for them on a feed that transcribes, its
        chapters are queued again in the same transaction, judged from the
        row as stored then, so a run that took the old description writes
        nothing.

        Args:
            download: The download with its re-fetched column values, in the
                status it was read in.
            changed: The fields whose value changed.
            run_id: The run that re-fetched it, if any.

        Returns:
            Whether its chapters were queued again.

        Raises:
            DownloadNotFoundError: If the download does not exist.
            DownloadStatusChangedError: If the download's status changed while
                its metadata was fetched; nothing is written.
            DatabaseOperationError: If the database operation fails.
        """
        key = (
            col(Download.feed_id) == download.feed_id,
            col(Download.id) == download.id,
        )
        async with self._db.session() as session:
            # Writing first takes the database's write lock, so the row read
            # next is the one the update replaces.
            await session.execute(
                update(Download).where(*key).values(updated_at=col(Download.updated_at))
            )
            stored = await session.get(Download, (download.feed_id, download.id))
            chaptered = stored is not None and (
                stored.chapters is not None or stored.chapters_queued_at is not None
            )
            creators = (
                []
                if stored is None
                else creator_chapters(stored.description, stored.duration)
            )
            updated = await self._update(session, download, download.status)
            requeued = False
            if (
                chaptered
                and creator_chapters(updated.description, updated.duration) != creators
            ):
                result = await session.execute(
                    update(Download)
                    .where(*key, self._feed_transcribes())
                    .values(chapters_queued_at=datetime.now(UTC))
                )
                requeued = self._db.as_cursor_result(result).rowcount == 1
            session.add(events.metadata_refreshed(updated, changed, run_id))
            await session.commit()
        return requeued

    # --- Status Transition Methods ---

    @handle_download_db_errors("mark download as QUEUED from UPCOMING")
    async def mark_as_queued_from_upcoming(
        self, feed_id: str, download_id: str, run_id: str | None
    ) -> None:
        """Transition a download from UPCOMING to QUEUED status.

        Preserves retries and last_error values.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            run_id: The run that found it available, if any.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DownloadStatusChangedError: If the download is no longer UPCOMING.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to mark as QUEUED from UPCOMING.", extra=log_params)
        async with self._db.session() as session:
            updated = await self._guarded_update(
                session,
                feed_id,
                download_id,
                DownloadStatus.UPCOMING,
                {"status": DownloadStatus.QUEUED},
            )
            session.add(
                events.queued(
                    updated, QueueCause.DISCOVERED, DownloadStatus.UPCOMING, run_id
                )
            )
            await session.commit()
        logger.debug("Download marked as QUEUED from UPCOMING.", extra=log_params)

    @handle_feed_db_errors("requeue downloads")
    async def requeue_downloads(
        self,
        feed_id: str,
        download_ids: list[str] | str | None,
        from_status: DownloadStatus | None,
        cause: QueueCause,
        run_id: str | None,
    ) -> int:
        """Re-queue downloads by resetting status and error counters.

        - Targeted: provide one or more `download_ids` to re-queue those items.
        - Bulk: pass `download_ids=None` to re-queue all downloads for the feed.
          `from_status` is required for bulk operations to avoid unintended re-queuing.

        Sets status to QUEUED and resets retries to 0 and last_error to NULL.

        Args:
            feed_id: The feed identifier.
            download_ids: download identifier(s) to requeue, or None to apply to all downloads of the feed.
            from_status: Optional status precondition. If provided, only downloads currently
                        in this status are updated.
            cause: Why the downloads are queued.
            run_id: The run queueing them, if any.

        Returns:
            Number of downloads successfully requeued.

        Raises:
            DatabaseOperationError: If database operations fail.
        """
        where_clauses: list[ColumnElement[bool]] = [col(Download.feed_id) == feed_id]

        match download_ids:
            case None if from_status is None:
                # Safety: bulk mode must specify from_status to avoid re-queuing
                # unintended statuses (e.g., DOWNLOADED).
                raise DatabaseOperationError(
                    "Bulk requeue requires 'from_status' to be specified."
                )
            case None:
                expected_count = None
                download_count_repr = "<all>"
            case list() as id_list:
                if len(id_list) == 0:
                    return 0
                where_clauses.append(col(Download.id).in_(id_list))
                expected_count = len(id_list)
                download_count_repr = expected_count
            case str() as single_id:
                where_clauses.append(col(Download.id) == single_id)
                expected_count = 1
                download_count_repr = 1

        if from_status is not None:
            where_clauses.append(col(Download.status) == from_status)

        log_params = {
            "feed_id": feed_id,
            "download_count": download_count_repr,
            "from_status": str(from_status) if from_status else None,
        }
        logger.debug("Attempting to re-queue downloads.", extra=log_params)

        async with self._db.session() as session:
            candidates = (
                await session.execute(
                    select(col(Download.id), col(Download.status)).where(*where_clauses)
                )
            ).all()
            # Each row is updated guarded by the status it was read in, so a
            # row changed since the read is neither requeued nor given an event.
            count = 0
            for download_id, status in candidates:
                try:
                    download = await self._guarded_update(
                        session,
                        feed_id,
                        download_id,
                        status,
                        {
                            "status": DownloadStatus.QUEUED,
                            "retries": 0,
                            "last_error": None,
                            **_MEDIA_GONE,
                        },
                    )
                except DownloadNotFoundError, DownloadStatusChangedError:
                    continue
                session.add(events.queued(download, cause, status, run_id))
                count += 1

            if expected_count is not None and expected_count != count:
                raise DatabaseOperationError(
                    f"Expected to requeue {expected_count} downloads but only {count} were updated. "
                    f"Some downloads may not exist or may not have the expected status. Rolling back changes.",
                )
            await session.commit()

        logger.debug(
            "Downloads requeued.",
            extra={**log_params, "count_requeued": count},
        )
        return count

    @handle_download_db_errors("mark download as DOWNLOADED")
    async def mark_as_downloaded(
        self,
        feed_id: str,
        download_id: str,
        *,
        ext: str,
        mime_type: str,
        filesize: int,
        duration: int,
        download_logs: str,
        thumbnail_ext: str | None,
        from_status: DownloadStatus,
        seconds_taken: int,
        queue_transcription: bool,
        run_id: str | None,
    ) -> None:
        """Mark a download as DOWNLOADED with its media's metadata.

        Applies from QUEUED, or from DOWNLOADED when a download is fetched
        again in place. Resets retries to 0 and last_error to NULL.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            ext: The media file's extension.
            mime_type: The media file's MIME type.
            filesize: The media file's size in bytes.
            duration: The media's duration in seconds.
            download_logs: yt-dlp's output for the download.
            thumbnail_ext: The thumbnail's extension, or None without a thumbnail.
            from_status: The status the caller read the download in before fetching it.
            seconds_taken: How long the attempt took, conversion included.
            queue_transcription: Whether its feed transcribes, so the new
                media joins the transcription queue.
            run_id: The run that downloaded it, if any.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DownloadStatusChangedError: If the download is no longer in ``from_status``.
            DatabaseOperationError: If the database update fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to mark as DOWNLOADED.", extra=log_params)
        values: dict[str, object] = {
            "status": DownloadStatus.DOWNLOADED,
            "retries": 0,
            "last_error": None,
            "ext": ext,
            "mime_type": mime_type,
            "filesize": filesize,
            "duration": duration,
            "download_logs": download_logs,
            "thumbnail_ext": thumbnail_ext,
            # New media: anypod's transcript of the old one, and chapters
            # timed against it, no longer fit it.
            **_MEDIA_GONE,
            "transcription_queued_at": datetime.now(UTC)
            if queue_transcription
            else None,
        }
        async with self._db.session() as session:
            updated = await self._guarded_update(
                session, feed_id, download_id, from_status, values
            )
            session.add(events.downloaded(updated, seconds_taken, run_id))
            await session.commit()
        logger.debug("Download marked as DOWNLOADED.", extra=log_params)

    @handle_download_db_errors("set download logs")
    async def set_download_logs(
        self, feed_id: str, download_id: str, logs: str
    ) -> None:
        """Persist the most recent yt-dlp logs for a download.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            logs: Combined stdout/stderr log output.

        Raises:
            DownloadNotFoundError: If the download cannot be located.
            DatabaseOperationError: If the update fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Updating stored download logs.", extra=log_params)

        async with self._db.session() as session:
            stmt = (
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id) == download_id,
                )
                .values(download_logs=logs)
            )
            result = await session.execute(stmt)
            match self._db.as_cursor_result(result).rowcount:
                case 0:
                    raise DownloadNotFoundError(
                        "Download not found.", feed_id=feed_id, download_id=download_id
                    )
                case 1:
                    await session.commit()
                case _ as row_count:
                    raise DatabaseOperationError(
                        f"Update affected {row_count} rows, expected 1.",
                        feed_id=feed_id,
                        download_id=download_id,
                    )

        logger.debug("Download logs updated.", extra=log_params)

    @handle_download_db_errors("set thumbnail extension for download")
    async def set_thumbnail_extension(
        self, feed_id: str, download_id: str, thumbnail_ext: str | None
    ) -> None:
        """Persist the hosted thumbnail extension for a download.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            thumbnail_ext: File extension for hosted thumbnail (e.g., "jpg"), or None to clear.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {
            "feed_id": feed_id,
            "download_id": download_id,
            "thumbnail_ext": thumbnail_ext,
        }
        logger.debug("Attempting to set thumbnail extension.", extra=log_params)
        async with self._db.session() as session:
            stmt = (
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id) == download_id,
                )
                .values(thumbnail_ext=thumbnail_ext)
            )
            result = await session.execute(stmt)
            try:
                self._db.assert_exactly_one_row_affected(
                    result, feed_id=feed_id, download_id=download_id
                )
            except NotFoundError as e:
                raise DownloadNotFoundError(
                    "Download not found.", feed_id=feed_id, download_id=download_id
                ) from e
            await session.commit()
        logger.debug("Thumbnail extension updated.", extra=log_params)

    @handle_download_db_errors("set transcript metadata for download")
    async def set_transcript_metadata(
        self,
        feed_id: str,
        download_id: str,
        transcript_ext: str | None,
        transcript_lang: str | None,
        transcript_source: TranscriptSource | None,
        filesize: int | None = None,
    ) -> None:
        """Persist transcript metadata (and optional updated filesize) for a download.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            transcript_ext: File extension for transcript (e.g., "vtt"), or None to clear.
            transcript_lang: Language code of the transcript (e.g., "en"), or None to clear.
            transcript_source: Source of transcript (creator or autogenerated), or None
                to reset to unknown state.
            filesize: Optional updated media filesize in bytes (e.g., after embedding
                subtitles into an MP4 container). When None, existing filesize is unchanged.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params: dict[str, Any] = {
            "feed_id": feed_id,
            "download_id": download_id,
            "transcript_ext": transcript_ext,
            "transcript_lang": transcript_lang,
            "transcript_source": str(transcript_source) if transcript_source else None,
        }
        values: dict[str, Any] = {
            "transcript_ext": transcript_ext,
            "transcript_lang": transcript_lang,
            "transcript_source": transcript_source,
        }
        if filesize is not None:
            log_params["filesize"] = filesize
            values["filesize"] = filesize

        logger.debug("Attempting to set transcript metadata.", extra=log_params)
        async with self._db.session() as session:
            stmt = (
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id) == download_id,
                )
                .values(**values)
            )
            result = await session.execute(stmt)
            try:
                self._db.assert_exactly_one_row_affected(
                    result, feed_id=feed_id, download_id=download_id
                )
            except NotFoundError as e:
                raise DownloadNotFoundError(
                    "Download not found.", feed_id=feed_id, download_id=download_id
                ) from e
            await session.commit()
        logger.debug("Transcript metadata updated.", extra=log_params)

    @handle_download_db_errors("mark download as SKIPPED")
    async def skip_download(self, feed_id: str, download_id: str, reason: str) -> None:
        """Skip a download by setting its status to SKIPPED.

        Preserves retries and last_error values. A download already SKIPPED
        stays as it is, with no second event.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            reason: Why it is removed, as the caller gave it.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to mark as SKIPPED.", extra=log_params)
        async with self._db.session() as session:
            stmt = (
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id) == download_id,
                    col(Download.status) != DownloadStatus.SKIPPED,
                )
                .values(status=DownloadStatus.SKIPPED, **_MEDIA_GONE)
            )
            changed = self._db.as_cursor_result(await session.execute(stmt)).rowcount
            skipped = await session.get(
                Download, (feed_id, download_id), populate_existing=True
            )
            if skipped is None:
                raise DownloadNotFoundError(
                    "Download not found.", feed_id=feed_id, download_id=download_id
                )
            if changed:
                session.add(events.skipped(skipped, reason))
            await session.commit()
        logger.debug("Download marked as SKIPPED.", extra=log_params)

    @handle_download_db_errors("mark download as ARCHIVED")
    async def archive_download(
        self,
        feed_id: str,
        download_id: str,
        from_status: DownloadStatus,
        rule: ArchiveRule,
        run_id: str | None,
    ) -> None:
        """Archive a download by setting its status to ARCHIVED.

        Preserves retries and last_error values.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            from_status: The status the caller read the download in.
            rule: The retention rule that archives it.
            run_id: The run archiving it, if any.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DownloadStatusChangedError: If the download is no longer in ``from_status``.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to mark as ARCHIVED.", extra=log_params)
        async with self._db.session() as session:
            archived = await self._guarded_update(
                session,
                feed_id,
                download_id,
                from_status,
                {
                    "status": DownloadStatus.ARCHIVED,
                    "thumbnail_ext": None,
                    **_MEDIA_GONE,
                },
            )
            session.add(events.archived(archived, rule, run_id))
            await session.commit()
        logger.debug("Download marked as ARCHIVED.", extra=log_params)

    @handle_download_db_errors("bump retry count")
    async def bump_retries(
        self,
        feed_id: str,
        download_id: str,
        error_message: str,
        max_allowed_errors: int,
        from_status: DownloadStatus,
        output: str | None,
        run_id: str | None,
    ) -> tuple[int, DownloadStatus, bool]:
        """Record a failed fetch of a download that is still in ``from_status``.

        Increments the retry count, records the error, and moves the download
        to ERROR once the count reaches ``max_allowed_errors``.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            error_message: The error message to record.
            max_allowed_errors: The maximum number of retries allowed before transitioning to ERROR status.
            from_status: The status the caller read the download in, before fetching it.
            output: What yt-dlp printed for the attempt, if anything.
            run_id: The run that made the attempt, if any.

        Returns:
            A tuple containing:
                - new_retries (int): The updated retry count.
                - final_status (DownloadStatus): The final status of the download after this operation.
                - did_transition_to_error (bool): True if the download transitioned to ERROR, False otherwise.

        Raises:
            DownloadNotFoundError: If the specified download is not found.
            DownloadStatusChangedError: If the download is no longer in
                ``from_status``, such as by being removed; nothing is written.
            DatabaseOperationError: If any other database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to bump retries.", extra=log_params)
        async with self._db.session() as session:
            bumped = await self._guarded_update(
                session,
                feed_id,
                download_id,
                from_status,
                {
                    "retries": col(Download.retries) + 1,
                    "last_error": error_message,
                    "status": case(
                        (
                            col(Download.retries) + 1 >= max_allowed_errors,
                            DownloadStatus.ERROR,
                        ),
                        else_=from_status,
                    ),
                },
            )
            retries, status = bumped.retries, bumped.status
            transitioned_to_error = (
                status == DownloadStatus.ERROR and from_status != DownloadStatus.ERROR
            )
            session.add(
                events.failed(
                    bumped,
                    error_message,
                    retries,
                    max_allowed_errors,
                    transitioned_to_error,
                    output,
                    run_id,
                )
            )
            await session.commit()

        if transitioned_to_error:
            logger.debug(
                "Download transitioned to ERROR.",
                extra={**log_params, "retries": retries},
            )
        return retries, status, transitioned_to_error

    @handle_download_db_errors(
        "record failed re-download",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def record_failed_redownload(
        self,
        download: Download,
        error_message: str,
        output: str | None,
        run_id: str | None,
    ) -> None:
        """Record that fetching a DOWNLOADED download again failed.

        The download keeps its row, status and file, so only the event is written.

        Args:
            download: The download, as read before it was fetched again.
            error_message: What failed.
            output: What yt-dlp printed for the attempt, if anything.
            run_id: The run that made the attempt, if any.

        Raises:
            DatabaseOperationError: If the insert fails.
        """
        async with self._db.session() as session:
            session.add(
                events.failed(download, error_message, 1, None, False, output, run_id)
            )
            await session.commit()

    # --- Query Methods ---

    @handle_feed_db_errors("get downloads to prune by keep_last")
    async def get_downloads_to_prune_by_keep_last(
        self, feed_id: str, keep_last: int
    ) -> list[Download]:
        """Identify downloads to prune based on 'keep_last' rule.

        Returns downloads that exceed the keep_last limit, excluding
        downloads with status ARCHIVED or SKIPPED.

        Args:
            feed_id: The feed identifier.
            keep_last: The number of most recent downloads to keep.

        Returns:
            List of Download objects that should be pruned.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        if keep_last <= 0:
            return []

        async with self._db.session() as session:
            stmt = (
                select(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.status).notin_(
                        [DownloadStatus.ARCHIVED, DownloadStatus.SKIPPED]
                    ),
                )
                .order_by(col(Download.published).desc())
                .offset(keep_last)
            )
            results = await session.execute(stmt)
            return list(results.scalars().all())

    @handle_feed_db_errors("get downloads to prune by since")
    async def get_downloads_to_prune_by_since(
        self, feed_id: str, since: datetime
    ) -> list[Download]:
        """Identify downloads published before the 'since' datetime (UTC).

        Returns downloads published before the given datetime, excluding
        downloads with status ARCHIVED or SKIPPED. The 'since' parameter
        must be a timezone-aware datetime object in UTC.

        Args:
            feed_id: The feed identifier.
            since: The cutoff datetime (must be timezone-aware UTC).

        Returns:
            List of Download objects that should be pruned.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            stmt = (
                select(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.published) < since,
                    col(Download.status).notin_(
                        [DownloadStatus.ARCHIVED, DownloadStatus.SKIPPED]
                    ),
                )
                .order_by(col(Download.published).desc())
            )
            results = await session.execute(stmt)
            return list(results.scalars().all())

    @handle_download_db_errors("retrieve download by ID")
    async def get_download_by_id(self, feed_id: str, download_id: str) -> Download:
        """Retrieve a specific download by feed and id.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.

        Returns:
            Download object for the specified feed and id.

        Raises:
            DownloadNotFoundError: If the download is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to get download by ID.", extra=log_params)
        async with self._db.session() as session:
            download = await session.get(Download, (feed_id, download_id))
            if not download:
                raise DownloadNotFoundError(
                    "Download not found.", feed_id=feed_id, download_id=download_id
                )
            return download

    @handle_feed_db_errors("retrieve downloads by ID")
    async def get_downloads_by_ids(
        self, feed_id: str, download_ids: list[str]
    ) -> dict[str, Download]:
        """Retrieve those of a feed's downloads that have one of ``download_ids``.

        Args:
            feed_id: The feed identifier.
            download_ids: The download identifiers to look for.

        Returns:
            Each download found, by its identifier; an identifier with no
            download is absent.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            results = await session.execute(
                select(Download).where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id).in_(download_ids),
                )
            )
            return {download.id: download for download in results.scalars().all()}

    @handle_download_db_errors(
        "delete download", feed_id_from="feed_id", download_id_from="download_id"
    )
    async def delete_download(self, feed_id: str, download_id: str) -> Download:
        """Delete a download and return the removed record.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.

        Returns:
            The deleted `Download` record.

        Raises:
            DownloadNotFoundError: If the download does not exist.
            DatabaseOperationError: If the delete operation fails.
        """
        log_params = {"feed_id": feed_id, "download_id": download_id}
        logger.debug("Attempting to delete download.", extra=log_params)

        async with self._db.session() as session:
            stmt = (
                delete(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id) == download_id,
                )
                .returning(Download)
            )
            result = await session.execute(stmt)
            deleted = result.scalars().first()
            await session.commit()

        if not deleted:
            raise DownloadNotFoundError(
                "Download not found.", feed_id=feed_id, download_id=download_id
            )

        logger.debug("Download deleted successfully.", extra=log_params)
        return deleted

    # --- Transcription queue ---
    #
    # An episode is in the queue while its transcription_queued_at is set, it
    # is DOWNLOADED and its feed's applied config transcribes. The newest
    # request goes first; episodes queued together go newest published first.

    @handle_feed_db_errors("queue transcriptions")
    async def queue_transcriptions(self, feed_id: str, download_ids: list[str]) -> int:
        """Queue downloaded episodes to be transcribed, again if they were before.

        Args:
            feed_id: The feed identifier.
            download_ids: The episodes; those not DOWNLOADED are left alone.

        Returns:
            How many episodes joined the queue.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id).in_(download_ids),
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                )
                .values(transcription_queued_at=datetime.now(UTC))
            )
            await session.commit()
        return self._db.as_cursor_result(result).rowcount

    @handle_feed_db_errors("dequeue transcriptions")
    async def dequeue_transcriptions(self, feed_id: str) -> int:
        """Take every episode of a feed out of the transcription queue.

        Args:
            feed_id: The feed identifier.

        Returns:
            How many episodes left the queue.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.transcription_queued_at).is_not(None),
                )
                .values(transcription_queued_at=None)
            )
            await session.commit()
        return self._db.as_cursor_result(result).rowcount

    def _queued_for_transcription(self) -> list[ColumnElement[bool]]:
        return [
            col(Download.status) == DownloadStatus.DOWNLOADED,
            col(Download.transcription_queued_at).is_not(None),
            self._feed_transcribes(),
        ]

    def _feed_transcribes(self) -> ColumnElement[bool]:
        """Whether the download's feed transcribes, as its applied config says."""
        return col(Download.feed_id).in_(
            select(col(Feed.id)).where(col(Feed.transcribe).is_(True))
        )

    def _queued_for_transcription_except(
        self, excluding: Collection[Download]
    ) -> list[ColumnElement[bool]]:
        return [
            *self._queued_for_transcription(),
            *(
                ~((col(Download.feed_id) == d.feed_id) & (col(Download.id) == d.id))
                for d in excluding
            ),
        ]

    @handle_db_errors("read the transcription queue")
    async def next_transcription(
        self, excluding: Collection[Download]
    ) -> Download | None:
        """Return the episode the transcription queue takes next.

        Args:
            excluding: Episodes not to take, such as those in progress.

        Returns:
            The episode, or None when the queue holds no other.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(Download)
                .where(*self._queued_for_transcription_except(excluding))
                .order_by(
                    col(Download.transcription_queued_at).desc(),
                    col(Download.published).desc(),
                )
                .limit(1)
            )
            return result.scalars().first()

    @handle_db_errors("count the transcription queue")
    async def count_queued_transcriptions(self, excluding: Collection[Download]) -> int:
        """Count the episodes in the transcription queue.

        Args:
            excluding: Episodes not to count, such as those in progress.

        Returns:
            How many episodes are queued.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(func.count(col(Download.id))).where(
                    *self._queued_for_transcription_except(excluding)
                )
            )
            return result.scalar_one()

    async def _end_transcription(
        self, session: AsyncSession, download: Download, values: dict[str, object]
    ) -> bool:
        """Take an episode out of the queue with how its transcription ended.

        Only the request the transcription answered is ended: if the episode
        has since left the queue, been queued again, or lost or changed its
        media, which every such transition does by clearing or renewing
        ``transcription_queued_at``, nothing is stored.

        Returns:
            Whether the episode still waited for this transcription.
        """
        result = await session.execute(
            update(Download)
            .where(
                col(Download.feed_id) == download.feed_id,
                col(Download.id) == download.id,
                *self._queued_for_transcription(),
                col(Download.transcription_queued_at)
                == download.transcription_queued_at,
            )
            .values(transcription_queued_at=None, **values)
        )
        return self._db.as_cursor_result(result).rowcount == 1

    @handle_download_db_errors(
        "record a transcription",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def finish_transcription(
        self,
        download: Download,
        audio_seconds: float,
        seconds: float,
        words: int,
        speakers: int,
        recognise: Recogniser,
        publish: Callable[[], Awaitable[None]],
    ) -> bool:
        """Record that anypod made its own transcript of an episode, publish it, and queue its chapters.

        Args:
            download: The episode, as read when its transcription started.
            audio_seconds: How long its audio is.
            seconds: How long transcribing it took.
            words: How many words the transcript has.
            speakers: How many speakers it numbers.
            recognise: Matches its voices against the stored prints, called
                once the episode is known to still wait for this transcript
                and the database is locked for writing, so the speakers it
                matches are the ones its voices are stored under; they
                replace its earlier voices and fixes (see ``replace_voices``).
            publish: Puts the transcript in place; called, before the record
                is committed, only when the episode still waits for it.

        Returns:
            Whether the transcript was published; it is not when the episode
            left the queue, was queued again or changed its media meanwhile.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            now = datetime.now(UTC)
            if not await self._end_transcription(
                session, download, {"transcribed_at": now, "chapters_queued_at": now}
            ):
                return False
            await replace_voices(session, download.feed_id, download.id, recognise)
            await publish()
            session.add(
                events.transcribed(download, audio_seconds, seconds, words, speakers)
            )
            await session.commit()
        return True

    @handle_download_db_errors(
        "record a failed transcription",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def fail_transcription(self, download: Download, error: str) -> bool:
        """Record that an episode's transcription failed, and queue its chapters; it is not retried.

        Its chapters are then the creator's alone.

        Args:
            download: The episode, as read when its transcription started.
            error: Why, as a clause ending in a full stop.

        Returns:
            Whether the failure was recorded; it is not when the episode left
            the queue, was queued again or changed its media meanwhile.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            if not await self._end_transcription(
                session, download, {"chapters_queued_at": datetime.now(UTC)}
            ):
                return False
            session.add(events.transcript_failed(download, error))
            await session.commit()
        return True

    # --- The editor ---
    #
    # An episode waits for the editor while anypod's transcript of it is newer
    # than its last edit, is not about to be replaced by a redo, and the
    # editor has not failed on it. Newest published goes first. A failure
    # stands until refresh_metadata asks for the edit again (queue_edits) or
    # a redo replaces the transcript.

    def _waiting_for_editor(self) -> list[ColumnElement[bool]]:
        return [
            col(Download.transcribed_at).is_not(None),
            col(Download.transcription_queued_at).is_(None),
            or_(
                col(Download.edited_at).is_(None),
                col(Download.edited_at) < col(Download.transcribed_at),
            ),
            ~self._edit_failed(),
        ]

    def _edit_failed(self) -> ColumnElement[bool]:
        """Whether the editor's last word on the transcript the episode has now is a failure."""
        # A commit leaves edit_failed_at in place, and earlier releases tried
        # failures again at each start, so a failure an edit followed is over.
        return and_(
            col(Download.edit_failed_at).is_not(None),
            col(Download.edit_failed_at) > col(Download.transcribed_at),
            or_(
                col(Download.edited_at).is_(None),
                col(Download.edit_failed_at) > col(Download.edited_at),
            ),
        )

    def _chapters_failed(self) -> ColumnElement[bool]:
        """Whether the last chapters run failed and nothing asked for them since."""
        return col(Download.chapters_failed_at).is_not(None) & col(
            Download.chapters_queued_at
        ).is_(None)

    @handle_db_errors("read the episodes waiting for the editor")
    async def next_for_editor(self) -> Download | None:
        """Return the newest published episode waiting for the editor.

        Returns:
            The episode, or None when none waits.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(Download)
                .where(*self._waiting_for_editor())
                .order_by(col(Download.published).desc(), col(Download.id))
                .limit(1)
            )
            return result.scalars().first()

    @handle_feed_db_errors("queue edits")
    async def queue_edits(self, feed_id: str, download_ids: list[str]) -> int:
        """Queue transcribed episodes to be edited again.

        Clearing the outcome of the last edit, failed or not, puts the
        episode back in the editor's queue. Its chapters are queued only by
        the edit's commit, so an edit that fails leaves them as they are.

        Args:
            feed_id: The feed identifier.
            download_ids: The episodes; those not DOWNLOADED or without
                anypod's transcript are left alone.

        Returns:
            How many episodes joined the queue.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id).in_(download_ids),
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                    col(Download.transcribed_at).is_not(None),
                )
                .values(edited_at=None, edit_failed_at=None)
            )
            await session.commit()
        return self._db.as_cursor_result(result).rowcount

    @handle_db_errors("read the editor's failures")
    async def editor_failures(self) -> EditorFailures:
        """Return the DOWNLOADED episodes of transcribing feeds whose edit or chapters failed and stand that way.

        An edit failure stands until the episode is edited or transcribed
        again; a chapters failure until its chapters are asked for again.

        Returns:
            The episodes, and the error of the most recent of their failures.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        edit_failed, chapters_failed = self._edit_failed(), self._chapters_failed()
        async with self._db.session() as session:
            rows = (
                await session.execute(
                    select(
                        col(Download.feed_id),
                        col(Download.id),
                        case((edit_failed, col(Download.edit_failed_at))),
                        case((chapters_failed, col(Download.chapters_failed_at))),
                    )
                    .where(
                        col(Download.status) == DownloadStatus.DOWNLOADED,
                        self._feed_transcribes(),
                        or_(edit_failed, chapters_failed),
                    )
                    .order_by(col(Download.feed_id), col(Download.id))
                )
            ).all()
            failed: dict[str, list[str]] = {}
            failures: list[tuple[datetime, EventType, str, str]] = []
            for feed_id, download_id, edit_at, chapters_at in rows:
                failed.setdefault(feed_id, []).append(download_id)
                if edit_at is not None:
                    failures.append(
                        (
                            edit_at,
                            EventType.TRANSCRIPT_EDIT_FAILED,
                            feed_id,
                            download_id,
                        )
                    )
                if chapters_at is not None:
                    failures.append(
                        (chapters_at, EventType.CHAPTERS_FAILED, feed_id, download_id)
                    )
            if not failures:
                return EditorFailures(failed, None)
            _, event_type, feed_id, download_id = max(failures)
            # The event that recorded it, unless history_retention deleted it.
            event = (
                await session.execute(
                    select(Event)
                    .where(
                        col(Event.type) == event_type,
                        col(Event.feed_id) == feed_id,
                        col(Event.download_id) == download_id,
                    )
                    .order_by(col(Event.id).desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
        return EditorFailures(failed, None if event is None else event.detail["error"])

    @handle_download_db_errors(
        "record a failed edit",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def fail_edit(self, download: Download, event: Event) -> bool:
        """Record that the editor could not edit an episode's transcript.

        Args:
            download: The episode, as read when its edit started.
            event: The ``transcript_edit_failed`` event.

        Returns:
            Whether the failure was recorded; it is not when the episode was
            transcribed again or lost its transcript meanwhile.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == download.feed_id,
                    col(Download.id) == download.id,
                    col(Download.transcribed_at) == download.transcribed_at,
                )
                .values(edit_failed_at=datetime.now(UTC))
            )
            if self._db.as_cursor_result(result).rowcount != 1:
                return False
            session.add(event)
            await session.commit()
        return True

    # --- Chapters ---
    #
    # An episode waits for its chapters while chapters_queued_at is set, it is
    # DOWNLOADED, its feed transcribes, and it waits for no transcript and, with
    # an editor set, for no edit. Writing them, or a failed run, clears it.

    def _waiting_for_chapters(self, editor_on: bool) -> list[ColumnElement[bool]]:
        clauses = [
            col(Download.status) == DownloadStatus.DOWNLOADED,
            col(Download.chapters_queued_at).is_not(None),
            col(Download.transcription_queued_at).is_(None),
            self._feed_transcribes(),
        ]
        if editor_on:
            clauses.append(~and_(*self._waiting_for_editor()))
        return clauses

    @handle_feed_db_errors("queue chapters")
    async def queue_chapters(self, feed_id: str, download_ids: list[str]) -> int:
        """Queue downloaded episodes to have their chapters written again.

        Args:
            feed_id: The feed identifier.
            download_ids: The episodes; those not DOWNLOADED are left alone.

        Returns:
            How many episodes joined the queue.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id).in_(download_ids),
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                )
                .values(chapters_queued_at=datetime.now(UTC))
            )
            await session.commit()
        return self._db.as_cursor_result(result).rowcount

    @handle_db_errors("read the episodes waiting for chapters")
    async def next_for_chapters(self, editor_on: bool) -> Download | None:
        """Return the newest published episode waiting for its chapters.

        Args:
            editor_on: Whether ``editor`` is set, so an episode waits
                for its edit first.

        Returns:
            The episode, or None when none waits.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(Download)
                .where(*self._waiting_for_chapters(editor_on))
                .order_by(col(Download.published).desc(), col(Download.id))
                .limit(1)
            )
            return result.scalars().first()

    @handle_download_db_errors(
        "record chapters",
        feed_id_from="download.feed_id",
        download_id_from="download.id",
    )
    async def write_chapters(
        self, download: Download, chapters: list[Chapter], failed: bool, event: Event
    ) -> bool:
        """Store an episode's chapters and take it out of the chapters queue.

        Only the request the chapters answer is ended: an episode asked for
        its chapters again meanwhile, transcribed again or that lost its
        media, which renews or clears ``chapters_queued_at``, keeps waiting
        and nothing is stored.

        Args:
            download: The episode, as read when its chapters were started.
            chapters: Its chapters.
            failed: Whether the run failed, so these are the creator's alone.
            event: The ``chapters_written`` or ``chapters_failed`` event.

        Returns:
            Whether the chapters were stored.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        now = datetime.now(UTC)
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == download.feed_id,
                    col(Download.id) == download.id,
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                    col(Download.chapters_queued_at) == download.chapters_queued_at,
                )
                .values(
                    chapters=chapters,
                    chapters_queued_at=None,
                    chapters_written_at=None if failed else now,
                    chapters_failed_at=now if failed else None,
                )
            )
            if self._db.as_cursor_result(result).rowcount != 1:
                return False
            session.add(event)
            await session.commit()
        return True

    # --- Holding new episodes ---
    #
    # On a feed with transcribe on, a DOWNLOADED episode that has never been
    # in the RSS is held out of it while it has processing left to do, which
    # is read from the queues' own clauses, so the hold cannot disagree with
    # them. The RSS writer releases every episode no longer held by setting
    # released_at, which is never cleared, so an episode in the RSS is never
    # held again.

    def _processing(self, editor_on: bool) -> ColumnElement[bool]:
        """Whether an episode has processing left before its feed may publish it.

        Each step is a queue the episode is in: transcription, then, while an
        editor is set, the editor's, unless the edit already failed on its
        transcript, then the chapters'. A failed transcription leaves the
        first two and joins the last; a failed chapters run leaves it.

        Args:
            editor_on: Whether ``editor`` is set.
        """
        steps = [and_(*self._queued_for_transcription())]
        if editor_on:
            steps.append(and_(*self._waiting_for_editor()))
        steps.append(col(Download.chapters_queued_at).is_not(None))
        return or_(*steps)

    def _held(self, editor_on: bool) -> ColumnElement[bool]:
        """Whether a download is held out of its feed's RSS.

        Args:
            editor_on: Whether ``editor`` is set.
        """
        return and_(
            col(Download.status) == DownloadStatus.DOWNLOADED,
            col(Download.released_at).is_(None),
            self._feed_transcribes(),
            self._processing(editor_on),
        )

    def _shown_status(self, editor_on: bool) -> ColumnElement[str]:
        """A download's status as shown: PROCESSING while held, else as stored."""
        return case(
            (self._held(editor_on), ShownStatus.PROCESSING.value),
            else_=cast(col(Download.status), String),
        )

    @handle_feed_db_errors("release held downloads")
    async def release(
        self,
        feed_id: str,
        editor_on: bool,
        publish: Callable[[list[Download]], Awaitable[int]],
    ) -> int:
        """Release the feed's downloads no longer held, and publish its RSS with them.

        The release commits only once ``publish`` has returned, so a feed
        whose RSS could not be written keeps its downloads unreleased, and
        ``feeds_to_release`` finds it again.

        Args:
            feed_id: The feed identifier.
            editor_on: Whether ``editor`` is set.
            publish: Writes the feed's RSS from every released DOWNLOADED
                download of the feed, newest first, and returns how many
                episodes it lists.

        Returns:
            What ``publish`` returned.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                    col(Download.released_at).is_(None),
                    ~self._held(editor_on),
                )
                .values(released_at=datetime.now(UTC))
            )
            released = self._db.as_cursor_result(result).rowcount
            downloads = await session.execute(
                select(Download)
                .where(
                    col(Download.feed_id) == feed_id,
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                    col(Download.released_at).is_not(None),
                )
                .order_by(col(Download.published).desc())
            )
            published = await publish(list(downloads.scalars().all()))
            await session.commit()
        if released:
            logger.info(
                "Released held episodes into the RSS.",
                extra={
                    "event": MetricEvent.EPISODE_RELEASE,
                    "feed_id": feed_id,
                    "released": released,
                },
            )
        return published

    @handle_db_errors("find feeds with downloads to release")
    async def feeds_to_release(self, editor_on: bool) -> set[str]:
        """Return the feeds with a DOWNLOADED download no longer held and not yet released.

        Args:
            editor_on: Whether ``editor`` is set.

        Returns:
            Their feed identifiers.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(col(Download.feed_id))
                .where(
                    col(Download.status) == DownloadStatus.DOWNLOADED,
                    col(Download.released_at).is_(None),
                    ~self._held(editor_on),
                )
                .distinct()
            )
            return set(result.scalars().all())

    @handle_feed_db_errors("read downloads with their shown status")
    async def get_shown_downloads(
        self, feed_id: str, download_ids: list[str], editor_on: bool
    ) -> dict[str, tuple[Download, ShownStatus]]:
        """Return a feed's downloads by ID, each with its shown status, read together.

        Args:
            feed_id: The feed identifier.
            download_ids: The downloads; those that do not exist are left out.
            editor_on: Whether ``editor`` is set.

        Returns:
            Each download and its shown status, by download ID.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(Download, self._shown_status(editor_on)).where(
                    col(Download.feed_id) == feed_id,
                    col(Download.id).in_(download_ids),
                )
            )
            return {
                download.id: (download, ShownStatus(status))
                for download, status in result.all()
            }

    @handle_feed_db_errors("get download IDs by status")
    async def get_download_ids_by_status(
        self, feed_id: str, status: DownloadStatus
    ) -> list[str]:
        """Return the IDs of a feed's downloads in one status, newest first.

        Args:
            feed_id: The feed identifier.
            status: The status.

        Returns:
            Their IDs.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(Download.id)
                .where(col(Download.feed_id) == feed_id, col(Download.status) == status)
                .order_by(col(Download.published).desc(), col(Download.id))
            )
            return list(result.scalars().all())

    @handle_feed_db_errors("get downloads by status")
    async def get_downloads_by_status(
        self,
        status_to_filter: DownloadStatus,
        feed_id: str | None = None,
        limit: int = -1,
        offset: int = 0,
        published_after: datetime | None = None,
        published_before: datetime | None = None,
    ) -> list[Download]:
        """Retrieve downloads with a specific status, newest first.

        Can be filtered by a specific feed and date ranges.

        Args:
            status_to_filter: The DownloadStatus to filter by.
            feed_id: Optional feed name to filter by.
            limit: Maximum number of records to return (-1 for no limit).
            offset: Number of records to skip (for pagination).
            published_after: Optional datetime to filter downloads published after this date (inclusive).
            published_before: Optional datetime to filter downloads published before this date (exclusive).

        Returns:
            List of Download objects matching the status and other criteria, sorted newest first.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        log_params = {
            "status": str(status_to_filter),
            "feed_id": feed_id if feed_id else "<all>",
            "limit": limit,
            "offset": offset,
            "published_after": published_after.isoformat() if published_after else None,
            "published_before": published_before.isoformat()
            if published_before
            else None,
        }
        logger.debug("Attempting to get downloads by status.", extra=log_params)
        async with self._db.session() as session:
            stmt = select(Download).where(col(Download.status) == status_to_filter)
            if feed_id:
                stmt = stmt.where(col(Download.feed_id) == feed_id)
            if published_after:
                stmt = stmt.where(col(Download.published) >= published_after)
            if published_before:
                stmt = stmt.where(col(Download.published) < published_before)

            stmt = (
                stmt.order_by(col(Download.published).desc())
                .limit(limit)
                .offset(offset)
            )

            results = await session.execute(stmt)
            return list(results.scalars().all())

    @handle_feed_db_errors("count downloads by status")
    async def count_downloads_by_status(
        self,
        status_to_filter: DownloadStatus | list[DownloadStatus],
        feed_id: str | None = None,
    ) -> int:
        """Count downloads with one or more specific statuses.

        Can be filtered by a specific feed.

        Args:
            status_to_filter: Single status or list of statuses to count.
            feed_id: Optional feed identifier to filter by.

        Returns:
            Number of downloads matching the criteria.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        log_params: dict[str, Any] = {
            "statuses": status_to_filter,
            "feed_id": feed_id,
        }
        logger.debug("Attempting to count downloads by status.", extra=log_params)

        match status_to_filter:
            case DownloadStatus() as s:
                status_where_clause = col(Download.status) == s
            case list() as ss:
                status_where_clause = col(Download.status).in_(ss)

        async with self._db.session() as session:
            stmt = select(func.count(col(Download.id))).where(status_where_clause)
            if feed_id:
                stmt = stmt.where(col(Download.feed_id) == feed_id)

            result = await session.execute(stmt)
            count = result.scalar_one_or_none()
        if count is None:
            raise DatabaseOperationError(
                "Failed to count downloads by status.",
                feed_id=feed_id,
            )
        return count

    @handle_feed_db_errors("list downloads for feed")
    async def list_downloads(
        self,
        feed_id: str,
        *,
        status: ShownStatus | None,
        title_query: str | None,
        published_after: datetime | None,
        published_before: datetime | None,
        limit: int,
        offset: int,
        editor_on: bool,
    ) -> tuple[list[tuple[Download, ShownStatus]], int]:
        """Return one page of a feed's downloads, newest first, and how many match.

        Args:
            feed_id: Feed identifier to query.
            status: Only downloads shown in this status; None for every status.
            title_query: Only downloads whose title contains this, ignoring case.
            published_after: Only downloads published at or after this time.
            published_before: Only downloads published before this time.
            limit: Maximum number of downloads to return.
            offset: Number of matching downloads to skip.
            editor_on: Whether ``editor`` is set.

        Returns:
            The page of downloads, newest first, each with its shown status,
            and the number of downloads matching the filters across all pages.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        shown = self._shown_status(editor_on)
        where: list[ColumnElement[bool]] = [col(Download.feed_id) == feed_id]
        if status is not None:
            where.append(shown == status.value)
        if title_query:
            where.append(col(Download.title).icontains(title_query, autoescape=True))
        if published_after is not None:
            where.append(col(Download.published) >= published_after)
        if published_before is not None:
            where.append(col(Download.published) < published_before)

        async with self._db.session() as session:
            page = await session.execute(
                select(Download, shown)
                .where(*where)
                .order_by(col(Download.published).desc())
                .limit(limit)
                .offset(offset)
            )
            total = await session.execute(
                select(func.count(col(Download.id))).where(*where)
            )
            return [
                (download, ShownStatus(row_status))
                for download, row_status in page.all()
            ], total.scalar_one()

    @handle_db_errors("count downloads by feed and status")
    async def count_downloads_by_feed_and_status(
        self, editor_on: bool
    ) -> dict[str, dict[ShownStatus, int]]:
        """Count downloads grouped by feed ID and shown status in a single query.

        Args:
            editor_on: Whether ``editor`` is set.

        Returns:
            Nested mapping of ``feed_id -> {ShownStatus: count}``.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        shown = self._shown_status(editor_on)
        async with self._db.session() as session:
            stmt = select(
                col(Download.feed_id), shown, func.count(col(Download.id))
            ).group_by(col(Download.feed_id), shown)
            results = await session.execute(stmt)
            counts: dict[str, dict[ShownStatus, int]] = {}
            for row_feed_id, row_status, row_count in results.all():
                feed_counts = counts.setdefault(row_feed_id, {})
                feed_counts[ShownStatus(row_status)] = int(row_count)
            return counts
