"""Database management for Anypod feeds.

This module provides the Feed dataclass and related enums for feed-related
database operations.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
import logging
from typing import Any

from sqlalchemy import delete, update
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from ..config.types import PodcastCategories, PodcastType
from ..exceptions import DatabaseOperationError, FeedNotFoundError, NotFoundError
from . import events
from .decorators import handle_db_errors, handle_feed_db_errors
from .layer_db import delete_feed_layers
from .sqlalchemy_core import SqlalchemyCore
from .types import Clip, CursorCause, Download, Event, Feed, SourceType

logger = logging.getLogger(__name__)


class FeedDatabase:
    """Manage all database operations for feeds.

    Handles database initialization, CRUD operations, and queries for feed
    records using SQLAlchemy as the backend.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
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

    # --- CRUD Operations ---
    @handle_feed_db_errors("upsert feed", feed_id_from="feed.id")
    async def upsert_feed(
        self,
        feed: Feed,
        cursor_cause: CursorCause | None = None,
        run_id: str | None = None,
    ) -> None:
        """Insert or update a feed in the feeds table.

        If a feed with the same id exists, it will be updated. An update that
        moves the existing feed's sync cursor writes ``cursor_moved`` with
        ``cursor_cause`` in the same transaction, and needs one.

        Args:
            feed: The Feed object to insert or update.
            cursor_cause: Why the update moves the sync cursor; None for an
                insert or an update that leaves the cursor where it is.
            run_id: The run making the change, if any.

        Raises:
            DatabaseOperationError: If the update moves the cursor without a
                cause, or the database operation fails.
        """
        log_params = {"feed_id": feed.id}
        logger.debug("Attempting to upsert feed record.", extra=log_params)
        async with self._db.session() as session:
            before = (
                await session.execute(
                    select(Feed.last_successful_sync).where(col(Feed.id) == feed.id)
                )
            ).scalar_one_or_none()
            if before is not None and before != feed.last_successful_sync:
                if cursor_cause is None:
                    raise DatabaseOperationError(
                        "An update that moves the sync cursor needs its cause.",
                        feed_id=feed.id,
                    )
                session.add(
                    events.cursor_moved(
                        feed.id, before, feed.last_successful_sync, cursor_cause, run_id
                    )
                )
            data = feed.model_dump_for_insert()

            stmt = insert(Feed).values(**data)

            # Don't include primary keys in the update
            data.pop("id", None)
            stmt = stmt.on_conflict_do_update(index_elements=["id"], set_=data)
            await session.execute(stmt)
            await session.commit()
        logger.debug("Upsert feed record execution complete.", extra=log_params)

    @handle_feed_db_errors("purge feed")
    async def purge_feed(self, feed_id: str, files: int, run_id: str) -> int:
        """Delete a feed's row, downloads, clips, history and transcript layers, and write ``feed_purged``.

        One transaction, so a failure leaves the feed as it was and the purge
        can be asked for again; ``feed_purged`` is all that remains of the
        feed's history. A feed without a row has only its history deleted.

        Args:
            feed_id: The feed identifier.
            files: How many of the feed's files the purge deleted first.
            run_id: The apply run purging it.

        Returns:
            Number of downloads deleted.

        Raises:
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            downloads = await session.execute(
                delete(Download).where(col(Download.feed_id) == feed_id)
            )
            await session.execute(delete(Clip).where(col(Clip.feed_id) == feed_id))
            await delete_feed_layers(session, feed_id)
            await session.execute(delete(Feed).where(col(Feed.id) == feed_id))
            await session.execute(delete(Event).where(col(Event.feed_id) == feed_id))
            deleted = self._db.as_cursor_result(downloads).rowcount
            session.add(events.feed_purged(feed_id, deleted, files, run_id))
            await session.commit()
        logger.debug(
            "Feed purged.", extra={"feed_id": feed_id, "downloads_deleted": deleted}
        )
        return deleted

    @handle_feed_db_errors("get feed by ID")
    async def get_feed_by_id(self, feed_id: str) -> Feed:
        """Retrieve a specific feed by ID.

        Args:
            feed_id: The feed identifier.

        Returns:
            Feed object for the specified ID.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
            ValueError: If unable to parse row into a Feed object.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Attempting to get feed by ID.", extra=log_params)
        async with self._db.session() as session:
            feed = await session.get(Feed, feed_id)
            if not feed:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id)
            return feed

    @handle_db_errors("get feeds")
    async def get_feeds(self, enabled: bool | None = None) -> list[Feed]:
        """Get all feeds, or filter by enabled status if provided.

        Args:
            enabled: Optional filter by enabled status. If None, returns all feeds.

        Returns:
            List of Feed objects matching the criteria.

        Raises:
            DatabaseOperationError: If the database query fails.
            ValueError: If unable to parse a row into a Feed object.
        """
        log_params = {"enabled_filter": enabled or "no_filter"}
        logger.debug("Attempting to get feeds.", extra=log_params)

        async with self._db.session() as session:
            stmt = select(Feed)
            if enabled is not None:
                stmt = stmt.where(col(Feed.is_enabled) == enabled)
            stmt = stmt.order_by(col(Feed.id))

            result = await session.execute(stmt)
            return list(result.scalars().all())

    @handle_feed_db_errors("mark sync success")
    async def mark_sync_success(
        self, feed_id: str, sync_time: datetime, run_id: str | None
    ) -> None:
        """Move the sync cursor to ``sync_time`` and reset consecutive_failures to 0.

        Writes ``cursor_moved`` in the same transaction when the cursor moves
        to another day: yt-dlp compares upload dates against the cursor's day,
        so a move within one day changes nothing a sync takes, and the run
        records the exact cursor either way.

        Args:
            feed_id: The feed identifier.
            sync_time: The new sync cursor: when the successful sync's fetch began.
            run_id: The sync's run, if any.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Attempting to mark sync success for feed.", extra=log_params)
        async with self._db.session() as session:
            feed = await session.get(Feed, feed_id)
            if feed is None:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id)
            before = feed.last_successful_sync
            feed.last_successful_sync = sync_time
            feed.consecutive_failures = 0
            session.add(feed)
            if sync_time.date() != before.date():
                session.add(
                    events.cursor_moved(
                        feed_id, before, sync_time, CursorCause.SYNC, run_id
                    )
                )
            await session.commit()
        logger.debug("Feed sync success marked.", extra=log_params)

    @handle_feed_db_errors("mark sync failure")
    async def mark_sync_failure(
        self, feed_id: str, sync_time: datetime | None = None
    ) -> None:
        """Set last_failed_sync to current timestamp, increment consecutive_failures.

        Args:
            feed_id: The feed identifier.
            sync_time: The time to set the last_failed_sync to. If None, the current time is used.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Attempting to mark sync failure for feed.", extra=log_params)
        async with self._db.session() as session:
            stmt = (
                update(Feed)
                .where(col(Feed.id) == feed_id)
                .values(
                    last_failed_sync=sync_time or datetime.now(UTC),
                    consecutive_failures=col(Feed.consecutive_failures) + 1,
                )
            )

            try:
                self._db.assert_exactly_one_row_affected(
                    await session.execute(stmt), feed_id=feed_id
                )
            except NotFoundError as e:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id) from e
            await session.commit()
        logger.warning("Feed sync failure marked.", extra=log_params)

    @handle_feed_db_errors("rewind sync cursor")
    async def rewind_sync_cursor(
        self, feed_id: str, cursor: datetime, run_id: str | None
    ) -> None:
        """Move last_successful_sync back to ``cursor`` so the next fetch starts there.

        Writes ``cursor_moved`` in the same transaction when the cursor changes.

        Args:
            feed_id: The feed identifier.
            cursor: The new sync cursor, which must not be later than the current one.
            run_id: The run rewinding it, if any.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If ``cursor`` is later than the current cursor
                or the database operation fails.
        """
        log_params = {"feed_id": feed_id, "cursor": cursor.isoformat()}
        logger.debug("Attempting to rewind sync cursor for feed.", extra=log_params)
        async with self._db.session() as session:
            feed = await session.get(Feed, feed_id)
            if feed is None:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id)
            if cursor > feed.last_successful_sync:
                raise DatabaseOperationError(
                    "A sync cursor can only move back.", feed_id=feed_id
                )
            before = feed.last_successful_sync
            feed.last_successful_sync = cursor
            session.add(feed)
            if cursor != before:
                session.add(
                    events.cursor_moved(
                        feed_id, before, cursor, CursorCause.REWIND, run_id
                    )
                )
            await session.commit()
        logger.info("Feed sync cursor rewound.", extra=log_params)

    @handle_feed_db_errors("mark RSS generated")
    async def mark_rss_generated(self, feed_id: str) -> None:
        """Set last_rss_generation to the current timestamp.

        Args:
            feed_id: The feed identifier.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
        """
        log_params = {"feed_id": feed_id}
        logger.debug("Attempting to mark RSS generated for feed.", extra=log_params)
        async with self._db.session() as session:
            stmt = (
                update(Feed)
                .where(col(Feed.id) == feed_id)
                .values(
                    last_rss_generation=datetime.now(UTC),
                )
            )
            try:
                self._db.assert_exactly_one_row_affected(
                    await session.execute(stmt), feed_id=feed_id
                )
            except NotFoundError as e:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id) from e
            await session.commit()
        logger.debug("RSS generation marked for feed.", extra=log_params)

    @handle_feed_db_errors("retire feed")
    async def retire_feed(self, feed_id: str, run_id: str | None) -> None:
        """Disable a feed the config no longer lists, and write ``feed_retired``.

        Its ``transcribe`` is turned off too, so a config that lists it again
        with ``transcribe: true`` turns transcription on and queues its
        episodes.

        Args:
            feed_id: The feed identifier.
            run_id: The run retiring it, if any.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
        """
        async with self._db.session() as session:
            stmt = (
                update(Feed)
                .where(col(Feed.id) == feed_id)
                .values(is_enabled=False, transcribe=False)
            )
            try:
                self._db.assert_exactly_one_row_affected(
                    await session.execute(stmt), feed_id=feed_id
                )
            except NotFoundError as e:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id) from e
            session.add(events.feed_retired(feed_id, run_id))
            await session.commit()
        logger.debug("Feed retired.", extra={"feed_id": feed_id})

    @handle_feed_db_errors("update feed metadata")
    async def update_feed_metadata(
        self,
        feed_id: str,
        *,
        source_type: SourceType | None = None,
        title: str | None = None,
        subtitle: str | None = None,
        description: str | None = None,
        language: str | None = None,
        author: str | None = None,
        author_email: str | None = None,
        remote_image_url: str | None = None,
        category: PodcastCategories | None = None,
        podcast_type: PodcastType | None = None,
        explicit: bool | None = None,
        since: datetime | None = None,
        keep_last: int | None = None,
    ) -> None:
        """Update feed metadata fields; no-op if all metadata fields are None.

        Args:
            feed_id: The feed identifier.
            source_type: Optional new source type.
            title: Optional new title.
            subtitle: Optional new subtitle.
            description: Optional new description.
            language: Optional new language.
            author: Optional new author.
            author_email: Optional new author email.
            remote_image_url: Optional new image URL.
            category: Optional new category.
            podcast_type: Optional new podcast type.
            explicit: Optional new explicit flag.
            since: Optional new since date.
            keep_last: Optional new keep_last value.

        Raises:
            FeedNotFoundError: If the feed is not found.
            DatabaseOperationError: If the database operation fails.
        """
        # Build update dictionary with only non-None values
        updates: dict[str, Any] = {}
        if source_type is not None:
            updates["source_type"] = source_type
        if title is not None:
            updates["title"] = title
        if subtitle is not None:
            updates["subtitle"] = subtitle
        if description is not None:
            updates["description"] = description
        if language is not None:
            updates["language"] = language
        if author is not None:
            updates["author"] = author
        if author_email is not None:
            updates["author_email"] = author_email
        if remote_image_url is not None:
            updates["remote_image_url"] = remote_image_url
        if category is not None:
            updates["category"] = category
        if podcast_type is not None:
            updates["podcast_type"] = podcast_type
        if explicit is not None:
            updates["explicit"] = explicit
        if since is not None:
            updates["since"] = since
        if keep_last is not None:
            updates["keep_last"] = keep_last

        # No-op if all fields are None
        if not updates:
            logger.debug(
                "No metadata fields provided for update, skipping.",
                extra={"feed_id": feed_id},
            )
            return

        log_params = {"feed_id": feed_id, "updated_fields": list(updates.keys())}
        logger.debug("Attempting to update feed metadata.", extra=log_params)
        async with self._db.session() as session:
            stmt = update(Feed).where(col(Feed.id) == feed_id).values(**updates)
            try:
                self._db.assert_exactly_one_row_affected(
                    await session.execute(stmt), feed_id=feed_id
                )
            except NotFoundError as e:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id) from e
            await session.commit()
        logger.debug("Feed metadata updated.", extra=log_params)
