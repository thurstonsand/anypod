"""Database access for clips."""

from datetime import datetime
import logging

from sqlalchemy import delete, update
from sqlmodel import col, select

from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import Clip, ClipCaptions, ClipStatus

logger = logging.getLogger(__name__)


class ClipDatabase:
    """Manage persistence of clips.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("add clip")
    async def add_clip(self, clip: Clip) -> None:
        """Store a new clip.

        Args:
            clip: The clip to store.

        Raises:
            DatabaseOperationError: If the insert fails, such as for a clip
                cut from the same arguments, captions among them, as one
                already stored. Clips cut without a captions argument never
                conflict.
        """
        async with self._db.session() as session:
            session.add(clip)
            await session.commit()

    @handle_db_errors("get clip")
    async def get_clip(self, clip_id: str) -> Clip | None:
        """Return one clip, or None when no clip has that ID.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            return await session.get(Clip, clip_id)

    @handle_db_errors("find clip")
    async def find_clip(
        self,
        feed_id: str,
        download_id: str,
        start: float,
        end: float,
        audio_only: bool,
        title: str,
        captions: ClipCaptions | None,
    ) -> Clip | None:
        """Return the clip asked for with exactly these arguments, if there is one.

        Args:
            feed_id: The feed identifier.
            download_id: The episode it was cut from.
            start: The start asked for, in seconds.
            end: The end asked for, in seconds.
            audio_only: Whether the sound alone was asked for.
            title: Its title.
            captions: The captions asked for, or None when left out.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = select(Clip).where(
            col(Clip.feed_id) == feed_id,
            col(Clip.download_id) == download_id,
            col(Clip.asked_start) == start,
            col(Clip.asked_end) == end,
            col(Clip.audio_only) == audio_only,
            col(Clip.title) == title,
            col(Clip.asked_captions).is_(None)
            if captions is None
            else col(Clip.asked_captions) == captions,
        )
        async with self._db.session() as session:
            return (await session.execute(stmt)).scalars().first()

    @handle_db_errors("list clips")
    async def list_clips(
        self,
        *,
        clip_id: str | None,
        feed_id: str | None,
        download_id: str | None,
        status: ClipStatus | None,
        opened_before: datetime | None,
    ) -> list[Clip]:
        """Return every clip matching each given filter, newest first.

        Args:
            clip_id: Only the clip with this ID; None for every clip.
            feed_id: Only clips of this feed; None for every feed.
            download_id: Only clips of this episode; None for every episode.
            status: Only clips in this status; None for both.
            opened_before: Only clips last opened before this time; None
                for every clip.

        Returns:
            The matching clips, most recently cut first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = select(Clip)
        if clip_id is not None:
            stmt = stmt.where(col(Clip.id) == clip_id)
        if feed_id is not None:
            stmt = stmt.where(col(Clip.feed_id) == feed_id)
        if download_id is not None:
            stmt = stmt.where(col(Clip.download_id) == download_id)
        if status is not None:
            stmt = stmt.where(col(Clip.status) == status)
        if opened_before is not None:
            stmt = stmt.where(col(Clip.last_opened_at) < opened_before)
        stmt = stmt.order_by(col(Clip.created_at).desc(), col(Clip.id))
        async with self._db.session() as session:
            return list((await session.execute(stmt)).scalars().all())

    @handle_db_errors("mark clip ready")
    async def mark_ready(self, clip_id: str) -> bool:
        """Mark a clip's file ready to play.

        Returns:
            Whether the clip was still there to mark.

        Raises:
            DatabaseOperationError: If the update fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                update(Clip)
                .where(col(Clip.id) == clip_id)
                .values(status=ClipStatus.READY)
            )
            await session.commit()
            return self._db.as_cursor_result(result).rowcount == 1

    @handle_db_errors("mark clip opened")
    async def mark_opened(
        self, clip_id: str, at: datetime, unless_since: datetime
    ) -> None:
        """Record that a clip's page or file was opened.

        A player reads a file in many requests, so a clip opened again soon
        after is not written again.

        Args:
            clip_id: The clip.
            at: When it was opened.
            unless_since: Leave the clip alone when it was last opened at or
                after this time.

        Raises:
            DatabaseOperationError: If the update fails.
        """
        async with self._db.session() as session:
            await session.execute(
                update(Clip)
                .where(
                    col(Clip.id) == clip_id,
                    col(Clip.last_opened_at) < unless_since,
                )
                .values(last_opened_at=at)
            )
            await session.commit()

    @handle_db_errors("delete clip")
    async def delete_clip(self, clip_id: str) -> None:
        """Delete a clip's row, if it is still there.

        Raises:
            DatabaseOperationError: If the delete fails.
        """
        async with self._db.session() as session:
            await session.execute(delete(Clip).where(col(Clip.id) == clip_id))
            await session.commit()
        logger.debug("Clip deleted.", extra={"clip_id": clip_id})
