"""Database access layer for application-wide state."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import update
from sqlmodel import col

from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types.app_state import AppState


class AppStateDatabase:
    """Manage persistence of application-wide state.

    Provides the method that updates the single "global" state row.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("conditional update yt-dlp timestamp")
    async def update_yt_dlp_timestamp_if_stale(self, min_interval: timedelta) -> bool:
        """Update yt-dlp timestamp if enough time has passed since last update.

        Args:
            min_interval: Minimum time that must pass before allowing update.

        Returns:
            True if the timestamp was updated, False if too recent.
        """
        now = datetime.now(UTC)
        cutoff = now - min_interval

        async with self._db.session() as session:
            stmt = (
                update(AppState)
                .where(col(AppState.id) == "global")
                .where(col(AppState.last_yt_dlp_update) <= cutoff)
                .values(last_yt_dlp_update=now)
            )
            result = await session.execute(stmt)
            await session.commit()
            cursor_result = self._db.as_cursor_result(result)
            return cursor_result.rowcount > 0
