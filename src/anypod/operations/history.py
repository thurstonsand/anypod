"""The recorded history of every feed, and the service that reads it."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import EventDatabase, FeedDatabase
from ..db.types import Event, EventType
from .feed_checks import require_known_feed


class EventResult(BaseModel):
    """One thing that happened, as anypod recorded it at the moment it happened.

    Attributes:
        at: When it happened.
        type: What happened.
        feed_id: The feed it happened to.
        download_id: The download or source entry it concerns, if any.
        run_id: The run it happened in, if any.
        title: The download's or entry's title, if known.
        summary: One sentence saying what happened.
        detail: Facts specific to the event's type.
    """

    at: datetime
    type: EventType
    feed_id: str
    download_id: str | None
    run_id: str | None
    title: str | None
    summary: str
    detail: dict[str, Any]

    @classmethod
    def from_event(cls, event: Event) -> EventResult:
        """Build the result from an event's row.

        Args:
            event: The event's database row.

        Returns:
            The event as callers see it.
        """
        return cls(
            at=event.at,
            type=event.type,
            feed_id=event.feed_id,
            download_id=event.download_id,
            run_id=event.run_id,
            title=event.title,
            summary=event.summary,
            detail=event.detail,
        )


class History(BaseModel):
    """The newest events matching a query.

    Attributes:
        events: The matching events, newest first.
        truncated: How many older events matched and were cut.
        recorded_since: When the oldest event held happened, whatever the
            filters; None when none is held. Nothing before it is recorded.
    """

    events: list[EventResult]
    truncated: int
    recorded_since: datetime | None


class GetHistory:
    """Read the recorded timeline of events, newest first.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _event_db: Event database.
    """

    def __init__(
        self, config_store: ConfigStore, feed_db: FeedDatabase, event_db: EventDatabase
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._event_db = event_db

    async def __call__(
        self,
        feed_id: str | None,
        download_id: str | None,
        query: str | None,
        run_id: str | None,
        types: Sequence[EventType] | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
    ) -> History:
        """Return the newest events matching every given filter.

        Args:
            feed_id: Only this feed's events.
            download_id: Only events about this download or source entry.
            query: Only events whose download title, download ID or source URL
                contains this, ignoring case.
            run_id: Only events of this run.
            types: Only events of these types.
            since: Only events at or after this time.
            until: Only events at or before this time.
            limit: Maximum number of events to return.

        Returns:
            The matching events, newest first, and how many older ones were cut.

        Raises:
            UnknownFeedError: If ``feed_id`` is neither configured, in the
                database, nor named by any event; a purged feed's events keep
                it readable.
            DatabaseOperationError: If the query fails.
        """
        if (
            feed_id is not None
            and feed_id not in self._config_store.feeds
            and not await self._event_db.has_feed_events(feed_id)
        ):
            await require_known_feed(self._config_store, self._feed_db, feed_id)
        events, total = await self._event_db.list_events(
            feed_id=feed_id,
            download_id=download_id,
            run_id=run_id,
            query=query,
            types=types,
            since=since,
            until=until,
            limit=limit,
        )
        return History(
            events=[EventResult.from_event(event) for event in events],
            truncated=total - len(events),
            recorded_since=await self._event_db.oldest_at(),
        )
