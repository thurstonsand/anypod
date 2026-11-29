"""Database access for events, the recorded history of every feed.

Events are appended and never changed. The transition methods of the other
database classes add the events their changes cause in their own
transaction; ``record`` is the one-call way for any other code to write one.
"""

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from itertools import batched
import logging
from typing import Any

from sqlalchemy import delete, func, or_, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement
from sqlmodel import col, select

from . import events
from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import Download, Event, EventType, RejectionRule, Sighting

logger = logging.getLogger(__name__)

# Entry IDs per lookup: a listing can hold tens of thousands, past SQLite's
# limit on the variables of one statement.
_LOOKUP_BATCH = 500

_DATE_RULES = (RejectionRule.BEFORE_CURSOR, RejectionRule.BEFORE_SINCE)


class EventDatabase:
    """Append events and read them back.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("record event")
    async def record(
        self,
        type: EventType,
        feed_id: str,
        summary: str,
        *,
        download_id: str | None = None,
        run_id: str | None = None,
        title: str | None = None,
        source_url: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        """Append one event that happens now.

        Args:
            type: What happened.
            feed_id: The feed it happened to.
            summary: One sentence saying what happened, in anypod's words.
            download_id: The download or source entry it concerns, if any.
            run_id: The run it happens in, if any.
            title: The download's or entry's title, if known.
            source_url: The download's or entry's URL, if known.
            detail: Facts specific to the event's type.

        Raises:
            DatabaseOperationError: If the insert fails.
        """
        await self.append(
            events.new_event(
                type,
                feed_id,
                summary,
                download_id=download_id,
                run_id=run_id,
                title=title,
                source_url=source_url,
                detail=detail,
            )
        )

    @handle_db_errors("append event")
    async def append(self, event: Event) -> None:
        """Append an event built by one of the builders in ``anypod.db.events``.

        Args:
            event: The event.

        Raises:
            DatabaseOperationError: If the insert fails.
        """
        async with self._db.session() as session:
            session.add(event)
            await session.commit()

    @handle_db_errors("record sightings")
    async def record_sightings(
        self, feed_id: str, run_id: str | None, sightings: Sequence[Sighting]
    ) -> None:
        """Record what a sync saw in the source, before it stores any download.

        Writes ``seen`` for an entry that neither an earlier event saw nor the
        feed has as a download, so a download that predates the history is
        not reported as new. Writes ``rejected`` for an entry the sync turned
        down unless the entry's last outcome was already a rejection by the
        same rule, and except for a date rule on an entry the feed has as a
        download: the listing breaks on the newest entry older than the
        cursor, which is usually the last one an earlier sync took. An entry
        a date rule rejects and the feed holds no download of is recorded as
        the one download with its URL, if there is one: a Patreon post's
        attachments share the post's URL, and the listing can break on one
        the handler did not keep.

        Args:
            feed_id: The feed synced.
            run_id: The sync's run, if any.
            sightings: Every entry the sync saw, in source order.

        Raises:
            DatabaseOperationError: If a query or the insert fails.
        """
        if not sightings:
            return
        async with self._db.session() as session:
            stored: set[str] = set()
            for batch in batched(
                list(dict.fromkeys(s.download_id for s in sightings)),
                _LOOKUP_BATCH,
                strict=False,
            ):
                stored.update(
                    (
                        await session.execute(
                            select(col(Download.id)).where(
                                col(Download.feed_id) == feed_id,
                                col(Download.id).in_(batch),
                            )
                        )
                    ).scalars()
                )
            breaks = {
                s.download_id: s.source_url
                for s in sightings
                if s.download_id not in stored
                and s.source_url is not None
                and s.rejection is not None
                and s.rejection.rule in _DATE_RULES
            }
            by_url = await self._sole_download_by_url(
                session, feed_id, {url for url in breaks.values() if url}
            )
            stored.update(by_url.values())
            sightings = [
                replace(s, download_id=by_url[url])
                if (url := breaks.get(s.download_id)) in by_url
                else s
                for s in sightings
            ]
            ids = list(dict.fromkeys(s.download_id for s in sightings))
            already_seen: set[str | None] = set()
            last_outcome: dict[str, Event] = {}
            for batch in batched(ids, _LOOKUP_BATCH, strict=False):
                already_seen.update(
                    (
                        await session.execute(
                            select(col(Event.download_id)).where(
                                col(Event.feed_id) == feed_id,
                                col(Event.type) == EventType.SEEN,
                                col(Event.download_id).in_(batch),
                            )
                        )
                    ).scalars()
                )
                last_outcome |= await self._last_outcomes(session, feed_id, batch)
            written: set[str] = set()
            for sighting in sightings:
                if sighting.download_id in written:
                    continue
                written.add(sighting.download_id)
                if (
                    sighting.download_id not in already_seen
                    and sighting.download_id not in stored
                ):
                    session.add(events.seen(feed_id, sighting, run_id))
                rejection = sighting.rejection
                if rejection is None:
                    continue
                if sighting.download_id in stored and rejection.rule in _DATE_RULES:
                    continue
                previous = last_outcome.get(sighting.download_id)
                if (
                    previous is not None
                    and previous.type == EventType.REJECTED
                    and previous.detail.get("rule") == rejection.rule.value
                ):
                    continue
                session.add(events.rejected(feed_id, sighting, rejection, run_id))
            await session.commit()

    @staticmethod
    async def _sole_download_by_url(
        session: AsyncSession, feed_id: str, source_urls: set[str]
    ) -> dict[str, str]:
        """Return the download of each URL that exactly one of the feed's downloads has.

        Args:
            session: The open session to read in.
            feed_id: The feed.
            source_urls: The URLs to look up.

        Returns:
            The ID of each URL's download, for the URLs one download has.
        """
        found: dict[str, list[str]] = {}
        for batch in batched(sorted(source_urls), _LOOKUP_BATCH, strict=False):
            for download_id, source_url in await session.execute(
                select(col(Download.id), col(Download.source_url)).where(
                    col(Download.feed_id) == feed_id,
                    col(Download.source_url).in_(batch),
                )
            ):
                found.setdefault(source_url, []).append(download_id)
        return {url: ids[0] for url, ids in found.items() if len(ids) == 1}

    @staticmethod
    async def _last_outcomes(
        session: AsyncSession, feed_id: str, download_ids: Sequence[str]
    ) -> dict[str, Event]:
        """Return each entry's latest ``rejected`` or ``queued`` event.

        Args:
            session: The open session to read in.
            feed_id: The feed.
            download_ids: The entries.

        Returns:
            The latest such event of each entry that has one.
        """
        ranked = (
            select(
                col(Event.id),
                func.row_number()
                .over(
                    partition_by=col(Event.download_id), order_by=col(Event.id).desc()
                )
                .label("rank"),
            )
            .where(
                col(Event.feed_id) == feed_id,
                col(Event.download_id).in_(download_ids),
                col(Event.type).in_([EventType.REJECTED, EventType.QUEUED]),
            )
            .subquery()
        )
        result = await session.execute(
            select(Event)
            .join(ranked, col(Event.id) == ranked.c.id)
            .where(ranked.c.rank == 1)
        )
        return {
            event.download_id: event
            for event in result.scalars()
            if event.download_id is not None
        }

    @handle_db_errors("list events")
    async def list_events(
        self,
        *,
        feed_id: str | None,
        download_id: str | None,
        run_id: str | None,
        query: str | None,
        types: Sequence[EventType] | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
    ) -> tuple[list[Event], int]:
        """Return the newest events matching every given filter, and how many match.

        Args:
            feed_id: Only this feed's events.
            download_id: Only events about this download or entry.
            run_id: Only events of this run.
            query: Only events whose title, download ID or source URL contains
                this, ignoring case.
            types: Only events of these types.
            since: Only events at or after this time.
            until: Only events at or before this time.
            limit: Maximum number of events to return.

        Returns:
            The matching events, newest first, and the number that match in all.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        where: list[ColumnElement[bool]] = []
        if feed_id is not None:
            where.append(col(Event.feed_id) == feed_id)
        if download_id is not None:
            where.append(col(Event.download_id) == download_id)
        if run_id is not None:
            where.append(col(Event.run_id) == run_id)
        if query:
            where.append(
                or_(
                    col(Event.title).icontains(query, autoescape=True),
                    col(Event.download_id).icontains(query, autoescape=True),
                    col(Event.source_url).icontains(query, autoescape=True),
                )
            )
        if types:
            where.append(col(Event.type).in_(types))
        if since is not None:
            where.append(col(Event.at) >= since)
        if until is not None:
            where.append(col(Event.at) <= until)

        async with self._db.session() as session:
            # pysqlite starts no transaction for a SELECT; one read transaction
            # makes the count describe the same rows as the page.
            await session.execute(text("BEGIN"))
            page = (
                await session.execute(
                    select(Event)
                    .where(*where)
                    .order_by(col(Event.at).desc(), col(Event.id).desc())
                    .limit(limit)
                )
            ).scalars()
            events_page = list(page)
            if len(events_page) < limit:
                return events_page, len(events_page)
            total = (
                await session.execute(
                    select(func.count()).select_from(Event).where(*where)
                )
            ).scalar_one()
            return events_page, total

    @handle_db_errors("list events of runs")
    async def events_of_runs(
        self, run_ids: Sequence[str], limit_per_run: int
    ) -> dict[str, list[Event]]:
        """Return each run's newest events.

        Args:
            run_ids: The runs.
            limit_per_run: Maximum number of events per run.

        Returns:
            Each run's events, newest first; a run with none maps to an empty list.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        by_run: dict[str, list[Event]] = {run_id: [] for run_id in run_ids}
        if not run_ids:
            return by_run
        ranked = (
            select(
                col(Event.id),
                func.row_number()
                .over(
                    partition_by=col(Event.run_id),
                    order_by=(col(Event.at).desc(), col(Event.id).desc()),
                )
                .label("rank"),
            )
            .where(col(Event.run_id).in_(list(run_ids)))
            .subquery()
        )
        async with self._db.session() as session:
            result = await session.execute(
                select(Event)
                .join(ranked, col(Event.id) == ranked.c.id)
                .where(ranked.c.rank <= limit_per_run)
                .order_by(col(Event.at).desc(), col(Event.id).desc())
            )
            for event in result.scalars():
                assert event.run_id is not None
                by_run[event.run_id].append(event)
        return by_run

    @handle_db_errors("check for a feed's events")
    async def has_feed_events(self, feed_id: str) -> bool:
        """Return whether any event of the feed is held.

        Args:
            feed_id: The feed identifier.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            found = await session.execute(
                select(col(Event.id)).where(col(Event.feed_id) == feed_id).limit(1)
            )
            return found.first() is not None

    @handle_db_errors("read the oldest event's time")
    async def oldest_at(self) -> datetime | None:
        """Return when the oldest event held happened, or None when none is held.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            return (await session.execute(select(func.min(col(Event.at))))).scalar_one()

    @handle_db_errors("delete old events")
    async def delete_before(self, cutoff: datetime) -> int:
        """Delete every event older than ``cutoff``.

        Args:
            cutoff: Events before this time are deleted.

        Returns:
            How many events were deleted.

        Raises:
            DatabaseOperationError: If the delete fails.
        """
        async with self._db.session() as session:
            result = await session.execute(delete(Event).where(col(Event.at) < cutoff))
            await session.commit()
            return self._db.as_cursor_result(result).rowcount
