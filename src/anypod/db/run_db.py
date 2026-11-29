"""Database access for runs.

A run's row moves through QUEUED, RUNNING and one finished status only
through the transition methods here, each of which checks the status it
expects to leave. Starting and finishing write ``run_started`` and
``run_finished`` in the same transaction.
"""

from collections.abc import Callable
from datetime import UTC, datetime
import logging

from sqlalchemy import and_, delete, func, update
from sqlmodel import col, select

from ..exceptions import DatabaseOperationError, RunNotFoundError
from . import events
from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import Event, Run, RunKind, RunStatus

logger = logging.getLogger(__name__)

_UNFINISHED = (RunStatus.QUEUED, RunStatus.RUNNING)
# A capture only reads a source for a preview, which is a dry run, so it
# writes no history; its row alone records it.
_RECORDED = frozenset(RunKind) - {RunKind.CAPTURE}


class RunDatabase:
    """Manage persistence of runs.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    async def _transition(
        self,
        run_id: str,
        from_statuses: tuple[RunStatus, ...],
        values: dict[str, object],
        event: Callable[[Run], Event] | None,
    ) -> Run:
        """Update a run that is in one of ``from_statuses`` and return the new row.

        Args:
            run_id: The run identifier.
            from_statuses: Statuses the run may be in for the update to apply.
            values: Column values to set.
            event: Builds the event the change writes, in the same transaction,
                from the updated run; None for a change that writes none.

        Returns:
            The run after the update.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If the run is not in one of ``from_statuses``.
        """
        async with self._db.session() as session:
            stmt = (
                update(Run)
                .where(
                    col(Run.id) == run_id,
                    col(Run.status).in_(from_statuses),
                )
                .values(**values)
            )
            result = await session.execute(stmt)
            if self._db.as_cursor_result(result).rowcount == 0:
                existing = await session.get(Run, run_id)
                if existing is None:
                    raise RunNotFoundError("Run not found.", run_id=run_id)
                raise DatabaseOperationError(
                    f"Run {run_id} is {existing.status}, expected one of "
                    f"{', '.join(from_statuses)}.",
                    feed_id=existing.feed_id,
                )
            run = await session.get_one(Run, run_id, populate_existing=True)
            if event is not None and run.kind in _RECORDED:
                session.add(event(run))
            await session.commit()
            return run

    @handle_db_errors("create run")
    async def create_run(self, run: Run) -> None:
        """Insert a new run, which must be QUEUED.

        Args:
            run: The run to insert.

        Raises:
            DatabaseOperationError: If the run is not QUEUED or the insert fails.
        """
        if run.status != RunStatus.QUEUED:
            raise DatabaseOperationError(
                f"A new run must be queued, not {run.status}.", feed_id=run.feed_id
            )
        async with self._db.session() as session:
            session.add(run)
            await session.commit()
        logger.debug(
            "Run created.",
            extra={"run_id": run.id, "feed_id": run.feed_id, "kind": run.kind},
        )

    @handle_db_errors("start run")
    async def start_run(self, run_id: str, config_revision: str) -> Run:
        """Move a QUEUED run to RUNNING and record when it started.

        Args:
            run_id: The run identifier.
            config_revision: The revision of ``feeds.yaml`` the run works with.

        Returns:
            The run, now RUNNING.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If the run is not QUEUED or the update fails.
        """
        return await self._transition(
            run_id,
            (RunStatus.QUEUED,),
            {
                "status": RunStatus.RUNNING,
                "started_at": datetime.now(UTC),
                "config_revision": config_revision,
            },
            events.run_started,
        )

    @handle_db_errors("save run progress")
    async def save_progress(self, run: Run) -> None:
        """Store a RUNNING run's phase, current download, counts, errors and cursor.

        Args:
            run: The run carrying its progress so far.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If the run is not RUNNING or the update fails.
        """
        await self._transition(
            run.id,
            (RunStatus.RUNNING,),
            {
                "phase": run.phase,
                "current_download_id": run.current_download_id,
                "current_title": run.current_title,
                "current_started_at": run.current_started_at,
                "seen_count": run.seen_count,
                "queued_count": run.queued_count,
                "downloaded_count": run.downloaded_count,
                "failed_count": run.failed_count,
                "archived_count": run.archived_count,
                "errors": run.errors,
                "sync_cursor_before": run.sync_cursor_before,
                "sync_cursor_after": run.sync_cursor_after,
            },
            None,
        )

    @handle_db_errors("finish run")
    async def finish_run(self, run_id: str, status: RunStatus) -> Run:
        """Move a RUNNING run to SUCCEEDED or FAILED and record when it finished.

        Args:
            run_id: The run identifier.
            status: SUCCEEDED or FAILED.

        Returns:
            The finished run.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If ``status`` is not SUCCEEDED or FAILED, the
                run is not RUNNING, or the update fails.
        """
        if status not in (RunStatus.SUCCEEDED, RunStatus.FAILED):
            raise DatabaseOperationError(
                f"A run cannot finish as {status}; use succeeded or failed."
            )
        return await self._transition(
            run_id,
            (RunStatus.RUNNING,),
            {
                "status": status,
                "finished_at": datetime.now(UTC),
                "current_download_id": None,
                "current_title": None,
                "current_started_at": None,
            },
            events.run_finished,
        )

    @handle_db_errors("interrupt run")
    async def interrupt_run(self, run_id: str) -> Run:
        """Mark a QUEUED or RUNNING run INTERRUPTED because it was cancelled.

        Args:
            run_id: The run identifier.

        Returns:
            The interrupted run.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If the run already finished or the update fails.
        """
        return await self._transition(
            run_id,
            _UNFINISHED,
            {
                "status": RunStatus.INTERRUPTED,
                "finished_at": datetime.now(UTC),
                "current_download_id": None,
                "current_title": None,
                "current_started_at": None,
            },
            events.run_finished,
        )

    @handle_db_errors("interrupt unfinished runs")
    async def interrupt_unfinished_runs(self) -> int:
        """Mark every QUEUED or RUNNING run INTERRUPTED.

        Called at startup: any run still unfinished belonged to a process that
        has stopped.

        Returns:
            Number of runs marked INTERRUPTED.

        Raises:
            DatabaseOperationError: If the update fails.
        """
        async with self._db.session() as session:
            unfinished = list(
                (
                    await session.execute(
                        select(col(Run.id)).where(col(Run.status).in_(_UNFINISHED))
                    )
                ).scalars()
            )
            await session.execute(
                update(Run)
                .where(col(Run.id).in_(unfinished))
                .values(
                    status=RunStatus.INTERRUPTED,
                    finished_at=datetime.now(UTC),
                    current_download_id=None,
                    current_title=None,
                    current_started_at=None,
                )
            )
            for run_id in unfinished:
                run = await session.get_one(Run, run_id, populate_existing=True)
                if run.kind in _RECORDED:
                    session.add(events.run_finished(run))
            await session.commit()
            return len(unfinished)

    @handle_db_errors("delete old runs")
    async def delete_finished_before(self, cutoff: datetime) -> int:
        """Delete every run that finished before ``cutoff``.

        Args:
            cutoff: Runs that finished before this time are deleted; unfinished
                runs are kept whatever their age.

        Returns:
            How many runs were deleted.

        Raises:
            DatabaseOperationError: If the delete fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                delete(Run).where(col(Run.finished_at) < cutoff)
            )
            await session.commit()
            return self._db.as_cursor_result(result).rowcount

    @handle_db_errors("get run")
    async def get_run(self, run_id: str) -> Run:
        """Return one run.

        Args:
            run_id: The run identifier.

        Returns:
            The run.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            run = await session.get(Run, run_id)
            if run is None:
                raise RunNotFoundError("Run not found.", run_id=run_id)
            return run

    @handle_db_errors("list runs")
    async def list_runs(
        self,
        *,
        feed_id: str | None,
        kind: RunKind | None,
        status: RunStatus | None,
        since: datetime | None,
        limit: int,
    ) -> list[Run]:
        """Return runs matching every given filter, newest first.

        Args:
            feed_id: Only runs of this feed; None for every feed.
            kind: Only runs of this kind; None for every kind.
            status: Only runs in this status; None for every status.
            since: Only runs requested at or after this time; None for all time.
            limit: Maximum number of runs to return.

        Returns:
            The matching runs, most recently requested first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = select(Run)
        if feed_id is not None:
            stmt = stmt.where(col(Run.feed_id) == feed_id)
        if kind is not None:
            stmt = stmt.where(col(Run.kind) == kind)
        if status is not None:
            stmt = stmt.where(col(Run.status) == status)
        if since is not None:
            stmt = stmt.where(col(Run.queued_at) >= since)
        stmt = stmt.order_by(col(Run.queued_at).desc()).limit(limit)
        async with self._db.session() as session:
            result = await session.execute(stmt)
            return list(result.scalars().all())

    @handle_db_errors("count runs")
    async def count_runs(self, status: RunStatus) -> int:
        """Count runs in one status.

        Args:
            status: The status to count.

        Returns:
            Number of runs in ``status``.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                select(func.count(col(Run.id))).where(col(Run.status) == status)
            )
            return result.scalar_one()

    @handle_db_errors("get last finished runs")
    async def get_last_finished_runs(self, kind: RunKind | None) -> dict[str, Run]:
        """Return each feed's most recently finished run.

        Args:
            kind: Only runs of this kind; None for every kind.

        Returns:
            Mapping of feed ID to its latest finished run, for feeds that have one.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        latest = select(
            col(Run.feed_id),
            func.max(col(Run.finished_at)).label("finished_at"),
        ).where(col(Run.finished_at).is_not(None))
        if kind is not None:
            latest = latest.where(col(Run.kind) == kind)
        latest = latest.group_by(col(Run.feed_id)).subquery()
        stmt = select(Run).join(
            latest,
            and_(
                col(Run.feed_id) == latest.c.feed_id,
                col(Run.finished_at) == latest.c.finished_at,
            ),
        )
        if kind is not None:
            stmt = stmt.where(col(Run.kind) == kind)
        async with self._db.session() as session:
            result = await session.execute(stmt)
            return {run.feed_id: run for run in result.scalars().all()}

    @handle_db_errors("delete feed runs")
    async def delete_feed_runs(self, feed_id: str) -> int:
        """Delete a feed's finished runs.

        Runs still queued or running keep their rows, which their tasks finish:
        the run doing the deleting, and any queued behind it.

        Args:
            feed_id: The feed whose runs to delete.

        Returns:
            Number of runs deleted.

        Raises:
            DatabaseOperationError: If the delete fails.
        """
        async with self._db.session() as session:
            result = await session.execute(
                delete(Run).where(
                    col(Run.feed_id) == feed_id, col(Run.status).not_in(_UNFINISHED)
                )
            )
            await session.commit()
            return self._db.as_cursor_result(result).rowcount
