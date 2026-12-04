"""Scheduler module for periodic feed processing.

This module provides the FeedScheduler class which manages the scheduling
of periodic feed processing jobs using APScheduler with async support,
graceful error handling, and proper lifecycle management.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, tzinfo
import logging

from ..config import ConfigStore
from ..db.types import Run, RunStatus, RunTrigger
from ..metrics import MetricEvent, error_field
from ..run_manager import RunManager
from .apscheduler_core import APSchedulerCore

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _MaintenanceJobResult:
    """Completion payload for periodic maintenance jobs.

    Attributes:
        ran: Whether the maintenance callback reported performing work.
    """

    ran: bool


class FeedScheduler:
    """Manage scheduled feed processing using APScheduler.

    Each feed job starts a scheduled sync run through the RunManager and
    waits for it, so a feed's next tick never overlaps its running sync.
    Maintenance jobs hold the same feed lock as runs.

    Attributes:
        _scheduler: APSchedulerCore instance.
        _config_store: Source of each feed's configuration.
        _run_manager: Starts and executes sync runs.
        _feed_semaphore: The feed lock shared with the RunManager.
        _crons: The cron schedule each scheduled feed's job follows.
        _first_runs: For each feed whose job's next invocation runs at once,
            what asked for that sync, such as ``boot`` or the config change
            that added the feed.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        run_manager: RunManager,
        feed_semaphore: asyncio.Semaphore,
        timezone: tzinfo | str = UTC,
    ):
        self._scheduler = APSchedulerCore(timezone=timezone)
        self._config_store = config_store
        self._feed_semaphore = feed_semaphore
        self._run_manager = run_manager
        self._crons: dict[str, str] = {}
        self._first_runs: dict[str, RunTrigger] = {}

        # Register event listeners
        self._scheduler.add_job_completed_listener(Run, self._job_completed_callback)
        self._scheduler.add_job_completed_listener(
            _MaintenanceJobResult, self._maintenance_job_completed_callback
        )
        self._scheduler.add_job_failed_listener(self._job_failed_callback)
        self._scheduler.add_job_missed_listener(self._job_missed_callback)

        logger.debug("FeedScheduler initialized.")

    def schedule_feed(self, feed_id: str, first_run: RunTrigger | None) -> None:
        """Put a feed's job on its configured cron schedule.

        The job carries only the feed ID; the sync run it starts reads the
        feed's configuration when it begins. A feed already scheduled on the
        same cron keeps its job as it is unless ``first_run`` is given, so a
        config change that leaves the schedule alone does not move the next
        sync. A first run makes the job's next invocation run as soon as the
        scheduler is running, so a cron tick that falls during it is skipped
        like any overlapping tick.

        Args:
            feed_id: Unique feed identifier.
            first_run: Also sync the feed at once, as asked for by this
                trigger; None waits for the next cron tick.
        """
        feed_config = self._config_store.feeds[feed_id]
        assert feed_config.schedule is not None, "Manual feeds should not be scheduled"
        cron = feed_config.schedule.cron_str
        if first_run is None and self._crons.get(feed_id) == cron:
            return
        self._scheduler.schedule_job(
            job_id=FeedScheduler._feed_to_job_id(feed_id),
            cron_expression=feed_config.schedule,
            # TODO: evaluate if we want jitter
            jitter=0,
            callback=self._sync_feed,
            run_immediately=first_run is not None or feed_id in self._first_runs,
            feed_id=feed_id,
        )
        self._crons[feed_id] = cron
        if first_run is not None:
            self._first_runs[feed_id] = first_run

    def unschedule_feed(self, feed_id: str) -> None:
        """Remove a feed's job, if it has one, so the feed stops syncing on a schedule.

        Args:
            feed_id: Unique feed identifier.
        """
        if self._crons.pop(feed_id, None) is None:
            return
        self._first_runs.pop(feed_id, None)
        self._scheduler.remove_job(FeedScheduler._feed_to_job_id(feed_id))

    def is_scheduled(self, feed_id: str) -> bool:
        """Return whether the feed has a scheduled job.

        Args:
            feed_id: Unique feed identifier.

        Returns:
            True if the feed syncs on a schedule.
        """
        return feed_id in self._crons

    def schedule_maintenance_job(
        self,
        job_id: str,
        interval: timedelta,
        callback: Callable[[], Awaitable[bool]],
        run_immediately: bool = False,
    ) -> None:
        """Schedule a periodic maintenance job serialized with feed processing.

        Args:
            job_id: Unique maintenance job identifier (should not start with 'feed_').
            interval: Positive interval between runs.
            callback: Async callable to run under the shared feed semaphore.
            run_immediately: Whether to fire immediately on scheduler start.
        """
        if interval <= timedelta(0):
            return

        async def _guarded() -> _MaintenanceJobResult:
            async with self._feed_semaphore:
                return _MaintenanceJobResult(ran=await callback())

        self._scheduler.schedule_interval_job(
            job_id=job_id,
            interval=interval,
            callback=_guarded,
            run_immediately=run_immediately,
        )

    async def start(self) -> None:
        """Start the scheduler, running each pending first sync at once."""
        # A first run was stamped when its feed was scheduled, which at boot is
        # when that feed's apply ran; a slow boot would age it past the misfire
        # grace time, and APScheduler would skip it.
        for feed_id in self._first_runs:
            self._scheduler.advance_job(FeedScheduler._feed_to_job_id(feed_id))
        self._scheduler.start()
        logger.debug(
            "Feed scheduler started successfully.",
        )

    async def stop(self, wait_for_jobs: bool = True) -> None:
        """Stop the scheduler gracefully.

        Args:
            wait_for_jobs: Whether to wait for running jobs to complete.
        """
        if not self._scheduler.running:
            logger.debug("Scheduler is not running, nothing to stop.")
            return

        logger.debug(
            "Stopping feed scheduler.",
            extra={"wait_for_jobs": wait_for_jobs},
        )

        self._scheduler.shutdown(wait=wait_for_jobs)
        logger.debug("Feed scheduler stopped successfully.")

    @property
    def running(self) -> bool:
        """Check if the scheduler is currently running.

        Returns:
            True if scheduler is running, False otherwise.
        """
        return self._scheduler.running

    def next_run_at(self, feed_id: str) -> datetime | None:
        """Return when a feed's scheduled sync runs next.

        Args:
            feed_id: The feed identifier.

        Returns:
            The next scheduled sync time, or None if the feed has no scheduled job.
        """
        return self._scheduler.get_next_run_time(FeedScheduler._feed_to_job_id(feed_id))

    def get_scheduled_feed_ids(self) -> list[str]:
        """Get list of currently scheduled feed IDs.

        Returns:
            List of feed IDs that have scheduled jobs.
        """
        job_ids = self._scheduler.get_job_ids()
        feed_ids: list[str] = []

        for job_id in job_ids:
            feed_id = self._job_to_feed_id(job_id)
            if feed_id is not None:
                feed_ids.append(feed_id)

        return feed_ids

    @staticmethod
    def _feed_to_job_id(feed_id: str) -> str:
        """Convert a feed ID to a job ID.

        Args:
            feed_id: The feed identifier.

        Returns:
            Job ID string for APScheduler.
        """
        return f"feed_{feed_id}"

    @staticmethod
    def _job_to_feed_id(job_id: str) -> str | None:
        """Convert a job ID to a feed ID.

        Args:
            job_id: The job identifier.

        Returns:
            Feed ID string if the job ID is a feed job, None otherwise.
        """
        if job_id.startswith("feed_"):
            return job_id.replace("feed_", "")
        return None

    async def _sync_feed(self, feed_id: str) -> Run:
        """Start the feed's sync and wait for it to finish.

        Args:
            feed_id: The feed identifier.

        Returns:
            The finished run.
        """
        trigger = self._first_runs.pop(feed_id, RunTrigger.SCHEDULE)
        run = await self._run_manager.start_sync(feed_id, trigger, since=None)
        return await self._run_manager.wait(run.id, timeout=None)

    @staticmethod
    def _job_completed_callback(
        job_id: str, scheduled_run_time: datetime, retval: Run
    ) -> None:
        """Handle job completion events.

        Args:
            job_id: The job identifier.
            scheduled_run_time: The scheduled run time of the job.
            retval: The finished sync run.
        """
        log_params = {
            "job_id": job_id,
            "feed_id": retval.feed_id,
            "run_id": retval.id,
            "status": retval.status,
            "scheduled_run_time": scheduled_run_time.isoformat(),
        }

        if retval.status == RunStatus.SUCCEEDED:
            logger.debug(
                "Scheduled feed processing job completed successfully.",
                extra=log_params,
            )
        else:
            logger.warning(
                "Scheduled feed processing job completed with errors.",
                extra=log_params,
            )

    @staticmethod
    def _maintenance_job_completed_callback(
        job_id: str, scheduled_run_time: datetime, retval: _MaintenanceJobResult
    ) -> None:
        """Handle maintenance job completion events.

        Args:
            job_id: The job identifier.
            scheduled_run_time: The scheduled run time of the job.
            retval: The completion result from the maintenance job.
        """
        logger.debug(
            "Scheduled maintenance job completed.",
            extra={
                "job_id": job_id,
                "scheduled_run_time": scheduled_run_time.isoformat(),
                "ran": retval.ran,
            },
        )

    @staticmethod
    def _job_failed_callback(
        job_id: str, scheduled_run_time: datetime, exception: Exception
    ) -> None:
        """Handle job failure events.

        Args:
            job_id: The job identifier.
            scheduled_run_time: The scheduled run time of the job.
            exception: The exception that caused the failure.
        """
        feed_id = FeedScheduler._job_to_feed_id(job_id)
        logger.error(
            "Scheduled job failed with error.",
            extra={
                "event": MetricEvent.SCHEDULED_JOB,
                "outcome": "failed",
                "error": error_field(exception),
                "job_id": job_id,
                "feed_id": feed_id,
                "scheduled_run_time": scheduled_run_time.isoformat(),
                "exception_type": type(exception).__name__,
            },
            exc_info=exception,
        )

    @staticmethod
    def _job_missed_callback(job_id: str, scheduled_run_time: datetime) -> None:
        """Handle missed job execution.

        Args:
            job_id: The job identifier.
            scheduled_run_time: The scheduled run time that was missed.
        """
        feed_id = FeedScheduler._job_to_feed_id(job_id)
        logger.warning(
            "Scheduled job missed execution window.",
            extra={
                "event": MetricEvent.SCHEDULED_JOB,
                "outcome": "missed",
                "job_id": job_id,
                "feed_id": feed_id,
                "scheduled_run_time": scheduled_run_time.isoformat(),
            },
        )
