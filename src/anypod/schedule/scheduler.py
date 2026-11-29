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
import time

from ..config import ConfigStore
from ..data_coordinator import DataCoordinator
from ..data_coordinator.types import ProcessingResults
from ..logging_config import set_context_id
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

    The FeedScheduler class provides comprehensive scheduling functionality
    for periodic feed processing, including job lifecycle management,
    graceful shutdown, and event monitoring.

    Attributes:
        _scheduler: APSchedulerCore instance.
        _config_store: Source of each feed's configuration.
        _global_feed_semaphore: Global semaphore to limit concurrent feed processing.
    """

    def __init__(
        self,
        ready_feed_ids: list[str],
        config_store: ConfigStore,
        data_coordinator: DataCoordinator,
        feed_semaphore: asyncio.Semaphore | None = None,
        timezone: tzinfo | str = UTC,
    ):
        self._scheduler = APSchedulerCore(timezone=timezone)
        self._config_store = config_store
        self._feed_semaphore = feed_semaphore or asyncio.Semaphore(1)
        self._data_coordinator = data_coordinator

        for ready_feed_id in ready_feed_ids:
            self.schedule_feed(ready_feed_id)

        # Register event listeners
        self._scheduler.add_job_completed_listener(
            ProcessingResults, self._job_completed_callback
        )
        self._scheduler.add_job_completed_listener(
            _MaintenanceJobResult, self._maintenance_job_completed_callback
        )
        self._scheduler.add_job_failed_listener(self._job_failed_callback)
        self._scheduler.add_job_missed_listener(self._job_missed_callback)

        logger.debug(
            "FeedScheduler initialized.",
            extra={"ready_feed_count": len(ready_feed_ids)},
        )

    def schedule_feed(
        self,
        feed_id: str,
        run_immediately: bool = True,
    ) -> None:
        """Schedule (or reschedule) a single feed job on its configured cron schedule.

        The job carries only the feed ID; it reads the feed's configuration
        from the config store each time it runs.

        Args:
            feed_id: Unique feed identifier.
            run_immediately: If True, run once immediately after scheduling.
        """
        feed_config = self._config_store.feeds[feed_id]
        assert feed_config.schedule is not None, "Manual feeds should not be scheduled"
        self._scheduler.schedule_job(
            job_id=FeedScheduler._feed_to_job_id(feed_id),
            cron_expression=feed_config.schedule,
            # TODO: evaluate if we want jitter
            jitter=0,
            callback=FeedScheduler._process_feed_with_context,
            run_immediately=run_immediately,
            data_coordinator=self._data_coordinator,
            feed_id=feed_id,
            config_store=self._config_store,
            feed_semaphore=self._feed_semaphore,
        )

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
        """Start the scheduler."""
        # Start the scheduler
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

    @property
    def feed_semaphore(self) -> asyncio.Semaphore:
        """Return the shared feed semaphore used for manual triggers."""
        return self._feed_semaphore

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

    @staticmethod
    async def _process_feed_with_context(
        data_coordinator: DataCoordinator,
        feed_id: str,
        config_store: ConfigStore,
        feed_semaphore: asyncio.Semaphore,
    ) -> ProcessingResults:
        """Process a feed with context ID set for logging.

        The feed's configuration is read from the store once the semaphore is
        held, so a run that waited behind another feed uses the current config.

        Args:
            data_coordinator: The DataCoordinator instance.
            feed_id: The feed identifier.
            config_store: Source of the feed's configuration.
            feed_semaphore: The global feed processing semaphore.

        Returns:
            ProcessingResults from the DataCoordinator.
        """
        # Generate unique context ID for this job execution
        timestamp = int(time.time())
        context_id = f"{feed_id}-{timestamp}"

        # Set context ID for automatic log correlation
        set_context_id(context_id)

        logger.debug(
            "Starting scheduled feed processing job.",
            extra={
                "feed_id": feed_id,
            },
        )

        # Execute the main feed processing logic with global rate limiting
        async with feed_semaphore:
            logger.debug(
                "Acquired global feed processing semaphore.",
                extra={
                    "feed_id": feed_id,
                },
            )
            feed_config = config_store.feeds[feed_id]
            return await data_coordinator.process_feed(feed_id, feed_config)

    @staticmethod
    def _job_completed_callback(
        job_id: str, scheduled_run_time: datetime, retval: ProcessingResults
    ) -> None:
        """Handle job completion events.

        Args:
            job_id: The job identifier.
            scheduled_run_time: The scheduled run time of the job.
            retval: The ProcessingResults from the job execution.
        """
        feed_id = FeedScheduler._job_to_feed_id(job_id)
        log_params = {
            "job_id": job_id,
            "feed_id": feed_id,
            "scheduled_run_time": scheduled_run_time.isoformat(),
            **retval.summary_dict(),
        }

        if retval.overall_success:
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
                "job_id": job_id,
                "feed_id": feed_id,
                "scheduled_run_time": scheduled_run_time.isoformat(),
            },
        )
