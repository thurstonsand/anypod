"""Execution of every operation on a feed as a run.

The RunManager records a run as queued when it is asked for, runs it in the
background once it holds the feed lock, and records how it finished. The
lock is shared with the scheduler's maintenance jobs, so one run works at a
time and the others wait as queued. A capture, which only reads a source
for a preview, runs without the lock.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from datetime import UTC, datetime
import logging
import secrets
import string

from .config import ConfigStore, FeedConfig
from .data_coordinator import DataCoordinator, RunTracker
from .db import EventDatabase, RunDatabase, events
from .db.types import Run, RunKind, RunStatus, RunTrigger
from .exceptions import OperationRefusedError
from .logging_config import set_context_id

logger = logging.getLogger(__name__)

type RunWork = Callable[[RunTracker], Awaitable[None]]
type ApplyWork = Callable[[RunTracker], Awaitable[FeedConfig | None]]

_RUN_ID_ALPHABET = string.ascii_lowercase + string.digits

# A refusal at the start of a run is recorded under the tool that asks for one.
_OPERATIONS = {
    RunKind.SYNC: "sync_feed",
    RunKind.RETRY: "retry_downloads",
    RunKind.IMPORT: "add_download",
    RunKind.REFRESH_METADATA: "refresh_metadata",
}


def failed_apply_error(last_apply: Run | None) -> str | None:
    """Return why a feed's latest finished apply run failed, or None if it did not.

    Args:
        last_apply: The feed's latest finished run of kind ``apply``, if any.

    Returns:
        The run's errors joined into one string, or None.
    """
    if last_apply is None or last_apply.status != RunStatus.FAILED:
        return None
    return " ".join(error.message for error in last_apply.errors)


def apply_failed_refusal(feed_id: str, error: str) -> OperationRefusedError:
    """Build the refusal for work on a feed whose latest config change failed to apply.

    Args:
        feed_id: The feed identifier.
        error: Why the apply failed.

    Returns:
        The refusal to raise.
    """
    return OperationRefusedError(
        f'Feed "{feed_id}" does not run until its config applies, and its last '
        f"apply failed: {error} Fix the feed's config in feeds.yaml with a "
        "write, or send the same write again to retry the apply."
    )


class RunManager:
    """Start runs on feeds, execute them one at a time, and let callers wait on them.

    Attributes:
        _run_db: Database that stores runs.
        _event_db: Database that stores events, for refusals at a run's start.
        _data_coordinator: Carries out the work of each kind of run.
        _config_store: Source of each feed's configuration.
        _feed_lock: Semaphore that one run (or maintenance job) holds at a time.
        _applied: The config each feed's latest apply run reconciled, by feed
            ID, for feeds whose latest apply succeeded in this process.
        _tasks: Background task of each unfinished run, by run ID.
        _finished: Event set when each unfinished run finishes or is
            interrupted, by run ID.
    """

    def __init__(
        self,
        run_db: RunDatabase,
        event_db: EventDatabase,
        data_coordinator: DataCoordinator,
        config_store: ConfigStore,
        feed_lock: asyncio.Semaphore,
    ) -> None:
        self._run_db = run_db
        self._event_db = event_db
        self._data_coordinator = data_coordinator
        self._config_store = config_store
        self._feed_lock = feed_lock
        self._applied: dict[str, FeedConfig] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._finished: dict[str, asyncio.Event] = {}

    async def apply_error(self, feed_id: str) -> str | None:
        """Return why the feed's latest config change failed to apply, or None.

        Args:
            feed_id: The feed identifier.

        Returns:
            The errors of the feed's latest finished apply run when it failed.

        Raises:
            DatabaseOperationError: If reading the runs fails.
        """
        last_applies = await self._run_db.get_last_finished_runs(RunKind.APPLY)
        return failed_apply_error(last_applies.get(feed_id))

    async def _feed_config(self, feed_id: str, run: RunTracker) -> FeedConfig:
        """Return a feed's configuration as it is now, for a run that is starting.

        A refusal is recorded as ``request_rejected`` in the run's history.

        Args:
            feed_id: The feed identifier.
            run: The run that is starting.

        Returns:
            The feed's configuration.

        Raises:
            OperationRefusedError: If the feed cannot run now; see
                ``_runnable_config``.
            DatabaseOperationError: If reading the feed's apply runs or
                recording the refusal fails.
        """
        try:
            return await self._runnable_config(feed_id)
        except OperationRefusedError as e:
            await self._event_db.append(
                events.request_rejected(
                    feed_id, _OPERATIONS[run.run.kind], str(e), None, run.run_id
                )
            )
            raise

    async def _runnable_config(self, feed_id: str) -> FeedConfig:
        """Return a feed's configuration when a run may start on it now.

        Args:
            feed_id: The feed identifier.

        Returns:
            The feed's configuration.

        Raises:
            OperationRefusedError: If the feed left the config, was disabled,
                or had a config change that has not applied, or failed to
                apply, while the run waited for the feed lock.
            DatabaseOperationError: If reading the feed's apply runs fails.
        """
        feed_config = self._config_store.feeds.get(feed_id)
        if feed_config is None:
            raise OperationRefusedError(
                f'Feed "{feed_id}" is no longer in feeds.yaml, so this run did nothing.'
            )
        if not feed_config.enabled:
            raise OperationRefusedError(
                f'Feed "{feed_id}" was disabled while this run waited, so it did '
                "nothing. Set enabled: true for it in feeds.yaml, then try again."
            )
        # Until a change applies, the database can still hold the old source
        # while the store holds the new keep_last or since, and a sync would
        # prune by them. The store takes a write before its apply run is
        # queued, so a run queued earlier gets the lock first.
        applied = self._applied.get(feed_id)
        if applied is not None and applied != feed_config:
            raise OperationRefusedError(
                f'Feed "{feed_id}" has a config change that has not applied yet, '
                "so this run did nothing. Its apply run is queued; try again once "
                "it finishes."
            )
        if applied is None and (error := await self.apply_error(feed_id)) is not None:
            raise apply_failed_refusal(feed_id, error)
        return feed_config

    async def _execute(
        self, run_id: str, feed_id: str, work: RunWork, exclusive: bool
    ) -> None:
        """Wait for the feed lock, do the run's work, and record how it finished.

        The work reads the feed's configuration once the lock is held, so a
        run that waited uses the configuration current when it starts, and
        the run records that configuration's revision.

        Args:
            run_id: The run identifier.
            feed_id: The feed the run operates on.
            work: The run's work.
            exclusive: Whether the run holds the feed lock; one that does not
                starts at once.
        """
        set_context_id(run_id)
        log_params = {"run_id": run_id, "feed_id": feed_id}
        try:
            async with self._feed_lock if exclusive else nullcontext():
                tracker = RunTracker(
                    self._run_db,
                    await self._run_db.start_run(run_id, self._config_store.revision),
                )
                logger.info("Run started.", extra=log_params)
                # Any error must still end the run, or its row stays running
                # until the next restart; the error is recorded on the run.
                try:
                    await work(tracker)
                except Exception as e:
                    logger.error(
                        "Run failed with an unexpected error.",
                        extra=log_params,
                        exc_info=e,
                    )
                    await tracker.record_error(e)
                status = RunStatus.FAILED if tracker.has_errors else RunStatus.SUCCEEDED
                run = await self._run_db.finish_run(run_id, status)
        except asyncio.CancelledError:
            # shutdown() records the interruption, then releases the waiters.
            logger.warning("Run interrupted.", extra=log_params)
            raise
        except Exception:
            # The row could not be finished and stays as it is until the next
            # boot; waiters are released to read it rather than wait forever.
            self._release_waiters(run_id)
            raise
        else:
            self._release_waiters(run_id)
            logger.info(
                "Run finished.",
                extra={
                    **log_params,
                    "status": run.status,
                    "seen": run.seen_count,
                    "queued": run.queued_count,
                    "downloaded": run.downloaded_count,
                    "failed": run.failed_count,
                    "archived": run.archived_count,
                    "error_count": len(run.errors),
                },
            )
        finally:
            self._tasks.pop(run_id, None)

    def _release_waiters(self, run_id: str) -> None:
        """Wake every caller waiting on a run, once its row is final.

        Args:
            run_id: The run identifier.
        """
        if (finished := self._finished.pop(run_id, None)) is not None:
            finished.set()

    @staticmethod
    def _log_task_failure(task: asyncio.Task[None]) -> None:
        """Log a run task that ended with an error its own handling could not record."""
        if task.cancelled():
            return
        if (error := task.exception()) is not None:
            logger.error(
                "Run task failed.", extra={"run_id": task.get_name()}, exc_info=error
            )

    @staticmethod
    def new_run_id() -> str:
        """Return a new random run identifier, such as ``run_8f3k2a0b1c``."""
        return "run_" + "".join(secrets.choice(_RUN_ID_ALPHABET) for _ in range(10))

    async def _start(
        self,
        feed_id: str,
        kind: RunKind,
        trigger: RunTrigger,
        work: RunWork,
        run_id: str,
        exclusive: bool,
    ) -> Run:
        """Record a queued run and start it in the background.

        Args:
            feed_id: The feed the run operates on.
            kind: What the run does.
            trigger: What asked for the run.
            work: The run's work, given the run's tracker.
            run_id: The run's identifier.
            exclusive: Whether the run waits for the feed lock.

        Returns:
            The run as recorded, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """
        run = Run(
            id=run_id,
            feed_id=feed_id,
            kind=kind,
            trigger=trigger,
            status=RunStatus.QUEUED,
            queued_at=datetime.now(UTC),
        )
        await self._run_db.create_run(run)
        self._finished[run.id] = asyncio.Event()
        task = asyncio.create_task(
            self._execute(run.id, feed_id, work, exclusive), name=run.id
        )
        task.add_done_callback(self._log_task_failure)
        self._tasks[run.id] = task
        logger.info(
            "Run queued.",
            extra={
                "run_id": run.id,
                "feed_id": feed_id,
                "kind": kind,
                "trigger": trigger,
            },
        )
        return run

    async def start_sync(
        self, feed_id: str, trigger: RunTrigger, since: datetime | None
    ) -> Run:
        """Start a sync of the feed.

        Args:
            feed_id: The feed to sync.
            trigger: What asked for the sync.
            since: Rewind the sync cursor to this time first; None keeps it.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """

        async def work(run: RunTracker) -> None:
            await self._data_coordinator.sync(
                feed_id, await self._feed_config(feed_id, run), run, since
            )

        return await self._start(
            feed_id, RunKind.SYNC, trigger, work, self.new_run_id(), exclusive=True
        )

    async def start_apply(
        self, feed_id: str, trigger: RunTrigger, work: ApplyWork
    ) -> Run:
        """Start a run that makes the configuration in force take effect for a feed.

        Later runs of the feed work only while its config is the one an apply
        run last reconciled without errors.

        Args:
            feed_id: The feed the configuration change concerns, which may no
                longer be in the config.
            trigger: Who made the configuration change.
            work: Brings the feed's state in line with its configuration, and
                returns the config it reconciled, or None for a feed not in it.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """

        async def apply(run: RunTracker) -> None:
            self._applied.pop(feed_id, None)
            applied = await work(run)
            if applied is not None and not run.has_errors:
                self._applied[feed_id] = applied

        return await self._start(
            feed_id, RunKind.APPLY, trigger, apply, self.new_run_id(), exclusive=True
        )

    async def start_retry(
        self, feed_id: str, trigger: RunTrigger, download_ids: list[str] | None
    ) -> Run:
        """Start a run that queues downloads again and downloads them.

        Args:
            feed_id: The feed whose downloads to retry.
            trigger: What asked for the retry.
            download_ids: These downloads, whatever their status; None for every
                download of the feed in ERROR.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """

        async def work(run: RunTracker) -> None:
            await self._data_coordinator.retry(
                feed_id, await self._feed_config(feed_id, run), run, download_ids
            )

        return await self._start(
            feed_id, RunKind.RETRY, trigger, work, self.new_run_id(), exclusive=True
        )

    async def start_import(self, feed_id: str, trigger: RunTrigger, run_id: str) -> Run:
        """Start a run that downloads a download just added by URL.

        Args:
            feed_id: The feed receiving the download, which is already stored.
            trigger: What asked for the import.
            run_id: The run's identifier, chosen when the download was stored.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """

        async def work(run: RunTracker) -> None:
            await self._data_coordinator.add_download(
                feed_id, await self._feed_config(feed_id, run), run
            )

        return await self._start(
            feed_id, RunKind.IMPORT, trigger, work, run_id, exclusive=True
        )

    async def record_import_of_existing(
        self, feed_id: str, trigger: RunTrigger, run_id: str
    ) -> Run:
        """Record an import that ends at once because the feed already has the download.

        The run does no work, so it does not wait for the feed lock.

        Args:
            feed_id: The feed the URL was added to.
            trigger: What asked for the import.
            run_id: The run's identifier.

        Returns:
            The run, succeeded.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """
        run = Run(
            id=run_id,
            feed_id=feed_id,
            kind=RunKind.IMPORT,
            trigger=trigger,
            status=RunStatus.QUEUED,
            queued_at=datetime.now(UTC),
        )
        await self._run_db.create_run(run)
        await self._run_db.start_run(run.id, self._config_store.revision)
        return await self._run_db.finish_run(run.id, RunStatus.SUCCEEDED)

    async def start_refresh_metadata(
        self,
        feed_id: str,
        trigger: RunTrigger,
        download_ids: list[str],
        include_transcript: bool,
    ) -> Run:
        """Start a run that re-fetches downloads' metadata.

        Args:
            feed_id: The feed whose downloads to refresh.
            trigger: What asked for the refresh.
            download_ids: The downloads to refresh.
            include_transcript: Fetch each transcript even if its metadata is unchanged.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """

        async def work(run: RunTracker) -> None:
            await self._data_coordinator.refresh_metadata(
                feed_id,
                await self._feed_config(feed_id, run),
                run,
                download_ids,
                include_transcript,
            )

        return await self._start(
            feed_id,
            RunKind.REFRESH_METADATA,
            trigger,
            work,
            self.new_run_id(),
            exclusive=True,
        )

    async def start_capture(
        self, feed_id: str, trigger: RunTrigger, work: RunWork
    ) -> Run:
        """Start a run that captures a feed's source for previews.

        A capture reads the source and writes nothing a sync reads, so it
        does not wait for the feed lock: a preview behind an hour-long
        download would be no use. It takes no feed config from the store,
        since the feed it previews may not exist yet.

        Args:
            feed_id: The feed being previewed, which may not be configured.
            trigger: What asked for the capture.
            work: Captures the source.

        Returns:
            The run, still queued.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """
        return await self._start(
            feed_id, RunKind.CAPTURE, trigger, work, self.new_run_id(), exclusive=False
        )

    async def wait(self, run_id: str, timeout: float | None) -> Run:
        """Wait until a run finishes or ``timeout`` seconds pass, then return it.

        Args:
            run_id: The run to wait on.
            timeout: Seconds to wait at most; None waits until the run finishes.

        Returns:
            The run in whatever state it reached.

        Raises:
            RunNotFoundError: If no run has this ID.
            DatabaseOperationError: If reading the run fails.
        """
        finished = self._finished.get(run_id)
        if finished is not None:
            try:
                async with asyncio.timeout(timeout):
                    await finished.wait()
            except TimeoutError:
                pass
        return await self._run_db.get_run(run_id)

    async def shutdown(self) -> None:
        """Cancel every unfinished run and record it as interrupted.

        A run's own task does not record the interruption, because a task
        cancelled before it first runs never executes any of its code.

        Raises:
            DatabaseOperationError: If recording the interruptions fails.
        """
        tasks = list(self._tasks.values())
        if not tasks:
            return
        logger.info("Interrupting unfinished runs.", extra={"count": len(tasks)})
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._run_db.interrupt_unfinished_runs()
        for run_id in list(self._finished):
            self._release_waiters(run_id)
        self._tasks.clear()
