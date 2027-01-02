"""Config changes taking effect, feed by feed, as apply runs.

The ConfigApplier records each version of ``feeds.yaml`` that takes effect
and starts, for each feed a change added, removed or changed, a run of kind
``apply``. The run reconciles the feed's database state with its
configuration and brings its scheduled job in line, under the same feed lock
as every other run. Hand edits arrive through the store's watch and take the
same path; at boot, every configured feed is applied once.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import logging
import time

from .config import ConfigChange, ConfigStore, FeedConfig, feed_changed_keys
from .data_coordinator import DataCoordinator, RunTracker
from .db import (
    ConfigRevisionDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    RunDatabase,
    events,
)
from .db.types import (
    ConfigRevision,
    ConfigSource,
    DownloadStatus,
    Run,
    RunStatus,
    RunTrigger,
)
from .exceptions import (
    DatabaseOperationError,
    OperationRefusedError,
    RSSGenerationError,
    SourceError,
    StateReconciliationError,
)
from .file_manager import FileManager
from .metrics import MetricEvent, ended_by, error_field
from .run_manager import RunManager
from .schedule import FeedScheduler
from .state_reconciler import FeedReconcileOutcome, StateReconciler

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FeedPurge:
    """What purging a feed deleted.

    Attributes:
        downloads: Downloads deleted from the database.
        files: Files deleted from disk: media, artwork, transcripts and RSS.
    """

    downloads: int
    files: int


@dataclass(frozen=True, slots=True)
class StartedApply:
    """An apply run just started.

    Attributes:
        run: The run, as recorded when it was queued.
        purge: For a run that also purges the feed, set to what it deleted
            once the purge is done; None for a run that does not purge.
    """

    run: Run
    purge: asyncio.Future[FeedPurge] | None


class ConfigApplier:
    """Record config changes and make them take effect through apply runs.

    Attributes:
        _config_store: Holds the configuration in force.
        _revision_db: Records each version of the file that took effect.
        _run_manager: Starts and executes runs.
        _run_db: Run database, for a purge's deletion of the feed's runs.
        _feed_db: Feed database.
        _download_db: Download database, for the downloads a boot resumes.
        _event_db: Event database.
        _file_manager: Deletes a purged feed's files.
        _state_reconciler: Reconciles a feed with its configuration.
        _scheduler: Schedules each feed's syncs.
        _data_coordinator: Rewrites the RSS of a feed whose config changed.
        _in_effect: The config each feed's latest successful apply in this
            process put in effect, which ``config_applied`` compares with.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        revision_db: ConfigRevisionDatabase,
        run_manager: RunManager,
        run_db: RunDatabase,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        event_db: EventDatabase,
        file_manager: FileManager,
        state_reconciler: StateReconciler,
        scheduler: FeedScheduler,
        data_coordinator: DataCoordinator,
    ) -> None:
        self._config_store = config_store
        self._revision_db = revision_db
        self._run_manager = run_manager
        self._run_db = run_db
        self._feed_db = feed_db
        self._download_db = download_db
        self._event_db = event_db
        self._file_manager = file_manager
        self._state_reconciler = state_reconciler
        self._scheduler = scheduler
        self._data_coordinator = data_coordinator
        self._in_effect: dict[str, FeedConfig] = {}
        run_manager.use_applier(self._apply_within)

    async def record_boot(self) -> None:
        """Record the version loaded at boot, unless it is already the latest one.

        Raises:
            DatabaseOperationError: If reading or recording the revision fails.
        """
        latest = await self._revision_db.list_revisions(limit=1)
        if latest and latest[0].revision == self._config_store.revision:
            return
        await self._revision_db.add_revision(
            ConfigRevision(
                revision=self._config_store.revision,
                at=datetime.now(UTC),
                source=ConfigSource.BOOT,
                reason=None,
                text=self._config_store.text,
            )
        )

    async def record(self, change: ConfigChange, reason: str | None) -> None:
        """Record the version a change put in force, if the change altered the file.

        Args:
            change: The accepted change.
            reason: Why the change was made, as its maker gave it.

        Raises:
            DatabaseOperationError: If recording the revision fails.
        """
        if change.revision == change.previous_revision:
            return
        await self._revision_db.add_revision(
            ConfigRevision(
                revision=change.revision,
                at=change.at,
                source=change.source,
                reason=reason,
                text=change.current.config_text,
            )
        )

    async def start_apply(
        self,
        feed_id: str,
        trigger: RunTrigger,
        purge: bool,
    ) -> StartedApply:
        """Start a run that makes the configuration in force take effect for a feed.

        Args:
            feed_id: The feed to apply, configured or not.
            trigger: Who made the change being applied.
            purge: Also delete the feed's media, RSS, downloads, runs, history
                and row, which it refuses while the feed is in the config.

        Returns:
            The run, still queued, and for a purge what it will have deleted.

        Raises:
            DatabaseOperationError: If recording the run fails.
        """
        purged: asyncio.Future[FeedPurge] | None = (
            asyncio.get_running_loop().create_future() if purge else None
        )

        async def work(run: RunTracker) -> FeedConfig | None:
            return await self._apply_feed(feed_id, run, purged, first_run=trigger)

        return StartedApply(
            run=await self._run_manager.start_apply(feed_id, trigger, work),
            purge=purged,
        )

    async def apply(self, change: ConfigChange, reason: str | None) -> list[Run]:
        """Record a change and start an apply run for each feed it affects.

        Args:
            change: The accepted change.
            reason: Why the change was made, as its maker gave it.

        Returns:
            One queued apply run per feed the change added, removed or changed,
            ordered by feed ID.

        Raises:
            DatabaseOperationError: If recording the revision or a run fails.
        """
        diff = change.diff
        feed_ids = sorted(
            diff.feeds_added | diff.feeds_removed | diff.feeds_changed.keys()
        )
        try:
            await self.record(change, reason)
        except Exception as e:
            logger.warning(
                "Config change not recorded.",
                extra={
                    "event": MetricEvent.CONFIG_CHANGE,
                    "outcome": "failed",
                    "source": change.source,
                    "feeds": len(feed_ids),
                    "feed_ids": feed_ids,
                    "error": error_field(e),
                },
            )
            raise
        logger.info(
            "Config change taking effect.",
            extra={
                "event": MetricEvent.CONFIG_CHANGE,
                "outcome": "ok",
                "revision": change.revision,
                "source": change.source,
                "feeds": len(feed_ids),
                "feed_ids": feed_ids,
            },
        )
        trigger = RunTrigger(change.source.value)
        return [
            (await self.start_apply(feed_id, trigger, purge=False)).run
            for feed_id in feed_ids
        ]

    async def apply_boot(self) -> None:
        """Apply every configured feed once and wait for the runs to finish.

        A feed that fails to apply is logged and the others still apply. Then
        every feed whose RSS leaves out an episode it no longer holds is
        written again: ``editor`` may have changed while the server was
        stopped, a feed retired before the server bound, or the server may
        have stopped between an episode's last processing and its feed's RSS
        write. Last, each manual feed with downloads still queued starts a run
        that downloads them, which this does not wait for: no sync would pick
        up a download the last process was stopped in.

        Raises:
            DatabaseOperationError: If recording or reading a run, or reading
                a manual feed's queued downloads, fails.
        """
        began = time.monotonic()
        try:
            started = [
                await self.start_apply(feed_id, RunTrigger.BOOT, purge=False)
                for feed_id in sorted(self._config_store.feeds)
            ]
            finished = [
                await self._run_manager.wait(apply.run.id, timeout=None)
                for apply in started
            ]
        except BaseException as e:
            level, ended = ended_by(e)
            logger.log(
                level,
                "Boot config not applied.",
                extra={
                    "event": MetricEvent.BOOT_APPLY,
                    **ended,
                    "seconds": round(time.monotonic() - began, 3),
                },
            )
            raise
        failed = [run.feed_id for run in finished if run.status != RunStatus.SUCCEEDED]
        log_params = {
            "event": MetricEvent.BOOT_APPLY,
            "outcome": "ok",
            "seconds": round(time.monotonic() - began, 3),
            "feeds": len(finished),
            "failed": len(failed),
            "failed_feed_ids": failed,
        }
        if failed:
            logger.warning("Boot config applied; some feeds failed.", extra=log_params)
        else:
            logger.info("Boot config applied.", extra=log_params)
        try:
            await self._data_coordinator.release_held(None)
        except (RSSGenerationError, DatabaseOperationError) as e:
            logger.error(
                "Could not write the RSS to release held episodes; each feed's "
                "next RSS write releases them.",
                exc_info=e,
            )
        for feed_id, feed_config in sorted(self._config_store.feeds.items()):
            if not feed_config.enabled or not feed_config.is_manual:
                continue
            queued = await self._download_db.get_download_ids_by_status(
                feed_id, DownloadStatus.QUEUED
            )
            if queued:
                await self._run_manager.start_retry(feed_id, RunTrigger.BOOT, queued)

    async def watch(self, interval: timedelta) -> None:
        """Apply each hand edit of ``feeds.yaml`` as it is saved, until cancelled.

        Args:
            interval: Time between checks of the file.

        Raises:
            DatabaseOperationError: If recording a revision or a run fails.
        """
        async for change in self._config_store.watch(interval):
            await self.apply(change, reason=None)

    async def _apply_within(self, feed_id: str, run: RunTracker) -> FeedConfig | None:
        """Apply a feed's config at the start of another run on it.

        The run is what syncs the feed, so the apply starts no sync of its own.

        Args:
            feed_id: The feed whose last apply failed.
            run: The run starting on it.

        Returns:
            The feed's config that was reconciled, or None for a feed not in
            the config.

        Raises:
            DatabaseOperationError: If a database operation fails.
        """
        return await self._apply_feed(feed_id, run, None, first_run=None)

    async def _apply_feed(
        self,
        feed_id: str,
        run: RunTracker,
        purged: asyncio.Future[FeedPurge] | None,
        first_run: RunTrigger | None,
    ) -> FeedConfig | None:
        """Reconcile a feed, align its schedule, rewrite its RSS, and purge it when asked.

        A failed reconcile is recorded on the run, which then fails. The feed
        keeps the job its config asks for, and each run on it, scheduled or
        requested, applies the config again before its own work. A feed the
        reconcile updated gets its RSS rewritten, so a metadata change
        reaches podcast apps without waiting for a sync, which a manual feed
        never has. So does a feed whose previous apply failed, even when the
        row is unchanged, since that apply may have failed after updating the
        row and before the RSS.

        An apply of a configured feed that ends without errors writes
        ``config_applied``, with the revision and source of the config it
        reconciled, which a later write may have replaced while the run
        waited. A feed that leaves the config with a config in effect is
        retired once: by the reconcile, or here for a paused feed, whose
        already disabled row the reconcile leaves alone. Retiring turns its
        ``transcribe`` off, so its RSS is written again when it held episodes.

        Returns:
            The feed's config that was reconciled, or None for a feed not in
            the config.

        Raises:
            OperationRefusedError: If a purge finds the feed back in the config.
            DatabaseOperationError: If a database operation fails.
            FileOperationError: If a purge cannot delete the feed's files.
        """
        previously_failed = await self._run_manager.apply_error(feed_id) is not None
        # reconcile_feed reads the feed's config before its first await, so
        # this is the config it reconciles even if a write lands meanwhile.
        feed_config = self._config_store.feeds.get(feed_id)
        revision, source = self._config_store.revision, self._config_store.source
        try:
            outcome = await self._state_reconciler.reconcile_feed(feed_id, run.run_id)
        except (StateReconciliationError, SourceError) as e:
            await run.record_error(e)
            outcome = None
        self._align_schedule(
            feed_id, feed_config, first_run if outcome is not None else None
        )
        if outcome is FeedReconcileOutcome.UPDATED or (
            previously_failed
            and outcome is FeedReconcileOutcome.UNCHANGED
            and feed_config is not None
        ):
            try:
                await self._data_coordinator.regenerate_rss(feed_id)
            except RSSGenerationError as e:
                await run.record_error(e)
        if feed_config is None and outcome is not None:
            if outcome is FeedReconcileOutcome.UNCHANGED and feed_id in self._in_effect:
                await self._feed_db.retire_feed(feed_id, run.run_id)
            self._in_effect.pop(feed_id, None)
            if purged is None:
                # Retiring turns transcribe off, which releases what the feed
                # held; its RSS keeps being served.
                try:
                    await self._data_coordinator.release_held(feed_id)
                except RSSGenerationError as e:
                    await run.record_error(e)
        if purged is None:
            if feed_config is not None and not run.has_errors:
                await self._record_applied(
                    feed_id, feed_config, revision, source, run.run_id
                )
            return feed_config
        # Checked after the last await before the deletion, so a restore saved
        # while this run waited or reconciled keeps the feed's data.
        if feed_id in self._config_store.feeds:
            raise OperationRefusedError(
                f'Feed "{feed_id}" is in feeds.yaml again, so it was not purged. '
                "Remove it again with purge to delete its data."
            )
        purged.set_result(await self._purge(feed_id, run.run_id))
        return None

    async def _record_applied(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        revision: str,
        source: ConfigSource,
        run_id: str,
    ) -> None:
        """Write ``config_applied`` against the config in effect before, and replace it."""
        previous = self._in_effect.get(feed_id)
        await self._event_db.append(
            events.config_applied(
                feed_id,
                revision,
                source,
                None if previous is None else feed_changed_keys(previous, feed_config),
                run_id,
            )
        )
        self._in_effect[feed_id] = feed_config

    def _align_schedule(
        self,
        feed_id: str,
        feed_config: FeedConfig | None,
        first_run: RunTrigger | None,
    ) -> None:
        """Give a feed a scheduled job exactly when its config syncs on one.

        A feed that gains a job syncs at once when ``first_run`` names who
        asked for the change; a feed whose apply failed waits for its cron.
        """
        if feed_config is None or not feed_config.enabled or feed_config.is_manual:
            self._scheduler.unschedule_feed(feed_id)
        elif self._scheduler.is_scheduled(feed_id):
            self._scheduler.schedule_feed(feed_id, first_run=None)
        else:
            self._scheduler.schedule_feed(feed_id, first_run=first_run)

    async def _purge(self, feed_id: str, run_id: str) -> FeedPurge:
        """Delete a feed's files, its finished runs, then its row, downloads and history.

        Files go first, so a purge that fails partway leaves the row, and the
        purge can be asked for again. Of the feed's history, ``feed_purged``
        remains, with the purging run's own end.
        """
        files = await self._file_manager.delete_feed_files(feed_id)
        await self._run_db.delete_feed_runs(feed_id)
        downloads = await self._feed_db.purge_feed(feed_id, files, run_id)
        logger.info(
            "Feed purged.",
            extra={"feed_id": feed_id, "downloads": downloads, "files": files},
        )
        return FeedPurge(downloads=downloads, files=files)
