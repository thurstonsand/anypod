"""Feed operations: read one feed in full, and create, change, retire or purge it.

A change to a feed splices into its block in ``feeds.yaml``, records the
version it put in force, and starts an apply run for the feed, which
reconciles it and brings its scheduled job in line. Retiring a feed removes
its block and stops it syncing; its downloads, media and RSS stay until it
is purged.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import shlex
from typing import Any

from pydantic import BaseModel

from ..config import ConfigSource, ConfigStore, FeedConfig, yaml_edit
from ..config_applier import ConfigApplier
from ..db import EventDatabase, FeedDatabase, RunDatabase
from ..exceptions import FeedNotFoundError, InvalidArgumentsError, OperationRefusedError
from ..run_manager import RunManager
from .config import (
    check_editor_models,
    new_warnings,
    require_feed_keys,
    trigger_for,
    unified_diff,
)
from .feed_checks import require_known_feed, unknown_feed_error
from .feed_listing import FeedDownloadCounts
from .run_result import RunResult, run_result, run_results
from .status import FeedState, ListFeeds

RECENT_RUNS = 5


@dataclass(frozen=True, slots=True)
class FeedEdit:
    """A change to one feed's block, in one of two forms.

    Attributes:
        set: Keys to set, such as ``{"keep_last": 10, "metadata.title": "…"}``;
            ``None`` writes a null, which overrides a default with nothing.
        unset: Keys to remove, so their defaults apply.
        yaml: The feed's whole block as YAML, without the feed ID line, which
            replaces the block and its comments. Not combinable with the others.
    """

    set: Mapping[str, Any] | None
    unset: Sequence[str] | None
    yaml: str | None

    def splice(self, feed_id: str) -> Callable[[str], str]:
        """Return the splice that makes this edit to ``feed_id``'s block.

        Args:
            feed_id: The feed to edit.

        Returns:
            A function from the file's text to the edited text.

        Raises:
            InvalidArgumentsError: If the edit is empty, mixes the two forms,
                or sets a key that is not a feed setting.
        """
        values, unset, block = self.set or {}, self.unset or [], self.yaml
        if block is not None:
            if values or unset:
                raise InvalidArgumentsError(
                    "yaml cannot be combined with set or unset. Send the whole "
                    "block as yaml, or only set and unset."
                )
            return lambda text: yaml_edit.replace_feed_block(text, feed_id, block)
        if not values and not unset:
            raise InvalidArgumentsError("The edit is empty. Send set, unset or yaml.")
        require_feed_keys(list(values), allow_url=True)
        return lambda text: yaml_edit.set_feed_keys(text, feed_id, values, unset)


class FeedWriteResult(BaseModel):
    """What a change to a feed did.

    Attributes:
        revision: The revision of ``feeds.yaml`` after the change.
        previous_revision: The revision the change replaced.
        diff: A unified diff of ``feeds.yaml``; empty when nothing changed.
        run: The apply run that makes the change take effect.
        warnings: Warnings the new configuration raises that the old one did not.
    """

    revision: str
    previous_revision: str
    diff: str
    run: RunResult
    warnings: list[str]


class PurgeCounts(BaseModel):
    """What a purge deleted.

    Attributes:
        downloads: Downloads deleted.
        files: Files deleted: media, artwork, transcripts and RSS.
    """

    downloads: int
    files: int


class FeedRemoval(FeedWriteResult):
    """What retiring, and perhaps purging, a feed did.

    Attributes:
        purged: For a purge whose run finished, what it deleted; null for a
            retirement without purge, or while the run is still going.
    """

    purged: PurgeCounts | None


class FeedDetail(BaseModel):
    """One feed in full.

    Attributes:
        feed_id: The feed identifier.
        revision: The revision of ``feeds.yaml`` in force.
        yaml: The feed's block, in the form a ``yaml`` edit takes; null once
            retired.
        config: The effective config after defaults; null once retired.
        from_defaults: Keys the block does not set, so defaults apply.
        state: Whether the feed syncs.
        error: Why the feed's latest config change did not take effect.
        sync_cursor: Where the next sync starts looking for new entries.
        schedule: The cron schedule, ``manual``, or null once retired.
        next_run_at: When the next scheduled sync runs.
        recent_runs: The feed's most recent runs, newest first.
        downloads: How many downloads the feed has in each status.
        rss_url: Where the feed's RSS is served.
        title: The feed's title, as resolved from its source and overrides.
        author: The feed's author, as resolved.
        source_type: What kind of source the feed follows, once resolved.
    """

    feed_id: str
    revision: str
    yaml: str | None
    config: dict[str, Any] | None
    from_defaults: list[str]
    state: FeedState
    error: str | None
    sync_cursor: datetime | None
    schedule: str | None
    next_run_at: datetime | None
    recent_runs: list[RunResult]
    downloads: FeedDownloadCounts
    rss_url: str
    title: str | None
    author: str | None
    source_type: str | None


def _effective_config(feed_config: FeedConfig) -> dict[str, Any]:
    """Return a feed's effective config as JSON, in the forms the file uses."""
    effective = feed_config.model_dump(mode="json")
    effective["schedule"] = (
        feed_config.schedule.cron_str if feed_config.schedule else "manual"
    )
    effective["yt_args"] = (
        shlex.join(feed_config.yt_args) if feed_config.yt_args else None
    )
    return effective


class GetFeed:
    """Read one feed in full: its block, effective config, state and recent runs.

    Attributes:
        _config_store: Holds the configuration in force.
        _feed_db: Feed database.
        _run_db: Run database.
        _event_db: Event database.
        _list_feeds: Reports every feed's state.
        _run_manager: Says which run holds the run slot.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        run_db: RunDatabase,
        event_db: EventDatabase,
        list_feeds: ListFeeds,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._run_db = run_db
        self._event_db = event_db
        self._list_feeds = list_feeds
        self._run_manager = run_manager

    async def __call__(self, feed_id: str) -> FeedDetail:
        """Return the feed, configured or retired.

        Args:
            feed_id: The feed identifier.

        Returns:
            The feed in full.

        Raises:
            UnknownFeedError: If neither the config nor the database has the feed.
            YamlEditError: If the feed is a YAML alias of a mapping written
                elsewhere, so it has no block of its own.
            DatabaseOperationError: If a database query fails.
        """
        statuses = {
            status.feed_id: status for status in (await self._list_feeds()).feeds
        }
        status = statuses.get(feed_id)
        if status is None:
            raise unknown_feed_error(feed_id, statuses)
        try:
            row = await self._feed_db.get_feed_by_id(feed_id)
        except FeedNotFoundError:
            row = None
        entry = (
            self._config_store.feed(feed_id)
            if feed_id in self._config_store.feeds
            else None
        )
        runs = await self._run_db.list_runs(
            feed_id=feed_id, kind=None, status=None, since=None, limit=RECENT_RUNS
        )
        return FeedDetail(
            feed_id=feed_id,
            revision=self._config_store.revision,
            yaml=entry.yaml if entry else None,
            config=_effective_config(entry.config) if entry else None,
            from_defaults=list(entry.from_defaults) if entry else [],
            state=status.state,
            error=status.error,
            sync_cursor=row.last_successful_sync if row else None,
            schedule=status.schedule,
            next_run_at=status.next_run_at,
            recent_runs=await run_results(
                self._event_db, runs, self._run_manager.running_id
            ),
            downloads=status.downloads,
            rss_url=status.rss_url,
            title=status.title,
            author=row.author if row else None,
            source_type=status.source_type,
        )


class SetFeed:
    """Create or change a feed in ``feeds.yaml`` and apply it without a restart.

    Attributes:
        _config_store: Holds the configuration in force.
        _event_db: Event database.
        _config_applier: Records the change and starts its apply run.
        _run_manager: Executes the run.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        event_db: EventDatabase,
        config_applier: ConfigApplier,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._event_db = event_db
        self._config_applier = config_applier
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        edit: FeedEdit,
        source: ConfigSource,
        reason: str | None,
        wait_seconds: float,
    ) -> FeedWriteResult:
        """Edit the feed's block, creating the feed when it is new, and apply it.

        The feed is applied even when the edit leaves its effective config as
        it was, so sending a write again retries an apply that failed.

        Args:
            feed_id: The feed to create or change.
            edit: The change to its block.
            source: Who is making the change.
            reason: Why, in one sentence.
            wait_seconds: Seconds to hold for the apply run to finish.

        Returns:
            What the change did, with the apply run.

        Raises:
            InvalidArgumentsError: If the edit is malformed, the result is not
                a valid configuration, or it sets an ``editor_model`` the
                server cannot use.
            OperationRefusedError: If the file cannot be written now, the
                edit cannot be spliced, or the provider of a new
                ``editor_model`` could not be asked about it.
            FileOperationError: If writing the file fails.
            DatabaseOperationError: If recording the change or the run fails.
        """
        splice = edit.splice(feed_id)
        await check_editor_models(self._config_store, splice(self._config_store.text))
        change = self._config_store.edit(splice, source)
        await self._config_applier.record(change, reason)
        started = await self._config_applier.start_apply(
            feed_id, trigger_for(source), purge=False
        )
        run = await self._run_manager.wait(started.run.id, wait_seconds)
        return FeedWriteResult(
            revision=change.revision,
            previous_revision=change.previous_revision,
            diff=unified_diff(change.previous.config_text, change.current.config_text),
            run=await run_result(self._event_db, run, self._run_manager.running_id),
            warnings=new_warnings(change),
        )


class RemoveFeed:
    """Retire a feed, and with ``purge`` delete its data for good.

    Attributes:
        _config_store: Holds the configuration in force.
        _feed_db: Feed database.
        _event_db: Event database.
        _config_applier: Records the change and starts its apply run.
        _run_manager: Executes the run.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        event_db: EventDatabase,
        config_applier: ConfigApplier,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._event_db = event_db
        self._config_applier = config_applier
        self._run_manager = run_manager

    async def __call__(
        self,
        feed_id: str,
        purge: bool,
        source: ConfigSource,
        reason: str | None,
        wait_seconds: float,
    ) -> FeedRemoval:
        """Remove the feed's block and stop it syncing, then purge it if asked.

        A retired feed's downloads, media and RSS stay and keep being served,
        and adding its block back restores it. A purge also deletes its media,
        RSS, downloads, runs and database row; it works on a feed that is
        already retired.

        Args:
            feed_id: The feed to retire.
            purge: Also delete the feed's data for good.
            source: Who is making the change.
            reason: Why, in one sentence.
            wait_seconds: Seconds to hold for the apply run to finish.

        Returns:
            What the removal did, with the apply run.

        Raises:
            UnknownFeedError: If neither the config nor the database has the feed.
            OperationRefusedError: If the feed is already retired and ``purge``
                is not set, or the file cannot be written now.
            FileOperationError: If writing the file fails.
            DatabaseOperationError: If recording the change or the run fails.
        """
        if feed_id in self._config_store.feeds:
            change = self._config_store.edit(
                lambda text: yaml_edit.remove_feed(text, feed_id), source
            )
            await self._config_applier.record(change, reason)
            revision, previous_revision = change.revision, change.previous_revision
            diff = unified_diff(change.previous.config_text, change.current.config_text)
            warnings = new_warnings(change)
        else:
            await require_known_feed(self._config_store, self._feed_db, feed_id)
            if not purge:
                raise OperationRefusedError(
                    f'Feed "{feed_id}" is already retired: it is not in feeds.yaml. '
                    "Remove it with purge to delete its data for good."
                )
            revision = previous_revision = self._config_store.revision
            diff, warnings = "", []

        started = await self._config_applier.start_apply(
            feed_id, trigger_for(source), purge=purge
        )
        run = await self._run_manager.wait(started.run.id, wait_seconds)
        purged = (
            PurgeCounts(
                downloads=started.purge.result().downloads,
                files=started.purge.result().files,
            )
            if started.purge is not None and started.purge.done()
            else None
        )
        return FeedRemoval(
            revision=revision,
            previous_revision=previous_revision,
            diff=diff,
            run=await run_result(self._event_db, run, self._run_manager.running_id),
            warnings=warnings,
            purged=purged,
        )
