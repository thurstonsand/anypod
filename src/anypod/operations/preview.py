"""Preview: what a feed's config, or a change to it, would select from its source.

A preview changes nothing. It builds the candidate config with the splice
and validation a write uses, without writing, and tests it against a
capture of the source: a stored copy of the source's newest entries that a
capture run takes once and keeps for six hours. A capture is slow, so a call
that finds none ready starts one and returns it as a run while it goes; the
same call made again picks it up.
"""

import asyncio
from collections import Counter
from datetime import UTC, date, datetime
from enum import StrEnum
import logging
import shlex
import time
from typing import Literal

from pydantic import BaseModel

from ..config import ConfigStore, FeedConfig
from ..data_coordinator import Pruner
from ..data_coordinator.run_tracker import RunTracker
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import (
    DownloadStatus,
    Feed,
    RejectionRule,
    RunStatus,
    RunTrigger,
    ShownStatus,
    SourceType,
)
from ..exceptions import (
    FeedNotFoundError,
    InvalidArgumentsError,
    OperationRefusedError,
    RunNotFoundError,
    SourceFetchError,
    YtdlpProcessError,
    describe_error,
)
from ..preview import (
    Capture,
    CaptureEntryError,
    CaptureStore,
    Decision,
    EntryFormat,
    Outcome,
    PreviewRule,
    Rule,
    SourceCapturer,
    replay,
    replay_arguments,
)
from ..run_manager import RunManager
from ..sources import SourceSelector
from ..state_reconciler import (
    MIN_SYNC_DATE,
    TranscriptChange,
    plan_retention_change,
    plan_transcript_change,
)
from ..ytdlp_grammar import parse_yt_args
from ..ytdlp_wrapper import YtdlpWrapper
from ..ytdlp_wrapper.core.source_options import select_source_options
from .config import unified_diff
from .feed_checks import unknown_feed_error
from .feeds import FeedEdit
from .run_result import RunResult

logger = logging.getLogger(__name__)

# Downloads a sync no longer serves; a config that rejects them changes nothing.
_GONE = (DownloadStatus.ARCHIVED, DownloadStatus.SKIPPED)

# Rules that leave an existing download in place: the pruner archives what
# falls outside since or keep_last, and config_effects counts those.
_LEFT_IN_PLACE = (RejectionRule.FILTER, RejectionRule.DUPLICATE)


class PreviewStatus(StrEnum):
    """Whether a preview's capture was ready."""

    READY = "ready"
    CAPTURING = "capturing"


class PreviewShow(StrEnum):
    """Which entries a preview lists."""

    ALL = "all"
    SELECTED = "selected"
    REJECTED = "rejected"
    CHANGES = "changes"


class CaptureErrorCount(BaseModel):
    """How many of a capture's items failed with one error.

    Attributes:
        count: How many items.
        message: yt-dlp's error.
    """

    count: int
    message: str


class CaptureView(BaseModel):
    """The capture a preview tested against.

    Attributes:
        captured_at: When it was taken.
        entries: How many entries the capture holds, the items yt-dlp could
            not extract included.
        limit: How many of the source's newest items it listed.
        source_url: The source it was taken from.
        yt_dlp_version: The version of the yt-dlp that took it.
        errors: The items yt-dlp could not extract, counted by error.
    """

    captured_at: datetime
    entries: int
    limit: int
    source_url: str
    yt_dlp_version: str
    errors: list[CaptureErrorCount]


class PreviewSummary(BaseModel):
    """How many entries the config takes, and why it rejects the rest.

    Attributes:
        selected: Entries the config takes.
        rejected: Rejected entries, counted by rule.
    """

    selected: int
    rejected: dict[Rule, int]


class PreviewEntry(BaseModel):
    """What the config does with one entry.

    Attributes:
        download_id: The entry's ID, as a download of it has.
        title: The entry's title.
        upload_date: The day it was uploaded.
        duration: Its length in seconds, when the source gives one.
        decision: Whether the config takes it.
        rule: Why the config rejects it.
        format: The format a download fetches, for a selected entry.
        existing_status: The status of the feed's download of it, if it has one.
    """

    download_id: str
    title: str | None
    upload_date: date | None
    duration: float | None
    decision: Decision
    rule: Rule | None
    format: EntryFormat | None
    existing_status: ShownStatus | None


class PreviewChanges(BaseModel):
    """How the selection compares with the feed's stored downloads.

    Attributes:
        would_add: Selected entries the feed has no download of.
        no_longer_selected: Existing downloads the config would not pick. They
            stay until removed with ``remove_downloads``.
    """

    would_add: list[str]
    no_longer_selected: list[str]


class PreviewStop(BaseModel):
    """The entry at which ``since`` ends the listing a sync would make.

    A sync's listing is lazy: the first entry uploaded before ``since``
    ends it, so nothing after that entry is seen, whatever its date. The
    entries after it are rejected as ``not_reached``.

    Attributes:
        download_id: The entry the listing ends on.
        title: Its title.
        upload_date: The day it was uploaded, before ``since``; None when
            yt-dlp gives none, which ends the listing too.
    """

    download_id: str
    title: str | None
    upload_date: date | None


class Preview(BaseModel):
    """What a config selects from a capture of its source.

    Attributes:
        status: The capture was ready.
        revision: The revision of ``feeds.yaml`` the candidate was built on.
        capture: The capture tested against.
        summary: How many entries the config takes and rejects.
        entries: The entries ``show`` asked for, in source order, with items
            that failed extraction last.
        stopped: Where ``since`` ends the listing, when it ends it before
            the newest ``limit`` entries run out.
        changes: How the selection compares with the stored downloads.
        config_effects: Side effects a write of the edit would have.
        diff: A unified diff of ``feeds.yaml`` the edit would make.
        not_replayable: Options in the candidate's ``yt_args`` that change
            what the source returns and differ from the capture's, which a
            replay cannot test; ``recapture`` tests them.
    """

    status: Literal[PreviewStatus.READY]
    revision: str
    capture: CaptureView
    summary: PreviewSummary
    entries: list[PreviewEntry]
    stopped: PreviewStop | None
    changes: PreviewChanges
    config_effects: list[str]
    diff: str
    not_replayable: list[str]


class PreviewCapturing(BaseModel):
    """A preview waiting on its capture.

    Attributes:
        status: The capture is still running.
        run: The capture run.
    """

    status: Literal[PreviewStatus.CAPTURING]
    run: RunResult


_USAGE_ERROR = 2


def _plural(count: int, noun: str) -> str:
    """Return ``count`` with ``noun``, pluralised."""
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def _retention_subject(db_feed: Feed, candidate: FeedConfig) -> str:
    """Name how the candidate's ``since`` and ``keep_last`` differ from the stored ones."""
    parts: list[str] = []
    match db_feed.since, candidate.since:
        case (None, None):
            pass
        case (None, since):
            parts.append(f"`since` is set to {since.date().isoformat()}")
        case (_, None):
            parts.append("`since` is removed")
        case (before, since) if since < before:
            parts.append(f"`since` moves earlier to {since.date().isoformat()}")
        case (before, since) if since > before:
            parts.append(f"`since` moves later to {since.date().isoformat()}")
        case _:
            pass
    match db_feed.keep_last, candidate.keep_last:
        case (None, None):
            pass
        case (None, keep_last):
            parts.append(f"`keep_last` is set to {keep_last}")
        case (_, None):
            parts.append("`keep_last` is removed")
        case (before, keep_last) if keep_last > before:
            parts.append(f"`keep_last` rises to {keep_last}")
        case (before, keep_last) if keep_last < before:
            parts.append(f"`keep_last` falls to {keep_last}")
        case _:
            pass
    return " and ".join(parts)


def _cursor_reset(subject: str, since: datetime | None) -> str:
    """Describe the sync cursor resetting to ``since``."""
    if since is None:
        return f"{subject}: the sync cursor resets, so the next sync reconsiders every entry"
    return f"{subject}: the sync cursor resets to `since`"


class PreviewFeed:
    """Test what a feed's config, or an edit to it, selects from its source.

    Attributes:
        _config_store: Holds the configuration in force.
        _feed_db: Feed database.
        _download_db: Download database.
        _run_manager: Starts and executes capture runs.
        _pruner: Finds the downloads a config would archive.
        _ytdlp_wrapper: Replays captures.
        _sources: Tells whether a url not applied yet is a podcast feed.
        _store: Where captures are kept.
        _capturer: Takes captures.
        _lock: Serializes deciding whether to start a capture.
        _started: The capture run each source's latest call started and no
            call has picked up yet, by source URL.
        _unretryable: The capture runs that failed in a way another capture
            of the same source and options fails again.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        run_manager: RunManager,
        pruner: Pruner,
        ytdlp_wrapper: YtdlpWrapper,
        sources: SourceSelector,
        store: CaptureStore,
        capturer: SourceCapturer,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._run_manager = run_manager
        self._pruner = pruner
        self._ytdlp_wrapper = ytdlp_wrapper
        self._sources = sources
        self._store = store
        self._capturer = capturer
        self._lock = asyncio.Lock()
        self._started: dict[str, str] = {}
        self._unretryable: set[str] = set()

    async def __call__(
        self,
        feed_id: str,
        edit: FeedEdit | None,
        limit: int,
        recapture: bool,
        show: PreviewShow,
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> Preview | PreviewCapturing:
        """Test the feed's config, or the config ``edit`` makes, against its source.

        Args:
            feed_id: The feed, which may not exist yet when ``edit`` creates it.
            edit: The change to test; None for the feed's current config.
            limit: How many of the source's newest videos or posts to test. A post can
                return several entries.
            recapture: Capture the source again instead of using a stored capture.
            show: Which entries to list.
            trigger: What asked for the preview, for its capture run.
            wait_seconds: Seconds to hold for a capture to finish.

        Returns:
            The preview, or the capture run while it is still going.

        Raises:
            UnknownFeedError: If there is no edit and the config does not
                define the feed.
            InvalidArgumentsError: If the edit is malformed or makes an
                invalid configuration, or yt-dlp refuses to run the
                candidate's arguments over the capture.
            YamlEditError: If the edit cannot be spliced.
            OperationRefusedError: If the candidate is a manual feed, which
                no sync lists, or a podcast feed, which yt-dlp does not read,
                or its url could not be fetched, or its capture failed.
            DatabaseOperationError: If a database query fails.
            YtdlpApiError: If yt-dlp is missing or killed during the replay.
        """
        store_text, revision = self._config_store.text, self._config_store.revision
        current = self._config_store.feeds.get(feed_id)
        if edit is None:
            if current is None:
                raise unknown_feed_error(feed_id, self._config_store.feeds)
            candidate, diff = current, ""
        else:
            text = edit.splice(feed_id)(store_text)
            candidate = self._config_store.validate(text).feeds[feed_id]
            diff = unified_diff(store_text, text)
        if candidate.is_manual:
            raise OperationRefusedError(
                f'Feed "{feed_id}" is manual: no sync lists its source, so there '
                "is nothing to preview. Set a schedule to preview its source."
            )
        # Validation requires a url of every scheduled feed.
        assert candidate.url is not None
        try:
            db_feed = await self._feed_db.get_feed_by_id(feed_id)
        except FeedNotFoundError:
            db_feed = None
        # The row knows its own url's source; a url not applied yet costs the
        # one fetch discovery would make, and none for YouTube, Patreon or X.
        if db_feed is not None and db_feed.source_url == candidate.url:
            is_podcast = db_feed.source_type == SourceType.PODCAST
        else:
            try:
                is_podcast = await self._sources.is_podcast_feed(feed_id, candidate.url)
            except SourceFetchError as e:
                raise OperationRefusedError(
                    f"The capture of {candidate.url} failed: {describe_error(e)} "
                    "Call preview_feed again to retry it."
                ) from e
        if is_podcast:
            raise OperationRefusedError(
                f'Feed "{feed_id}" is a podcast feed, which preview_feed cannot '
                "test yet."
            )

        captured = await self._capture(
            feed_id,
            candidate.url,
            db_feed,
            candidate,
            limit,
            recapture,
            trigger,
            wait_seconds,
        )
        if isinstance(captured, RunResult):
            return PreviewCapturing(status=PreviewStatus.CAPTURING, run=captured)

        started = time.monotonic()
        try:
            replayed = await replay(
                self._ytdlp_wrapper, self._store, captured, candidate, limit
            )
        except YtdlpProcessError as e:
            if e.exit_status is None:
                raise
            raise InvalidArgumentsError(
                f'yt-dlp cannot run feed "{feed_id}" as configured: '
                f"{str(e).rstrip('.')}. Correct yt_args and preview again."
            ) from e
        outcomes = replayed.outcomes
        logger.info(
            "Replayed a capture.",
            extra={
                "feed_id": feed_id,
                "entries": len(outcomes),
                "seconds": round(time.monotonic() - started, 3),
            },
        )
        # With no edit the current config is the candidate, so nothing
        # changes; with a new url the current config tests another source,
        # so every entry does.
        baseline: dict[str, Decision] = {}
        if show is PreviewShow.CHANGES:
            if edit is None:
                baseline = {o.download_id: o.decision for o in outcomes}
            elif current is not None and current.url == candidate.url:
                # A current config yt-dlp refuses decides nothing, so every
                # entry the candidate decides has changed.
                try:
                    current_outcomes = (
                        await replay(
                            self._ytdlp_wrapper, self._store, captured, current, limit
                        )
                    ).outcomes
                except YtdlpProcessError as e:
                    if e.exit_status is None:
                        raise
                    current_outcomes = []
                baseline = {o.download_id: o.decision for o in current_outcomes}

        shown = (
            await self._download_db.get_shown_downloads(
                feed_id,
                [o.download_id for o in outcomes],
                editor_on=self._config_store.settings.editor is not None,
            )
            if db_feed is not None
            else {}
        )
        existing = {download_id: d for download_id, (d, _) in shown.items()}
        entries = [
            PreviewEntry(
                download_id=o.download_id,
                title=o.title,
                upload_date=o.upload_date,
                duration=o.duration,
                decision=o.decision,
                rule=o.rule,
                format=o.format,
                existing_status=shown[o.download_id][1]
                if o.download_id in shown
                else None,
            )
            for o in outcomes
            if _shown(o, show, baseline)
        ]
        not_replayable = replay_arguments(
            candidate.yt_args, captured.source_args
        ).not_replayable
        return Preview(
            status=PreviewStatus.READY,
            revision=revision,
            capture=CaptureView(
                captured_at=captured.captured_at,
                entries=len(captured.entries) + len(captured.errors),
                limit=captured.limit,
                source_url=captured.source_url,
                yt_dlp_version=captured.yt_dlp_version,
                errors=[
                    CaptureErrorCount(count=count, message=message)
                    for message, count in Counter(
                        error.message for error in captured.errors
                    ).most_common()
                ],
            ),
            summary=PreviewSummary(
                selected=sum(o.rule is None for o in outcomes),
                rejected=dict(Counter(o.rule for o in outcomes if o.rule is not None)),
            ),
            entries=entries,
            stopped=PreviewStop(
                download_id=replayed.stopped_at.download_id,
                title=replayed.stopped_at.title,
                upload_date=replayed.stopped_at.upload_date,
            )
            if replayed.stopped_at is not None
            and any(o.rule is PreviewRule.NOT_REACHED for o in outcomes)
            else None,
            changes=PreviewChanges(
                would_add=[
                    o.download_id
                    for o in outcomes
                    if o.rule is None and o.download_id not in existing
                ],
                no_longer_selected=[
                    o.download_id
                    for o in outcomes
                    if o.rule in _LEFT_IN_PLACE
                    and o.download_id in existing
                    and existing[o.download_id].status not in _GONE
                ],
            ),
            config_effects=await self._config_effects(db_feed, candidate)
            if edit is not None and db_feed is not None
            else [],
            diff=diff,
            not_replayable=[shlex.join(option) for option in not_replayable],
        )

    async def _capture(
        self,
        feed_id: str,
        source_url: str,
        db_feed: Feed | None,
        candidate: FeedConfig,
        limit: int,
        recapture: bool,
        trigger: RunTrigger,
        wait_seconds: float,
    ) -> Capture | RunResult:
        """Return a capture of the source deep enough for ``limit``, or the run taking it.

        A capture a call started is picked up by the next call for the same
        source, whatever its ``recapture``, so a caller repeating a call
        that returned the run gets that capture rather than a new one.

        Raises:
            OperationRefusedError: If the capture run failed.
            DatabaseOperationError: If a database query fails.
        """
        async with self._lock:
            run_id = self._started.get(source_url)
            if run_id is None:
                capture = await self._store.load(source_url)
                if (
                    capture is not None
                    and not recapture
                    and capture.is_fresh(datetime.now(UTC))
                    and capture.covers(limit)
                ):
                    return capture
                run_id = await self._start_capture(
                    feed_id, source_url, db_feed, candidate, limit, trigger
                )
                self._started[source_url] = run_id

        try:
            run = await self._run_manager.wait(run_id, wait_seconds)
        except RunNotFoundError:
            # The feed was purged with its runs; nothing is left to pick up.
            run = None
        if run is not None and not run.status.finished:
            return RunResult.from_run(run, None, self._run_manager.running_id)
        async with self._lock:
            if self._started.get(source_url) == run_id:
                del self._started[source_url]
        if run is not None and run.status is not RunStatus.SUCCEEDED:
            error = run.errors[-1].message if run.errors else f"the run {run.status}"
            retry = (
                ""
                if run.id in self._unretryable
                else " Call preview_feed again to retry it."
            )
            raise OperationRefusedError(
                f"The capture of {source_url} failed: {error}{retry}"
            )
        capture = await self._store.load(source_url)
        if (
            run is None
            or run.started_at is None
            or capture is None
            or capture.captured_at < run.started_at
            or not capture.is_fresh(datetime.now(UTC))
            or not capture.covers(limit)
        ):
            # The capture this run took has since expired, or was taken for
            # a shallower limit: take another.
            return await self._capture(
                feed_id,
                source_url,
                db_feed,
                candidate,
                limit,
                True,
                trigger,
                wait_seconds,
            )
        return capture

    async def _start_capture(
        self,
        feed_id: str,
        source_url: str,
        db_feed: Feed | None,
        candidate: FeedConfig,
        limit: int,
        trigger: RunTrigger,
    ) -> str:
        """Start a capture run of the source and return its ID."""
        source = (
            (db_feed.source_type, db_feed.resolved_url or source_url)
            if db_feed is not None
            and db_feed.source_url == source_url
            and db_feed.source_type != SourceType.MANUAL
            else None
        )
        source_args = select_source_options(parse_yt_args(candidate.yt_args).options)

        async def work(tracker: RunTracker) -> None:
            async def seen() -> None:
                await tracker.count(seen=1)

            try:
                await self._capturer.capture(
                    feed_id, source_url, source, source_args, limit, seen
                )
            except (CaptureEntryError, YtdlpProcessError) as e:
                # An entry the listing cannot place, or options yt-dlp
                # refuses to parse (exit 2), fail every capture alike.
                if isinstance(e, CaptureEntryError) or e.exit_status == _USAGE_ERROR:
                    self._unretryable.add(tracker.run_id)
                raise

        run = await self._run_manager.start_capture(feed_id, trigger, work)
        return run.id

    async def _config_effects(self, db_feed: Feed, candidate: FeedConfig) -> list[str]:
        """Describe what a write of the candidate would do beyond the file.

        The reconciler compares a new config with the feed's stored row, and
        so does this, with the decisions it calls.

        Raises:
            DatabaseOperationError: If a database query fails.
            PruneError: If finding the downloads to archive fails.
        """
        effects: list[str] = []
        cursor_reset = False
        if candidate.url != db_feed.source_url:
            effects.append(_cursor_reset("`url` changes", candidate.since))
            cursor_reset = True
        elif candidate.enabled and not db_feed.is_enabled:
            effects.append(_cursor_reset("`enabled` turns on", candidate.since))
            cursor_reset = True
        effects += await self._retention_effects(db_feed, candidate, cursor_reset)
        if (
            transcripts := await self._transcript_effect(db_feed, candidate)
        ) is not None:
            effects.append(transcripts)
        return effects

    async def _transcript_effect(
        self, db_feed: Feed, candidate: FeedConfig
    ) -> str | None:
        """Describe what the reconciler would do to the feed's stored transcripts.

        It changes the transcripts of the feed's DOWNLOADED downloads: it
        fetches them for the ones without one, deletes the stored ones, or
        deletes and fetches them all again.

        Raises:
            DatabaseOperationError: If a database query fails.
        """
        change = plan_transcript_change(
            db_feed.transcript_lang,
            db_feed.transcript_source_priority,
            candidate.transcript_lang,
            candidate.transcript_source_priority,
        )
        if change is None:
            return None
        downloads = await self._download_db.get_downloads_by_status(
            DownloadStatus.DOWNLOADED, feed_id=db_feed.id
        )
        match change:
            case TranscriptChange.ENABLED:
                count = sum(not d.transcript_ext for d in downloads)
                sentence = (
                    f"`transcript_lang` is set to {candidate.transcript_lang}: "
                    f"transcripts will be fetched for {_plural(count, 'download')}"
                )
            case TranscriptChange.DISABLED:
                count = sum(
                    bool(d.transcript_lang and d.transcript_ext) for d in downloads
                )
                sentence = (
                    f"`transcript_lang` is removed: "
                    f"{_plural(count, 'stored transcript')} will be deleted"
                )
            case TranscriptChange.LANGUAGE_CHANGED:
                count = len(downloads)
                sentence = (
                    f"`transcript_lang` changes to {candidate.transcript_lang}: "
                    f"{_plural(count, 'transcript')} will be fetched again"
                )
            case TranscriptChange.PRIORITY_CHANGED:
                count = len(downloads)
                sentence = (
                    "`transcript_source_priority` changes: "
                    f"{_plural(count, 'transcript')} will be fetched again"
                )
        return sentence if count else None

    async def _retention_effects(
        self, db_feed: Feed, candidate: FeedConfig, cursor_reset: bool
    ) -> list[str]:
        """Describe what a change of ``since`` or ``keep_last`` would do.

        Raises:
            DatabaseOperationError: If a database query fails.
            PruneError: If finding the downloads to archive fails.
        """
        effects: list[str] = []
        subject = _retention_subject(db_feed, candidate)
        change = plan_retention_change(
            db_feed,
            candidate.since,
            candidate.keep_last,
            {"feed_id": db_feed.id, "preview": True},
        )
        if change is None:
            return effects
        if change.restore:
            restored = await self._download_db.get_downloads_by_status(
                DownloadStatus.ARCHIVED,
                feed_id=db_feed.id,
                published_after=change.published_after,
                limit=change.restore_limit,
            )
            if restored:
                effects.append(
                    f"{subject}: {_plural(len(restored), 'archived download')} "
                    "will be restored"
                )
        archived = (
            await self._pruner.identify_prune_candidates(
                db_feed.id, candidate.keep_last, candidate.since
            )
        ).keys() - (
            await self._pruner.identify_prune_candidates(
                db_feed.id, db_feed.keep_last, db_feed.since
            )
        ).keys()
        if archived:
            effects.append(
                f"{subject}: {_plural(len(archived), 'download')} will be archived "
                "at the next sync"
            )
        if change.new_sync is not None and not cursor_reset:
            new_sync, _ = change.new_sync
            effects.append(
                f"{subject}: the sync cursor resets, so the next sync reconsiders "
                "every entry"
                if new_sync == MIN_SYNC_DATE
                else f"{subject}: the sync cursor moves to "
                f"{new_sync.date().isoformat()}"
            )
        return effects


def _shown(outcome: Outcome, show: PreviewShow, baseline: dict[str, Decision]) -> bool:
    """Return whether ``show`` lists an outcome.

    Args:
        outcome: What the candidate does with an entry.
        show: Which entries to list.
        baseline: What the current config decides for each entry, for
            ``changes``; an entry it does not decide counts as changed.

    Returns:
        True when the entry is listed.
    """
    match show:
        case PreviewShow.ALL:
            return True
        case PreviewShow.SELECTED:
            return outcome.rule is None
        case PreviewShow.REJECTED:
            return outcome.rule is not None
        case PreviewShow.CHANGES:
            return (
                outcome.download_id not in baseline
                or baseline[outcome.download_id] != outcome.decision
            )
