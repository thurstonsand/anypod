"""Status operations: the state of the server and of every feed."""

from datetime import datetime
from enum import StrEnum
from importlib.metadata import version as package_version

from pydantic import BaseModel

from ..config import ConfigStatus, ConfigStore
from ..data_coordinator import ConversionQueue
from ..db import DownloadDatabase, FeedDatabase, RunDatabase
from ..db.types import RunStatus
from ..path_manager import PathManager
from ..run_manager import RunManager
from ..schedule import FeedScheduler
from ..transcription.queue import TranscriptionQueue
from ..ytdlp_grammar import PARSER_VERSION
from ..ytdlp_wrapper import YtdlpWrapper
from .feed_listing import FeedDownloadCounts
from .run_result import RunResult

GUIDE = (
    "read_guide explains how to change feeds, write filters and diagnose episodes "
    "with these tools."
)
"""Where a session that starts at the status learns how to use the tools."""


def anypod_version() -> str:
    """Return the installed Anypod version, from the package metadata."""
    return package_version("anypod")


class FeedState(StrEnum):
    """Whether a feed syncs.

    ACTIVE feeds are in the config and enabled, DISABLED feeds are in the
    config with ``enabled: false``, and RETIRED feeds are no longer in the
    config but keep their downloads and RSS. APPLY_FAILED feeds' latest
    config change did not take effect, whatever the config says.
    """

    ACTIVE = "active"
    DISABLED = "disabled"
    RETIRED = "retired"
    APPLY_FAILED = "apply_failed"


class LastRun(BaseModel):
    """A feed's most recently finished run.

    Attributes:
        run_id: The run identifier.
        status: How the run finished.
        finished_at: When the run finished.
    """

    run_id: str
    status: RunStatus
    finished_at: datetime | None


class FeedStatus(BaseModel):
    """The state of one feed.

    Attributes:
        feed_id: The feed identifier.
        title: The feed's title, if known.
        state: Whether the feed syncs.
        error: Why the feed's latest config change did not take effect, while
            its state is ``apply_failed``.
        source_type: What kind of source the feed follows, once resolved.
        schedule: The feed's cron schedule, ``manual``, or null once retired.
        rss_url: Where the feed's RSS is served.
        last_run: The feed's most recently finished run.
        next_run_at: When the feed's next scheduled sync runs.
        consecutive_failures: Syncs in a row that failed to fetch the source.
        downloads: How many downloads the feed has in each status.
    """

    feed_id: str
    title: str | None
    state: FeedState
    error: str | None
    source_type: str | None
    schedule: str | None
    rss_url: str
    last_run: LastRun | None
    next_run_at: datetime | None
    consecutive_failures: int
    downloads: FeedDownloadCounts


class FeedList(BaseModel):
    """The state of every feed, configured or retired.

    Attributes:
        feeds: Each feed's state, ordered by feed ID.
    """

    feeds: list[FeedStatus]


class ListFeeds:
    """Report the state of every feed, configured or retired.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _run_db: Run database.
        _run_manager: Knows why each feed's latest config apply failed.
        _scheduler: Schedules each feed's syncs.
        _path_manager: Builds each feed's RSS URL.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        run_db: RunDatabase,
        run_manager: RunManager,
        scheduler: FeedScheduler,
        path_manager: PathManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._run_db = run_db
        self._run_manager = run_manager
        self._scheduler = scheduler
        self._path_manager = path_manager

    async def __call__(self) -> FeedList:
        """Return every feed's state.

        Returns:
            Each feed in the config or the database, ordered by feed ID.

        Raises:
            DatabaseOperationError: If a database query fails.
        """
        configs = self._config_store.feeds
        rows = {feed.id: feed for feed in await self._feed_db.get_feeds()}
        counts = await self._download_db.count_downloads_by_feed_and_status(
            editor_on=self._config_store.settings.editor is not None
        )
        last_runs = await self._run_db.get_last_finished_runs(None)
        apply_errors = await self._run_manager.apply_errors()

        statuses: list[FeedStatus] = []
        for feed_id in sorted(set(configs) | set(rows)):
            config = configs.get(feed_id)
            row = rows.get(feed_id)
            if config is None:
                state, schedule = FeedState.RETIRED, None
            else:
                state = FeedState.ACTIVE if config.enabled else FeedState.DISABLED
                schedule = config.schedule.cron_str if config.schedule else "manual"
            error = apply_errors.get(feed_id)
            if error is not None:
                state = FeedState.APPLY_FAILED
            config_title = config.metadata.title if config and config.metadata else None
            last_run = last_runs.get(feed_id)
            statuses.append(
                FeedStatus(
                    feed_id=feed_id,
                    title=(row.title if row else None) or config_title,
                    state=state,
                    error=error,
                    source_type=row.source_type.value.lower() if row else None,
                    schedule=schedule,
                    rss_url=self._path_manager.feed_url(feed_id),
                    last_run=(
                        LastRun(
                            run_id=last_run.id,
                            status=last_run.status,
                            finished_at=last_run.finished_at,
                        )
                        if last_run
                        else None
                    ),
                    next_run_at=self._scheduler.next_run_at(feed_id),
                    consecutive_failures=row.consecutive_failures if row else 0,
                    downloads=FeedDownloadCounts.from_counts(counts.get(feed_id, {})),
                )
            )
        return FeedList(feeds=statuses)


class ConfigState(BaseModel):
    """The state of ``feeds.yaml``.

    Attributes:
        revision: The revision in force.
        status: Whether the file on disk is the configuration in force.
        error: Why the file on disk was refused, while it is invalid.
        writable: Whether anypod can write the file.
        restart_required: Server settings changed since boot, which take
            effect at the next restart.
    """

    revision: str
    status: ConfigStatus
    error: str | None
    writable: bool
    restart_required: list[str]


class EpisodeInProgress(BaseModel):
    """An episode a background queue is working on.

    Attributes:
        feed_id: Its feed.
        download_id: Its download.
    """

    feed_id: str
    download_id: str


class QueueState(BaseModel):
    """What the conversion or the transcription queue is doing.

    Attributes:
        queued: How many episodes wait.
        current: The episodes it is working on.
    """

    queued: int
    current: list[EpisodeInProgress]


class FailedEpisodes(BaseModel):
    """A feed's episodes the editor failed on.

    Attributes:
        feed_id: Their feed.
        download_ids: The episodes.
    """

    feed_id: str
    download_ids: list[str]


class EditorState(BaseModel):
    """The editor's model and the episodes it failed on.

    Attributes:
        model: The server's ``editor.model``, or None when no editor is set.
        failed: Each feed's DOWNLOADED episodes whose edit or chapters
            failed and stand that way; ``refresh_metadata`` with ``edit``
            tries them again.
        error: The error of the most recent of those failures, as the
            provider returned it; None when there are none.
    """

    model: str | None
    failed: list[FailedEpisodes]
    error: str | None


class Status(BaseModel):
    """The state of the server and of every feed.

    Attributes:
        version: The Anypod version.
        yt_dlp_version: The version of the yt-dlp binary, which does every listing and download.
        yt_dlp_parser_version: The version of the yt-dlp library, which only parses yt_args.
        guide: Which tool explains how to use the others.
        config: The state of ``feeds.yaml``.
        running: The run holding the feed lock, if any.
        queued_runs: How many runs wait for the feed lock.
        conversion: What the conversion queue is doing.
        transcription: What the transcription queue is doing.
        editor: The editor's model and the episodes it failed on.
        feeds: Each feed's state.
    """

    version: str
    yt_dlp_version: str
    yt_dlp_parser_version: str
    guide: str
    config: ConfigState
    running: RunResult | None
    queued_runs: int
    conversion: QueueState
    transcription: QueueState
    editor: EditorState
    feeds: list[FeedStatus]


class GetStatus:
    """Report the state of the server and of every feed.

    Attributes:
        _config_store: Holds ``feeds.yaml`` and its state.
        _list_feeds: Reports every feed's state.
        _download_db: Knows the episodes the editor failed on.
        _run_db: Run database.
        _ytdlp_wrapper: Reports the installed yt-dlp version.
        _conversion_queue: Reports what conversion is doing.
        _transcription_queue: Reports what transcription is doing.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        list_feeds: ListFeeds,
        download_db: DownloadDatabase,
        run_db: RunDatabase,
        ytdlp_wrapper: YtdlpWrapper,
        conversion_queue: ConversionQueue,
        transcription_queue: TranscriptionQueue,
    ) -> None:
        self._config_store = config_store
        self._list_feeds = list_feeds
        self._download_db = download_db
        self._run_db = run_db
        self._ytdlp_wrapper = ytdlp_wrapper
        self._conversion_queue = conversion_queue
        self._transcription_queue = transcription_queue

    async def __call__(self) -> Status:
        """Return the server's state.

        Returns:
            Versions, the config's state, the running run, the queue length,
            what conversion and transcription are doing, what the editor failed on, and
            every feed's state.

        Raises:
            DatabaseOperationError: If a database query fails.
            YtdlpApiError: If yt-dlp cannot report its version.
        """
        running = await self._run_db.list_runs(
            feed_id=None, kind=None, status=RunStatus.RUNNING, since=None, limit=1
        )
        store = self._config_store
        conversion = self._conversion_queue.status()
        transcription = await self._transcription_queue.status()
        editor = store.settings.editor
        failures = await self._download_db.editor_failures()
        return Status(
            version=anypod_version(),
            yt_dlp_version=await self._ytdlp_wrapper.yt_dlp_version(),
            yt_dlp_parser_version=PARSER_VERSION,
            guide=GUIDE,
            config=ConfigState(
                revision=store.revision,
                status=store.status,
                error=store.error,
                writable=store.writable,
                restart_required=list(store.restart_pending),
            ),
            running=RunResult.from_run(running[0], None, None) if running else None,
            queued_runs=await self._run_db.count_runs(RunStatus.QUEUED),
            conversion=QueueState(
                queued=conversion.queued,
                current=[
                    EpisodeInProgress(feed_id=d.feed_id, download_id=d.id)
                    for d in [conversion.current]
                    if d is not None
                ],
            ),
            transcription=QueueState(
                queued=transcription.queued,
                current=[
                    EpisodeInProgress(feed_id=d.feed_id, download_id=d.id)
                    for d in transcription.current
                ],
            ),
            editor=EditorState(
                model=None if editor is None else str(editor.model),
                failed=[
                    FailedEpisodes(feed_id=feed_id, download_ids=download_ids)
                    for feed_id, download_ids in failures.failed.items()
                ],
                error=failures.error,
            ),
            feeds=(await self._list_feeds()).feeds,
        )
