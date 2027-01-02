"""Default mode implementation for Anypod.

This module provides the default execution mode that initializes all components,
runs state reconciliation, starts the scheduler, and manages the application lifecycle.
"""

import asyncio
from datetime import UTC, datetime, timedelta
import logging
import os
from pathlib import Path
import time
from urllib.parse import urlparse

from alembic.config import Config as AlembicConfig

from alembic import command as alembic_command

from ..chapters.queue import ChaptersQueue
from ..clips import ClipLibrary, ClipPages
from ..config import AppSettings, ConfigStore, MediaConversionPreset
from ..config_applier import ConfigApplier
from ..data_coordinator import (
    ConversionQueue,
    DataCoordinator,
    Downloader,
    Enqueuer,
    Pruner,
)
from ..db import (
    AppStateDatabase,
    CallDatabase,
    ClipDatabase,
    ConfigRevisionDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    RunDatabase,
)
from ..db.sqlalchemy_core import SqlalchemyCore
from ..editor.queue import EditorQueue
from ..editor.rules import RuleReviews
from ..exceptions import ConfigLoadError
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..file_manager import FileManager
from ..http_client import new_http_client
from ..image_downloader import ImageDownloader
from ..manual_submission_service import ManualSubmissionService
from ..media_processor import MediaProcessor
from ..metrics import MetricEvent, ended_by
from ..operations import Operations
from ..operations.status import anypod_version
from ..path_manager import PathManager
from ..podcast_feed import PodcastSource
from ..rss import RSSFeedGenerator
from ..run_manager import RunManager
from ..schedule import FeedScheduler
from ..server import create_admin_server, create_server
from ..sources import SourceSelector
from ..state_reconciler import StateReconciler
from ..transcription.queue import TranscriptionQueue
from ..transcripts import TranscriptIndex, TranscriptStore
from ..transcripts.edit import TranscriptEdits
from ..ytdlp_wrapper import YtdlpSource, YtdlpWrapper
from ..ytdlp_wrapper.handlers import HandlerSelector

logger = logging.getLogger(__name__)

CONFIG_WATCH_INTERVAL = timedelta(seconds=2)
TRANSCRIPTION_POLL_INTERVAL = timedelta(seconds=15)
EDITOR_POLL_INTERVAL = timedelta(seconds=15)
CHAPTERS_POLL_INTERVAL = timedelta(seconds=15)
MODEL_DOWNLOAD_RETRY = timedelta(minutes=15)


def _find_alembic_ini() -> Path | None:
    """Locate alembic.ini in the working directory or project root."""
    candidates = [
        Path.cwd() / "alembic.ini",
        Path(__file__).resolve().parents[3] / "alembic.ini",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


def _run_migrations_sync(db_dir: Path) -> None:
    """Run Alembic migrations synchronously against the SQLite database."""
    alembic_ini = _find_alembic_ini()
    if alembic_ini is None:
        logger.debug("alembic.ini not found; skipping automatic startup migrations.")
        return

    db_path = (db_dir / "anypod.db").resolve()
    alembic_cfg = AlembicConfig(str(alembic_ini))
    alembic_cfg.set_main_option("script_location", str(alembic_ini.parent / "alembic"))
    alembic_cfg.attributes["configure_logger"] = False
    alembic_cfg.attributes["database_url"] = f"sqlite:///{db_path}"
    alembic_command.upgrade(alembic_cfg, "head")


def _validate_runtime_paths(settings: AppSettings) -> None:
    """Validate runtime-only filesystem paths and emit helpful startup warnings."""
    if settings.cookies_path is not None:
        if settings.cookies_path.is_dir():
            raise ConfigLoadError(
                f"COOKIES_PATH '{settings.cookies_path}' is a directory, not a file. "
                "If using Docker, make sure the cookies file exists on the host before "
                "starting the container so Docker does not auto-create an empty directory.",
                config_file=str(settings.cookies_path),
            )
        if not settings.cookies_path.is_file():
            raise ConfigLoadError(
                f"COOKIES_PATH '{settings.cookies_path}' does not exist or is not a regular file.",
                config_file=str(settings.cookies_path),
            )

    custom_feeds = [
        fid
        for fid, cfg in settings.feeds.items()
        if cfg.enabled and cfg.media_conversion == MediaConversionPreset.CUSTOM
    ]
    if custom_feeds:
        script_path = settings.effective_custom_conversion_script
        if not script_path.is_file():
            raise ConfigLoadError(
                f"Feeds {custom_feeds} use 'media_conversion: custom', but hook script "
                f"'{script_path}' does not exist. Create it or set MEDIA_CONVERSION_SCRIPT.",
                config_file=str(script_path),
            )
        if not os.access(script_path, os.X_OK):
            raise ConfigLoadError(
                f"Custom media conversion hook script '{script_path}' is not executable "
                "(run chmod +x).",
                config_file=str(script_path),
            )

    parsed_base = urlparse(settings.base_url)
    if parsed_base.hostname in ("localhost", "127.0.0.1", "::1"):
        logger.warning(
            "BASE_URL points to a loopback address (%s). RSS enclosures and artwork URLs "
            "will not be reachable from external podcast apps (and apps like Pocket Casts "
            "cache feed URLs permanently). Set BASE_URL to your reachable URL.",
            settings.base_url,
            extra={"base_url": settings.base_url},
        )


async def _cancel(task: asyncio.Task[None] | None, name: str) -> None:
    """Cancel a background task if it is still running and wait for it to end."""
    if task is None or task.done():
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        logger.info(f"{name} cancelled.")
    except Exception as e:
        logger.error(f"Error cancelling {name.lower()}.", exc_info=e)


async def graceful_shutdown(
    scheduler: FeedScheduler | None,
    run_manager: RunManager | None,
    db_core: SqlalchemyCore | None,
    reconcile_task: asyncio.Task[None] | None,
    watch_task: asyncio.Task[None] | None,
    transcript_index: TranscriptIndex | None,
    clip_library: ClipLibrary | None,
    conversion_task: asyncio.Task[None] | None,
    transcription_task: asyncio.Task[None] | None,
    editor_task: asyncio.Task[None] | None,
    chapters_task: asyncio.Task[None] | None,
) -> None:
    """Perform graceful shutdown of all components in correct order.

    Args:
        scheduler: The feed scheduler instance to shutdown.
        run_manager: The run manager, whose unfinished runs are interrupted.
        db_core: The database core instance to close.
        reconcile_task: The background boot apply task, cancelled if still running.
        watch_task: The task applying hand edits of the config file.
        transcript_index: The transcript search index, whose sync in progress
            is stopped; the next start syncs again.
        clip_library: Renders clips; a render it stops resumes at the next start.
        conversion_task: The conversion queue; the conversion in progress is
            stopped, and a QUEUED download is fetched again after the next start.
        transcription_task: The transcription queue; the episode in progress
            stays queued and is transcribed again at the next start.
        editor_task: The editor queue; the edit in progress writes nothing
            and is made again at the next start.
        chapters_task: The chapters queue; the chapters in progress are
            written again at the next start.
    """
    logger.info("Shutdown signal received.")
    started = time.monotonic()

    # Step 0: Stop taking hand edits, and cancel the boot apply if still running
    await _cancel(watch_task, "Config file watch")
    await _cancel(reconcile_task, "Background boot apply")
    if clip_library:
        await clip_library.shutdown()
    await _cancel(conversion_task, "Conversion queue")
    await _cancel(transcription_task, "Transcription queue")
    await _cancel(editor_task, "Editor queue")
    await _cancel(chapters_task, "Chapters queue")

    # Step 1: Stop scheduler (no new jobs; jobs in progress are cancelled)
    if scheduler:
        try:
            await scheduler.stop()
            logger.info("Scheduler shutdown completed.")
        except Exception as e:
            logger.error("Error shutting down scheduler.", exc_info=e)

    # Step 2: Interrupt unfinished runs
    if run_manager:
        try:
            await run_manager.shutdown()
            logger.info("Run manager shutdown completed.")
        except Exception as e:
            logger.error("Error shutting down run manager.", exc_info=e)

    # Step 3: Stop indexing transcripts, now that nothing asks for it, and
    # close database connections
    if transcript_index:
        await transcript_index.shutdown()
    if db_core:
        try:
            await db_core.close()
            logger.info("Database connections closed.")
        except Exception as e:
            logger.error("Error closing database connections.", exc_info=e)

    logger.info(
        "Anypod shutdown completed.",
        extra={
            "event": MetricEvent.SHUTDOWN,
            "seconds": round(time.monotonic() - started, 3),
        },
    )


async def _apply_boot_and_start_scheduler(
    config_applier: ConfigApplier, scheduler: FeedScheduler
) -> None:
    """Apply every configured feed in the background, then start the scheduler.

    Runs after the HTTP server has started listening so health checks and
    cached RSS/media endpoints are immediately available. Each feed's apply
    run reconciles it and gives it a scheduled job when it syncs on one; the
    job of a feed that reconciled also runs once as soon as the scheduler
    starts, as the feed's boot sync.

    Args:
        config_applier: Applies each configured feed as an apply run.
        scheduler: FeedScheduler to start once every feed is applied.
    """
    try:
        await config_applier.apply_boot()
    except Exception as e:
        logger.error(
            "Boot apply failed; feeds applied so far stay scheduled.", exc_info=e
        )

    await scheduler.start()
    logger.info(
        "Boot apply finished and scheduler started.",
        extra={"scheduled_feeds": scheduler.get_scheduled_feed_ids()},
    )


async def _init(
    config_store: ConfigStore,
) -> tuple[
    SqlalchemyCore,
    FileManager,
    FeedDatabase,
    DownloadDatabase,
    FeedScheduler,
    RunManager,
    Operations,
    ConfigApplier,
    TranscriptIndex,
    ClipLibrary,
    ClipPages,
    TranscriptStore,
    DataCoordinator,
    ConversionQueue,
    TranscriptionQueue,
    EditorQueue,
    ChaptersQueue,
]:
    settings = config_store.settings
    _validate_runtime_paths(settings)

    path_manager = PathManager(
        base_data_dir=settings.data_dir,
        base_url=settings.base_url,
    )

    logger.debug("Initializing database components.")

    db_dir = await path_manager.db_dir()
    await asyncio.to_thread(_run_migrations_sync, db_dir)
    db_core = SqlalchemyCore(db_dir)
    file_manager = FileManager(path_manager)

    app_state_db = AppStateDatabase(db_core)
    feed_db = FeedDatabase(db_core)
    download_db = DownloadDatabase(db_core)
    event_db = EventDatabase(db_core)
    run_db = RunDatabase(db_core)
    call_db = CallDatabase(db_core)
    clip_db = ClipDatabase(db_core)
    layer_db = LayerDatabase(db_core)
    revision_db = ConfigRevisionDatabase(db_core)
    interrupted = await run_db.interrupt_unfinished_runs()
    if interrupted:
        logger.warning(
            "Marked runs left unfinished by the previous process as interrupted.",
            extra={"interrupted_runs": interrupted},
        )

    ffmpeg = FFmpeg()
    ffprobe = FFProbe()
    handler_selector = HandlerSelector(ffprobe)
    ytdlp_wrapper = YtdlpWrapper(
        paths=path_manager,
        pot_provider_url=settings.pot_provider_url,
        app_state_db=app_state_db,
        yt_channel=settings.yt_channel,
        yt_update_freq=settings.yt_dlp_update_freq,
        ffmpeg=ffmpeg,
        ffprobe=ffprobe,
        handler_selector=handler_selector,
    )
    ytdlp_source = YtdlpSource(ytdlp_wrapper, settings.cookies_path)
    sources = SourceSelector(
        ytdlp_source,
        PodcastSource(new_http_client(), path_manager, ffprobe, ffmpeg),
    )
    rss_generator = RSSFeedGenerator(
        download_db=download_db, config_store=config_store, paths=path_manager
    )
    image_downloader = ImageDownloader(
        paths=path_manager,
        sources=sources,
        ffprobe=ffprobe,
        ffmpeg=ffmpeg,
    )

    enqueuer = Enqueuer(
        sources=sources,
        download_db=download_db,
        event_db=event_db,
        feed_db=feed_db,
    )
    media_processor = MediaProcessor(
        ffmpeg=ffmpeg,
        ffprobe=ffprobe,
        custom_script_path=settings.effective_custom_conversion_script,
    )
    downloader = Downloader(
        download_db=download_db,
        file_manager=file_manager,
        sources=sources,
        ffprobe=ffprobe,
        ffmpeg=ffmpeg,
        media_processor=media_processor,
    )
    pruner = Pruner(download_db=download_db, file_manager=file_manager)

    transcript_store = TranscriptStore(path_manager, layer_db)
    transcript_index = TranscriptIndex(
        path_manager.transcript_index_path, transcript_store, download_db, layer_db
    )
    # One run (or maintenance job) holds the feed lock at a time; feeds are
    # registered on the scheduler by their apply runs.
    feed_lock = asyncio.Semaphore(1)
    conversion_queue = ConversionQueue(downloader, config_store, event_db, feed_lock)
    data_coordinator = DataCoordinator(
        enqueuer=enqueuer,
        downloader=downloader,
        conversions=conversion_queue,
        pruner=pruner,
        rss_generator=rss_generator,
        download_db=download_db,
        feed_db=feed_db,
        transcript_index=transcript_index,
    )

    # Phase 1: fast local-only reconciliation before binding HTTP servers
    if abandoned := await file_manager.delete_abandoned_staging_dirs():
        logger.info(
            "Deleted staging directories left by unfinished downloads.",
            extra={"feed_count": abandoned},
        )
    state_reconciler = StateReconciler(
        file_manager=file_manager,
        image_downloader=image_downloader,
        feed_db=feed_db,
        download_db=download_db,
        sources=sources,
        downloader=downloader,
        config_store=config_store,
    )
    await state_reconciler.reconcile_local_state()

    run_manager = RunManager(
        run_db=run_db,
        event_db=event_db,
        data_coordinator=data_coordinator,
        config_store=config_store,
        feed_lock=feed_lock,
    )
    scheduler = FeedScheduler(
        config_store=config_store,
        run_manager=run_manager,
        feed_semaphore=feed_lock,
        timezone=settings.effective_timezone,
    )
    config_applier = ConfigApplier(
        config_store=config_store,
        revision_db=revision_db,
        run_manager=run_manager,
        run_db=run_db,
        feed_db=feed_db,
        download_db=download_db,
        event_db=event_db,
        file_manager=file_manager,
        state_reconciler=state_reconciler,
        scheduler=scheduler,
        data_coordinator=data_coordinator,
    )
    await config_applier.record_boot()
    clip_library = ClipLibrary(
        clip_db, download_db, feed_db, transcript_store, path_manager, ffmpeg, ffprobe
    )
    if resumed := await clip_library.resume():
        logger.info(
            "Rendering clips left unfinished by the previous process again.",
            extra={"clips": resumed},
        )
    clip_pages = ClipPages(
        clip_db, download_db, feed_db, transcript_store, clip_library, path_manager
    )
    transcription_queue = TranscriptionQueue(
        download_db=download_db,
        layer_db=layer_db,
        paths=path_manager,
        data_coordinator=data_coordinator,
        index=transcript_index,
        threads=settings.transcription_threads,
        workers=settings.transcription_workers,
        poll_interval=TRANSCRIPTION_POLL_INTERVAL,
        model_retry=MODEL_DOWNLOAD_RETRY,
    )
    editor_queue = EditorQueue(
        download_db=download_db,
        feed_db=feed_db,
        data_coordinator=data_coordinator,
        edits=TranscriptEdits(layer_db, transcript_index, path_manager),
        rules=RuleReviews(layer_db, download_db, feed_db, event_db, transcript_index),
        config_store=config_store,
        voices_recognised=transcription_queue.voices_recognised,
        poll_interval=EDITOR_POLL_INTERVAL,
    )
    chapters_queue = ChaptersQueue(
        download_db=download_db,
        feed_db=feed_db,
        sources=sources,
        data_coordinator=data_coordinator,
        store=transcript_store,
        config_store=config_store,
        poll_interval=CHAPTERS_POLL_INTERVAL,
    )
    operations = Operations.create(
        config_store=config_store,
        feed_db=feed_db,
        download_db=download_db,
        run_db=run_db,
        call_db=call_db,
        revision_db=revision_db,
        event_db=event_db,
        file_manager=file_manager,
        path_manager=path_manager,
        data_coordinator=data_coordinator,
        run_manager=run_manager,
        scheduler=scheduler,
        config_applier=config_applier,
        manual_submission_service=ManualSubmissionService(ytdlp_source),
        ytdlp_wrapper=ytdlp_wrapper,
        sources=sources,
        transcript_store=transcript_store,
        transcript_index=transcript_index,
        layer_db=layer_db,
        clip_db=clip_db,
        clip_library=clip_library,
        ffprobe=ffprobe,
        conversion_queue=conversion_queue,
        transcription_queue=transcription_queue,
        cookies_path=settings.cookies_path,
    )
    scheduler.schedule_maintenance_job(
        job_id="yt_dlp_update",
        interval=settings.yt_dlp_update_freq,
        callback=ytdlp_wrapper.update_yt_dlp,
    )
    call_retention = settings.call_retention
    history_retention = settings.history_retention
    clip_retention = settings.clip_retention
    if (
        call_retention is not None
        or history_retention is not None
        or clip_retention is not None
    ):

        async def prune_records() -> bool:
            metric = {"event": MetricEvent.RETENTION_SWEEP}
            started = time.monotonic()
            swept: dict[str, object] = {}
            try:
                if call_retention is not None:
                    swept["deleted_calls"] = await call_db.delete_calls_before(
                        datetime.now(UTC) - call_retention
                    )
                    swept["call_retention"] = str(call_retention)
                if history_retention is not None:
                    cutoff = datetime.now(UTC) - history_retention
                    swept["deleted_runs"] = await run_db.delete_finished_before(cutoff)
                    swept["deleted_events"] = await event_db.delete_before(cutoff)
                    swept["history_retention"] = str(history_retention)
                if clip_retention is not None:
                    swept["deleted_clips"] = await clip_library.expire(clip_retention)
                    swept["clip_retention"] = str(clip_retention)
            except BaseException as e:
                level, ended = ended_by(e)
                logger.log(
                    level,
                    "Retention sweep did not finish.",
                    extra={
                        **metric,
                        **ended,
                        "seconds": round(time.monotonic() - started, 3),
                        **swept,
                    },
                )
                raise
            logger.info(
                "Deleted records past their retention.",
                extra={
                    **metric,
                    "outcome": "ok",
                    "seconds": round(time.monotonic() - started, 3),
                    **swept,
                },
            )
            return True

        scheduler.schedule_maintenance_job(
            job_id="retention",
            interval=timedelta(days=1),
            callback=prune_records,
        )

    return (
        db_core,
        file_manager,
        feed_db,
        download_db,
        scheduler,
        run_manager,
        operations,
        config_applier,
        transcript_index,
        clip_library,
        clip_pages,
        transcript_store,
        data_coordinator,
        conversion_queue,
        transcription_queue,
        editor_queue,
        chapters_queue,
    )


async def default(config_store: ConfigStore) -> None:
    """Main async entry point for default mode.

    Initializes local state and HTTP servers immediately, then runs upstream
    feed reconciliation and starts the scheduler in the background so startup
    never blocks health checks or cached RSS/media serving.

    Args:
        config_store: Store holding the application settings and feed configurations.
    """
    settings = config_store.settings
    logger.debug(
        "Starting Anypod in default mode.",
        extra={"config_file": str(settings.config_file)},
    )

    db_core: SqlalchemyCore | None = None
    scheduler: FeedScheduler | None = None
    run_manager: RunManager | None = None
    reconcile_task: asyncio.Task[None] | None = None
    watch_task: asyncio.Task[None] | None = None
    transcript_index: TranscriptIndex | None = None
    clip_library: ClipLibrary | None = None
    conversion_task: asyncio.Task[None] | None = None
    transcription_task: asyncio.Task[None] | None = None
    editor_task: asyncio.Task[None] | None = None
    chapters_task: asyncio.Task[None] | None = None
    try:
        (
            db_core,
            file_manager,
            feed_db,
            download_db,
            scheduler,
            run_manager,
            operations,
            config_applier,
            transcript_index,
            clip_library,
            clip_pages,
            transcript_store,
            data_coordinator,
            conversion_queue,
            transcription_queue,
            editor_queue,
            chapters_queue,
        ) = await _init(config_store)

        server = create_server(
            settings=settings,
            file_manager=file_manager,
            feed_database=feed_db,
            download_database=download_db,
            operations=operations,
            clip_pages=clip_pages,
            transcript_store=transcript_store,
            shutdown_callback=lambda: graceful_shutdown(
                scheduler,
                run_manager,
                db_core,
                reconcile_task,
                watch_task,
                transcript_index,
                clip_library,
                conversion_task,
                transcription_task,
                editor_task,
                chapters_task,
            ),
            include_admin=settings.single_server_mode,
        )

        servers = [server]
        log_extra: dict[str, object] = {
            "event": MetricEvent.STARTUP,
            "version": anypod_version(),
            "feeds": len(config_store.feeds),
            "single_server_mode": settings.single_server_mode,
            "server_host": settings.server_host,
            "server_port": settings.server_port,
        }

        if settings.single_server_mode:
            logger.warning(
                "Single-server mode enabled: admin APIs are exposed on the public server port. "
                "Ensure admin routes are protected at the infrastructure level (e.g., Cloudflare Access).",
                extra={
                    "server_host": settings.server_host,
                    "server_port": settings.server_port,
                },
            )
        else:
            admin_server = create_admin_server(
                settings=settings,
                feed_database=feed_db,
                operations=operations,
            )
            servers.append(admin_server)
            log_extra["admin_port"] = settings.admin_server_port

        logger.info(
            "Starting HTTP server and background state reconciliation.",
            extra=log_extra,
        )

        # Log actionable startup summary with RSS and admin URLs
        enabled_feed_ids = [
            fid for fid, cfg in config_store.feeds.items() if cfg.enabled
        ]
        summary_paths = PathManager(
            base_data_dir=settings.data_dir, base_url=settings.base_url
        )
        for fid in enabled_feed_ids:
            logger.info(
                "Feed RSS available at %s",
                summary_paths.feed_url(fid),
                extra={"feed_id": fid, "rss_url": summary_paths.feed_url(fid)},
            )
        if not settings.single_server_mode:
            logger.info(
                "Admin API docs available at http://%s:%d/docs",
                settings.server_host,
                settings.admin_server_port,
            )

        # Phase 2: apply every feed and start the scheduler in the background,
        # and take hand edits of the config file from now on.
        reconcile_task = asyncio.create_task(
            _apply_boot_and_start_scheduler(config_applier, scheduler)
        )
        watch_task = asyncio.create_task(config_applier.watch(CONFIG_WATCH_INTERVAL))

        def stop_if_watch_failed(task: asyncio.Task[None]) -> None:
            # A watch that fails stops the process rather than leaving hand
            # edits silently ignored.
            if task.cancelled() or task.exception() is None:
                return
            logger.error("Config file watch failed.", exc_info=task.exception())
            for server in servers:
                server.should_exit = True

        watch_task.add_done_callback(stop_if_watch_failed)

        # Index every transcript now; the first search waits for this sync
        # only, and runs one itself if this one failed.
        transcript_index.request_sync(None)

        # Convert media that runs handed over, beside syncs.
        conversion_task = asyncio.create_task(
            conversion_queue.run(data_coordinator.regenerate_rss)
        )

        # Transcribe queued episodes in the background, beside syncs.
        transcription_task = asyncio.create_task(transcription_queue.run())

        # Edit transcribed episodes in the background, while an editor is set.
        editor_task = asyncio.create_task(editor_queue.run())

        # Write each processed episode's chapters in the background.
        chapters_task = asyncio.create_task(chapters_queue.run())

        # Will gracefully shutdown on SIGINT/SIGTERM
        await asyncio.gather(*(s.serve() for s in servers))
    except Exception as e:
        logger.error("Unexpected error during execution.", exc_info=e)
        await graceful_shutdown(
            scheduler,
            run_manager,
            db_core,
            reconcile_task,
            watch_task,
            transcript_index,
            clip_library,
            conversion_task,
            transcription_task,
            editor_task,
            chapters_task,
        )
