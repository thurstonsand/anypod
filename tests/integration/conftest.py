"""Shared fixtures for integration tests."""

from asyncio import Semaphore
from collections.abc import AsyncGenerator, Iterator
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.sources import no_podcast_source
from helpers.test_client import ClientProtocol, create_test_client
from helpers.transcription import idle_transcription_queue
import pytest
import pytest_asyncio

from anypod.clips import ClipLibrary, ClipPages
from anypod.config import ConfigStore, FeedConfig
from anypod.config_applier import ConfigApplier
from anypod.data_coordinator import DataCoordinator
from anypod.data_coordinator.downloader import Downloader
from anypod.data_coordinator.enqueuer import Enqueuer
from anypod.data_coordinator.pruner import Pruner
from anypod.db import (
    AppStateDatabase,
    CallDatabase,
    ClipDatabase,
    ConfigRevisionDatabase,
    EventDatabase,
    LayerDatabase,
    RunDatabase,
)
from anypod.db.download_db import DownloadDatabase
from anypod.db.feed_db import FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.image_downloader import ImageDownloader
from anypod.manual_submission_service import ManualSubmissionService
from anypod.media_processor import MediaProcessor
from anypod.operations import Operations
from anypod.path_manager import PathManager
from anypod.rss.rss_feed import RSSFeedGenerator
from anypod.run_manager import RunManager
from anypod.schedule import FeedScheduler
from anypod.server.app import create_admin_app, create_app
from anypod.sources import SourceSelector
from anypod.state_reconciler import StateReconciler
from anypod.transcripts import TranscriptIndex, TranscriptStore
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper
from anypod.ytdlp_wrapper.handlers import HandlerSelector


@pytest.fixture
def cookies_path() -> Path | None:
    """Provide cookies.txt path if it exists, otherwise None.

    Integration tests can use this fixture to conditionally authenticate
    with YouTube to avoid rate limiting during testing.

    Returns:
        Path to cookies.txt file if it exists, None otherwise.
    """
    cookies_file = Path(__file__).parent / "cookies.txt"
    return cookies_file if cookies_file.exists() else None


@pytest.fixture
def temp_db_path(tmp_path: Path) -> Path:
    """Provide a temporary database file path.

    Returns:
        Temporary database file path that auto-cleans up after test.
    """
    return tmp_path / "test.db"


@pytest.fixture
def path_manager(tmp_path: Path) -> PathManager:
    """Provide a PathManager instance with temporary data directory.

    Returns:
        PathManager configured with temporary directories for testing.
    """
    return PathManager(
        base_data_dir=tmp_path,
        base_url="http://localhost",
    )


@pytest.fixture
def file_manager(path_manager: PathManager) -> FileManager:
    """Provide a FileManager instance with shared data directory.

    Returns:
        FileManager instance configured with test path manager.
    """
    return FileManager(path_manager)


@pytest_asyncio.fixture
async def db_core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provide a temporary database directory.

    Returns:
        Temporary database directory that auto-cleans up after test.
    """
    db_path = tmp_path / "anypod.db"

    # Run Alembic migrations to set up the database schema
    run_migrations(db_path)

    # Create SqlalchemyCore instance
    db_core = SqlalchemyCore(db_dir=tmp_path)
    yield db_core
    await db_core.close()


@pytest.fixture
def feed_db(db_core: SqlalchemyCore) -> FeedDatabase:
    """Provide a FeedDatabase instance with temporary database.

    Returns:
        FeedDatabase instance that gets properly closed after test.
    """
    return FeedDatabase(db_core)


@pytest.fixture
def download_db(db_core: SqlalchemyCore) -> DownloadDatabase:
    """Provide a DownloadDatabase instance with temporary database.

    Returns:
        DownloadDatabase instance that gets properly closed after test.
    """
    return DownloadDatabase(db_core)


@pytest.fixture
def run_db(db_core: SqlalchemyCore) -> RunDatabase:
    """Provide a RunDatabase instance with temporary database.

    Returns:
        RunDatabase instance backed by the test database.
    """
    return RunDatabase(db_core)


@pytest.fixture
def call_db(db_core: SqlalchemyCore) -> CallDatabase:
    """Provide a CallDatabase instance with temporary database.

    Returns:
        CallDatabase instance backed by the test database.
    """
    return CallDatabase(db_core)


@pytest.fixture
def feed_configs() -> dict[str, FeedConfig]:
    """Provide mutable feed configuration mapping for app state."""
    return {}


@pytest.fixture
def ffmpeg() -> FFmpeg:
    """Provide an FFmpeg instance for integration tests."""
    return FFmpeg()


@pytest.fixture
def ffprobe() -> FFProbe:
    """Provide an FFProbe instance for integration tests."""
    return FFProbe()


@pytest.fixture
def handler_selector(ffprobe: FFProbe) -> HandlerSelector:
    """Provide a HandlerSelector instance with shared FFProbe.

    Returns:
        HandlerSelector instance configured with test FFProbe.
    """
    return HandlerSelector(ffprobe)


@pytest.fixture
def ytdlp_wrapper(
    path_manager: PathManager,
    db_core: SqlalchemyCore,
    handler_selector: HandlerSelector,
    ffmpeg: FFmpeg,
    ffprobe: FFProbe,
) -> YtdlpWrapper:
    """Provide a YtdlpWrapper instance with shared directories.

    Returns:
        YtdlpWrapper instance configured with test path manager.
    """
    app_state_db = AppStateDatabase(db_core)
    return YtdlpWrapper(
        path_manager,
        None,
        app_state_db=app_state_db,
        yt_channel="stable",
        yt_update_freq=timedelta(hours=12),
        ffmpeg=ffmpeg,
        ffprobe=ffprobe,
        handler_selector=handler_selector,
    )


@pytest.fixture
def sources(ytdlp_wrapper: YtdlpWrapper, cookies_path: Path | None) -> SourceSelector:
    """Provide the source selector over the shared wrapper and cookies file."""
    return SourceSelector(YtdlpSource(ytdlp_wrapper, cookies_path), no_podcast_source())


@pytest.fixture
def image_downloader(
    path_manager: PathManager,
    sources: SourceSelector,
    ffprobe: FFProbe,
    ffmpeg: FFmpeg,
) -> ImageDownloader:
    """Provide an ImageDownloader instance with shared components.

    Returns:
        ImageDownloader instance configured with test path manager and sources.
    """
    return ImageDownloader(path_manager, sources, ffprobe=ffprobe, ffmpeg=ffmpeg)


@pytest.fixture
def test_images() -> dict[str, Path]:
    """Provide paths to test image files.

    Returns:
        Dictionary mapping image format names to their file paths.
    """
    test_dir = Path(__file__).parent.parent / "helpers"
    return {
        "jpg": test_dir / "image.jpg",
        "png": test_dir / "image.png",
    }


@pytest.fixture
def enqueuer(
    db_core: SqlalchemyCore,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    sources: SourceSelector,
) -> Enqueuer:
    """Provide an Enqueuer instance for the tests.

    Returns:
        Enqueuer instance configured with test databases and sources.
    """
    return Enqueuer(feed_db, download_db, EventDatabase(db_core), sources)


@pytest.fixture
def downloader(
    download_db: DownloadDatabase,
    file_manager: FileManager,
    sources: SourceSelector,
    ffmpeg: FFmpeg,
    ffprobe: FFProbe,
    path_manager: PathManager,
    tmp_path: Path,
) -> Downloader:
    """Provide a Downloader instance for the tests.

    Returns:
        Downloader instance configured with test components.
    """
    media_processor = MediaProcessor(
        ffmpeg=ffmpeg,
        ffprobe=ffprobe,
        custom_script_path=tmp_path / "post_process.sh",
    )
    return Downloader(
        download_db=download_db,
        file_manager=file_manager,
        sources=sources,
        ffprobe=ffprobe,
        ffmpeg=ffmpeg,
        media_processor=media_processor,
    )


@pytest.fixture
def pruner(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
) -> Pruner:
    """Provide a Pruner instance for the tests.

    Returns:
        Pruner instance configured with test databases and file manager.
    """
    return Pruner(feed_db, download_db, file_manager)


@pytest.fixture
def rss_generator(
    download_db: DownloadDatabase,
    config_store: ConfigStore,
    path_manager: PathManager,
) -> RSSFeedGenerator:
    """Provide an RSSFeedGenerator instance for the tests.

    Returns:
        RSSFeedGenerator instance configured with test components.
    """
    return RSSFeedGenerator(download_db, config_store, path_manager)


@pytest.fixture
def data_coordinator(
    enqueuer: Enqueuer,
    downloader: Downloader,
    pruner: Pruner,
    rss_generator: RSSFeedGenerator,
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
) -> DataCoordinator:
    """Provide a DataCoordinator instance for server fixtures."""
    return DataCoordinator(
        enqueuer=enqueuer,
        downloader=downloader,
        pruner=pruner,
        rss_generator=rss_generator,
        download_db=download_db,
        feed_db=feed_db,
        transcript_index=MagicMock(spec=TranscriptIndex),
    )


@pytest.fixture
def config_store(feed_configs: dict[str, FeedConfig]) -> ConfigStore:
    """Provide a ConfigStore serving the shared feed config mapping."""
    return config_store_with_feeds(feed_configs)


@pytest.fixture
def feed_lock() -> Semaphore:
    """Provide the feed lock shared by the RunManager and the scheduler."""
    return Semaphore(1)


@pytest_asyncio.fixture
async def run_manager(
    db_core: SqlalchemyCore,
    run_db: RunDatabase,
    data_coordinator: DataCoordinator,
    config_store: ConfigStore,
    feed_lock: Semaphore,
) -> AsyncGenerator[RunManager]:
    """Provide a RunManager reading the shared config store.

    Interrupts any run still unfinished when the test ends.
    """
    run_manager = RunManager(
        run_db, EventDatabase(db_core), data_coordinator, config_store, feed_lock
    )
    yield run_manager
    await run_manager.shutdown()


@pytest.fixture
def feed_scheduler(
    config_store: ConfigStore,
    run_manager: RunManager,
    feed_lock: Semaphore,
) -> FeedScheduler:
    """Provide a FeedScheduler that is not started, sharing the run manager's lock."""
    return FeedScheduler(config_store, run_manager, feed_lock)


@pytest.fixture
def config_applier(
    config_store: ConfigStore,
    db_core: SqlalchemyCore,
    run_manager: RunManager,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
    image_downloader: ImageDownloader,
    sources: SourceSelector,
    downloader: Downloader,
    feed_scheduler: FeedScheduler,
    data_coordinator: DataCoordinator,
) -> ConfigApplier:
    """Provide a ConfigApplier that reconciles feeds with real dependencies."""
    state_reconciler = StateReconciler(
        file_manager,
        image_downloader,
        feed_db,
        download_db,
        sources,
        downloader,
        config_store,
    )
    return ConfigApplier(
        config_store,
        ConfigRevisionDatabase(db_core),
        run_manager,
        run_db,
        feed_db,
        EventDatabase(db_core),
        file_manager,
        state_reconciler,
        feed_scheduler,
        data_coordinator,
    )


@pytest.fixture
def manual_submission_service(
    ytdlp_wrapper: YtdlpWrapper, cookies_path: Path | None
) -> ManualSubmissionService:
    """Provide ManualSubmissionService over the shared wrapper and cookies file."""
    return ManualSubmissionService(YtdlpSource(ytdlp_wrapper, cookies_path))


@pytest.fixture
def clip_library(
    db_core: SqlalchemyCore,
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    path_manager: PathManager,
    ffmpeg: FFmpeg,
    ffprobe: FFProbe,
) -> ClipLibrary:
    """Provide the clip library backed by real dependencies."""
    return ClipLibrary(
        ClipDatabase(db_core),
        download_db,
        feed_db,
        TranscriptStore(path_manager, LayerDatabase(db_core)),
        path_manager,
        ffmpeg,
        ffprobe,
    )


@pytest.fixture
def operations(
    config_store: ConfigStore,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    run_db: RunDatabase,
    call_db: CallDatabase,
    file_manager: FileManager,
    path_manager: PathManager,
    data_coordinator: DataCoordinator,
    run_manager: RunManager,
    feed_scheduler: FeedScheduler,
    config_applier: ConfigApplier,
    db_core: SqlalchemyCore,
    manual_submission_service: ManualSubmissionService,
    ytdlp_wrapper: YtdlpWrapper,
    sources: SourceSelector,
    clip_library: ClipLibrary,
    ffprobe: FFProbe,
    cookies_path: Path | None,
) -> Operations:
    """Provide admin operation services backed by real dependencies."""
    return Operations.create(
        config_store=config_store,
        feed_db=feed_db,
        download_db=download_db,
        run_db=run_db,
        call_db=call_db,
        revision_db=ConfigRevisionDatabase(db_core),
        event_db=EventDatabase(db_core),
        file_manager=file_manager,
        path_manager=path_manager,
        data_coordinator=data_coordinator,
        run_manager=run_manager,
        scheduler=feed_scheduler,
        config_applier=config_applier,
        manual_submission_service=manual_submission_service,
        ytdlp_wrapper=ytdlp_wrapper,
        sources=sources,
        transcript_store=TranscriptStore(path_manager, LayerDatabase(db_core)),
        transcript_index=TranscriptIndex(
            path_manager.transcript_index_path,
            TranscriptStore(path_manager, LayerDatabase(db_core)),
            download_db,
        ),
        layer_db=LayerDatabase(db_core),
        clip_db=ClipDatabase(db_core),
        clip_library=clip_library,
        ffprobe=ffprobe,
        transcription_queue=idle_transcription_queue(
            download_db, LayerDatabase(db_core), path_manager
        ),
        cookies_path=cookies_path,
    )


@pytest.fixture
def test_app(
    file_manager: FileManager,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    operations: Operations,
    clip_library: ClipLibrary,
    db_core: SqlalchemyCore,
    path_manager: PathManager,
) -> Iterator[ClientProtocol]:
    """Create a FastAPI test client with real dependencies.

    Returns:
        TestClient configured with real FileManager and RSSFeedGenerator.
    """
    app = create_app(
        file_manager=file_manager,
        feed_database=feed_db,
        download_database=download_db,
        operations=operations,
        clip_pages=ClipPages(
            ClipDatabase(db_core),
            download_db,
            feed_db,
            TranscriptStore(path_manager, LayerDatabase(db_core)),
            clip_library,
            path_manager,
        ),
        transcript_store=TranscriptStore(path_manager, LayerDatabase(db_core)),
    )
    client = create_test_client(app)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture
def admin_test_app(
    file_manager: FileManager,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    operations: Operations,
) -> Iterator[ClientProtocol]:
    """Create a FastAPI admin test client with real dependencies.

    The client is entered, so one event loop serves every request of a test
    and a run keeps going after the request that started it returns. Closing
    the client interrupts any run still unfinished.

    Returns:
        TestClient configured with real FileManager and RSSFeedGenerator for admin APIs.
    """
    app = create_admin_app(
        file_manager=file_manager,
        feed_database=feed_db,
        download_database=download_db,
        operations=operations,
    )
    with TestClient(app) as client:
        yield cast(ClientProtocol, client)
