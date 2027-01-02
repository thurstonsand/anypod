"""The admin app over a real database and run manager, shared by the REST and MCP tests.

Only the work runs do on the network is faked: the DataCoordinator, the URL
metadata fetch, the scheduler and yt-dlp's version; and ffmpeg and ffprobe,
which clips use.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from fastapi import FastAPI
from helpers.admin_seed import (
    CURSOR,
    DISABLED,
    MANUAL,
    RETIRED,
    SCHEDULED,
    SEEDED_DOWNLOADS,
    seeded_feed_configs,
)
from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.conversion import conversion_queue
from helpers.downloads import seed_download
from helpers.transcription import idle_transcription_queue
import httpx
import pytest
import pytest_asyncio

from anypod.clips import ClipLibrary
from anypod.config import ConfigStore, FeedConfig
from anypod.config_applier import ConfigApplier
from anypod.data_coordinator import DataCoordinator, Downloader
from anypod.db import (
    CallDatabase,
    ClipDatabase,
    ConfigRevisionDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    RunDatabase,
)
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Feed, SourceType
from anypod.ffmpeg import BurnedCaptions, ClipPicture, FFmpeg
from anypod.ffprobe import FFProbe, MediaStreamInfo
from anypod.file_manager import FileManager
from anypod.manual_submission_service import ManualSubmissionService
from anypod.operations import Operations
from anypod.path_manager import PathManager
from anypod.run_manager import RunManager
from anypod.schedule import FeedScheduler
from anypod.server.app import create_admin_app
from anypod.sources import SourceSelector
from anypod.transcripts import TranscriptIndex, TranscriptStore
from anypod.ytdlp_wrapper import YtdlpWrapper


@pytest.fixture
def feed_configs() -> dict[str, FeedConfig]:
    """The feeds in the config: scheduled, manual and disabled."""
    return seeded_feed_configs()


@pytest.fixture
def config_store(feed_configs: dict[str, FeedConfig]) -> ConfigStore:
    """The configuration the runs and operations read, with no editor set."""
    return config_store_with_feeds(feed_configs)


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A freshly migrated database holding four feeds and a few downloads.

    The retired feed is in the database but not in the config.
    """
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    feed_db, download_db = FeedDatabase(core), DownloadDatabase(core)
    for feed_id, source_type in [
        (SCHEDULED, SourceType.PLAYLIST),
        (MANUAL, SourceType.MANUAL),
        (DISABLED, SourceType.CHANNEL),
        (RETIRED, SourceType.CHANNEL),
    ]:
        await feed_db.upsert_feed(
            Feed(
                id=feed_id,
                is_enabled=feed_id != DISABLED,
                source_type=source_type,
                source_url=f"https://example.com/{feed_id}",
                last_successful_sync=CURSOR,
            )
        )
    for download in SEEDED_DOWNLOADS:
        await seed_download(download_db, download.model_copy())
    yield core
    await core.close()


@pytest.fixture
def coordinator() -> MagicMock:
    """A DataCoordinator whose runs finish at once unless a test supplies the work."""
    return MagicMock(spec=DataCoordinator)


@pytest.fixture
def submissions() -> MagicMock:
    """Fetches the metadata of URLs added to feeds."""
    return MagicMock(spec=ManualSubmissionService)


@pytest.fixture
def path_manager(tmp_path: Path) -> PathManager:
    """Builds file paths and URLs under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


@pytest_asyncio.fixture
async def run_manager(
    core: SqlalchemyCore, coordinator: MagicMock, config_store: ConfigStore
) -> AsyncGenerator[RunManager]:
    """Executes runs over the test database, one at a time."""
    manager = RunManager(
        RunDatabase(core),
        EventDatabase(core),
        coordinator,
        config_store,
        asyncio.Semaphore(1),
    )
    yield manager
    await manager.shutdown()


async def _write_clip(
    source: Path,
    output: Path,
    start: float,
    duration: float,
    picture: ClipPicture | None,
    captions: BurnedCaptions | None,
    on_progress: Callable[[float], None],
) -> None:
    """Write a stand-in clip file, as ffmpeg would, ending with its caption script."""
    on_progress(duration)
    script = "" if captions is None else captions.script.read_text()
    output.write_bytes(f"{source.name} {start} {duration} {picture}\n{script}".encode())


async def _write_frame(source: Path, output: Path, at: float) -> None:
    """Write a stand-in thumbnail, as ffmpeg would."""
    output.write_bytes(b"jpg")


@pytest.fixture
def ffmpeg() -> MagicMock:
    """Cuts clips at once into stand-in files; a test may make a cut wait or fail."""
    fake = MagicMock(spec=FFmpeg)
    fake.cut_clip = AsyncMock(side_effect=_write_clip)
    fake.extract_frame = AsyncMock(side_effect=_write_frame)
    return fake


@pytest.fixture
def ffprobe() -> MagicMock:
    """Reports every episode's media as having a picture, unless a test says otherwise."""
    fake = MagicMock(spec=FFProbe)
    fake.probe_media_streams = AsyncMock(
        return_value=MediaStreamInfo(
            video_codec="h264",
            video_codec_tag="avc1",
            display_size=(1280, 720),
            audio_codec="aac",
            has_attached_pic=False,
        )
    )
    return fake


@pytest_asyncio.fixture
async def clip_library(
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
    ffprobe: MagicMock,
) -> AsyncGenerator[ClipLibrary]:
    """Renders clips, stopping every render at teardown."""
    library = ClipLibrary(
        ClipDatabase(core),
        DownloadDatabase(core),
        FeedDatabase(core),
        TranscriptStore(path_manager, LayerDatabase(core)),
        path_manager,
        ffmpeg,
        ffprobe,
    )
    yield library
    await library.shutdown()


@pytest_asyncio.fixture
async def transcript_index(
    core: SqlalchemyCore, path_manager: PathManager
) -> AsyncGenerator[TranscriptIndex]:
    """The search index the admin app searches, stopped after the test."""
    index = TranscriptIndex(
        path_manager.transcript_index_path,
        TranscriptStore(path_manager, LayerDatabase(core)),
        DownloadDatabase(core),
        LayerDatabase(core),
    )
    yield index
    await index.shutdown()


@pytest.fixture
def admin_app(
    core: SqlalchemyCore,
    clip_library: ClipLibrary,
    ffprobe: MagicMock,
    coordinator: MagicMock,
    submissions: MagicMock,
    path_manager: PathManager,
    run_manager: RunManager,
    config_store: ConfigStore,
    transcript_index: TranscriptIndex,
) -> FastAPI:
    """The admin app, serving the admin API and the MCP server."""
    scheduler = MagicMock(spec=FeedScheduler)
    scheduler.next_run_at.return_value = None
    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.yt_dlp_version = AsyncMock(return_value="2026.11.01")
    sources = MagicMock(spec=SourceSelector)
    sources.is_podcast_feed = AsyncMock(return_value=False)
    feed_db, download_db = FeedDatabase(core), DownloadDatabase(core)
    file_manager = FileManager(path_manager)
    transcript_store = TranscriptStore(path_manager, LayerDatabase(core))
    return create_admin_app(
        feed_database=feed_db,
        operations=Operations.create(
            config_store=config_store,
            feed_db=feed_db,
            download_db=download_db,
            run_db=RunDatabase(core),
            call_db=CallDatabase(core),
            revision_db=ConfigRevisionDatabase(core),
            event_db=EventDatabase(core),
            file_manager=file_manager,
            path_manager=path_manager,
            data_coordinator=coordinator,
            run_manager=run_manager,
            scheduler=scheduler,
            config_applier=MagicMock(spec=ConfigApplier),
            manual_submission_service=submissions,
            ytdlp_wrapper=ytdlp_wrapper,
            sources=sources,
            transcript_store=transcript_store,
            transcript_index=transcript_index,
            layer_db=LayerDatabase(core),
            clip_db=ClipDatabase(core),
            clip_library=clip_library,
            ffprobe=ffprobe,
            conversion_queue=conversion_queue(core, MagicMock(spec=Downloader)),
            transcription_queue=idle_transcription_queue(
                download_db,
                LayerDatabase(core),
                path_manager,
            ),
            cookies_path=None,
        ),
    )


@pytest_asyncio.fixture
async def client(admin_app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the admin API, running in the test's event loop."""
    transport = httpx.ASGITransport(app=admin_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://anypod.test/admin"
    ) as http:
        yield http
