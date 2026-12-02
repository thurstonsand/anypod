"""Tests for the background transcription queue, up to the models it cannot load here."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
import shutil
import subprocess
from unittest.mock import AsyncMock, MagicMock, patch

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.downloads import seed_download
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import DownloadStatus, EventType, Feed, SourceType
from anypod.path_manager import PathManager
from anypod.rss import RSSFeedGenerator
from anypod.transcription.queue import TranscriptionQueue

FEED = "talk"


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with one feed and one downloaded episode."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/talk",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
        )
    )
    await seed_download(
        DownloadDatabase(core),
        make_download(
            "ep",
            DownloadStatus.DOWNLOADED,
            "Ep",
            datetime(2026, 11, 1, tzinfo=UTC),
            FEED,
        ),
    )
    yield core
    await core.close()


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Paths under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


def _queue(
    core: SqlalchemyCore, paths: PathManager, transcribe: bool
) -> TranscriptionQueue:
    config = FeedConfig.model_validate(
        {
            "url": "https://example.com/talk",
            "schedule": "0 * * * *",
            "transcribe": transcribe,
        }
    )
    return TranscriptionQueue(
        DownloadDatabase(core),
        FeedDatabase(core),
        config_store_with_feeds({FEED: config}),
        paths,
        MagicMock(spec=RSSFeedGenerator),
        threads=1,
        poll_interval=timedelta(milliseconds=20),
        model_retry=timedelta(seconds=1),
    )


async def _run_until(
    queue: TranscriptionQueue, done: Callable[[], Awaitable[bool]]
) -> None:
    """Run the queue in the background until ``done``, then stop it."""
    task = asyncio.create_task(queue.run())
    try:
        async with asyncio.timeout(60):
            while not await done():
                await asyncio.sleep(0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _failures(core: SqlalchemyCore) -> list[str]:
    events, _ = await EventDatabase(core).list_events(
        feed_id=FEED,
        download_id="ep",
        run_id=None,
        query=None,
        types=[EventType.TRANSCRIPT_FAILED],
        since=None,
        until=None,
        limit=10,
    )
    return [event.summary for event in events]


@pytest.mark.asyncio
async def test_the_queue_drops_episodes_of_a_feed_that_no_longer_transcribes(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An episode queued before its feed turned transcribe off is not transcribed."""
    download_db = DownloadDatabase(core)
    await download_db.queue_untranscribed(FEED)
    queue = _queue(core, paths, transcribe=False)

    async def emptied() -> bool:
        return await download_db.count_queued_transcriptions() == 0

    await _run_until(queue, emptied)

    assert await _failures(core) == []
    assert not paths.models_dir.exists()


@pytest.mark.asyncio
async def test_an_episode_whose_media_is_gone_fails_and_leaves_the_queue(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A missing media file is a failure that says so, not a retry loop."""
    download_db = DownloadDatabase(core)
    await download_db.queue_untranscribed(FEED)
    queue = _queue(core, paths, transcribe=True)

    async def failed() -> bool:
        return bool(await _failures(core))

    with patch("anypod.transcription.queue.ensure_models", new=AsyncMock()):
        await _run_until(queue, failed)

    assert await _failures(core) == [
        "Transcription failed: the media file is not on disk."
    ]
    assert await download_db.next_transcription() is None


def _not_media(path: Path) -> None:
    path.write_bytes(b"not media at all")


def _silent_video(path: Path) -> None:
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=c=black:s=16x16:d=1",
            "-c:v",
            "mpeg4",
            str(path),
        ],
        check=True,
    )


@pytest.mark.asyncio
@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")
@pytest.mark.parametrize(
    ("write_media", "summary"),
    [
        (_silent_video, "Transcription failed: the media file has no audio stream."),
        (
            _not_media,
            "Transcription failed: ffmpeg could not decode the media: ",
        ),
    ],
    ids=["no audio stream", "not media"],
)
async def test_a_worker_that_cannot_decode_the_media_reports_why(
    core: SqlalchemyCore,
    paths: PathManager,
    write_media: Callable[[Path], None],
    summary: str,
) -> None:
    """The worker process's reason reaches the event, and its scratch space is emptied."""
    download_db = DownloadDatabase(core)
    media = await paths.media_file_path(FEED, "ep", "mp4")
    media.parent.mkdir(parents=True)
    write_media(media)
    await download_db.queue_untranscribed(FEED)
    queue = _queue(core, paths, transcribe=True)

    async def failed() -> bool:
        return bool(await _failures(core))

    with patch("anypod.transcription.queue.ensure_models", new=AsyncMock()):
        await _run_until(queue, failed)

    [failure] = await _failures(core)
    assert failure.startswith(summary)
    assert await download_db.next_transcription() is None
    assert list(paths.transcription_tmp_dir.iterdir()) == []
    assert not paths.raw_transcript_path(FEED, "ep").exists()
