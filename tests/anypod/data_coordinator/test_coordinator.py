# pyright: reportPrivateUsage=false

"""Tests for DataCoordinator runs over a real database, with yt-dlp work faked."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from helpers.alembic import run_migrations
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import DataCoordinator, RunTracker
from anypod.data_coordinator.downloader import Downloader
from anypod.data_coordinator.enqueuer import Enqueuer
from anypod.data_coordinator.pruner import Pruner
from anypod.db import DownloadDatabase, FeedDatabase, RunDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    Run,
    RunKind,
    RunStatus,
    RunTrigger,
    SourceType,
)
from anypod.rss import RSSFeedGenerator

FEED_ID = "the-vergecast"
NOW = datetime(2026, 11, 20, tzinfo=UTC)


def _download(download_id: str, status: DownloadStatus) -> Download:
    return Download(
        feed_id=FEED_ID,
        id=download_id,
        source_url=f"https://example.com/{download_id}",
        title=download_id,
        published=NOW,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=1,
        status=status,
    )


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database holding one feed."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/vergecast",
            last_successful_sync=NOW,
        )
    )
    yield core
    await core.close()


@pytest.mark.asyncio
async def test_download_phase_skips_a_download_removed_after_the_list_was_read(
    core: SqlalchemyCore,
) -> None:
    """A download no longer QUEUED when its turn comes is not downloaded."""
    download_db, run_db = DownloadDatabase(core), RunDatabase(core)
    await download_db.upsert_download(_download("kept", DownloadStatus.QUEUED))
    await download_db.upsert_download(_download("removed", DownloadStatus.QUEUED))
    downloader = MagicMock(spec=Downloader)
    downloader.get_ready_downloads = AsyncMock(
        return_value=[
            _download("removed", DownloadStatus.QUEUED),
            _download("kept", DownloadStatus.QUEUED),
        ]
    )
    downloader.download_one = AsyncMock()
    pruner = MagicMock(spec=Pruner)
    pruner.prune_feed_downloads = AsyncMock(return_value=(0, 0))
    coordinator = DataCoordinator(
        MagicMock(spec=Enqueuer),
        downloader,
        pruner,
        MagicMock(spec=RSSFeedGenerator),
        download_db,
        FeedDatabase(core),
    )
    await download_db.skip_download(FEED_ID, "removed")
    await run_db.create_run(
        Run(
            id="run_1",
            feed_id=FEED_ID,
            kind=RunKind.RETRY,
            trigger=RunTrigger.API,
            status=RunStatus.QUEUED,
            queued_at=NOW,
        )
    )
    tracker = RunTracker(run_db, await run_db.start_run("run_1"))

    await coordinator.retry(
        FEED_ID,
        FeedConfig.model_validate(
            {"url": "https://example.com/vergecast", "schedule": "0 * * * *"}
        ),
        tracker,
        download_ids=None,
    )

    assert [call.args[0].id for call in downloader.download_one.await_args_list] == [
        "kept"
    ]
    assert tracker.run.downloaded_count == 1
    assert (await download_db.get_download_by_id(FEED_ID, "removed")).status == (
        DownloadStatus.SKIPPED
    )
