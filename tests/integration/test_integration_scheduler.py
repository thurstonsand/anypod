# pyright: reportPrivateUsage=false

"""Integration tests for FeedScheduler with real APScheduler.

Tests focus on scheduler functionality with real APScheduler backend,
verifying job scheduling, execution, lifecycle management, and integration
with the RunManager for actual feed sync runs.
"""

import asyncio
from asyncio import Semaphore
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
import time
from unittest.mock import AsyncMock, MagicMock

from helpers.config_store import config_store_with_feeds
import pytest

from anypod.config import ConfigStore, FeedConfig
from anypod.data_coordinator import DataCoordinator, Downloader, Enqueuer, Pruner
from anypod.db import DownloadDatabase, FeedDatabase, RunDatabase
from anypod.db.types import (
    DownloadStatus,
    Feed,
    Run,
    RunKind,
    RunStatus,
    RunTrigger,
    SourceType,
)
from anypod.file_manager import FileManager
from anypod.rss import RSSFeedGenerator
from anypod.run_manager import RunManager
from anypod.schedule import FeedScheduler
from anypod.transcripts import TranscriptIndex

# Test constants
CRON_EVERY_SECOND = "* * * * * *"  # Every second for fast testing
CRON_EVERY_2_SECONDS = "* * * * * */2"  # Every 2 seconds for fast testing
CRON_DAILY = "@midnight"  # Daily at midnight
BIG_BUCK_BUNNY_VIDEO_ID = "aqz-KE-bpKQ"
BIG_BUCK_BUNNY_SHORT_URL = f"https://youtu.be/{BIG_BUCK_BUNNY_VIDEO_ID}"
YT_DLP_MINIMAL_ARGS_STR = "--format worst*[ext=mp4]/worst[ext=mp4]/best[ext=mp4]"

# Test configuration constants
BASE_URL = "http://localhost"
EXAMPLE_URL = "https://example.com/test"
FEED_TITLE_PREFIX = "Test Feed"
MOCK_START_TIME = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

# Test timing constants
MAX_WAIT_TIME = 10
CHECK_INTERVAL = 0.5
SHORT_WAIT = 2
STARTUP_WAIT = 1.5
SHUTDOWN_WAIT = 0.1
DOWNLOAD_MAX_WAIT = 30
DOWNLOAD_CHECK_INTERVAL = 1
FAST_SHUTDOWN_THRESHOLD = 1.0


async def wait_for_condition(
    condition: Callable[[], bool | Awaitable[bool]],
    max_wait_time: float = MAX_WAIT_TIME,
    check_interval: float = CHECK_INTERVAL,
    timeout_message: str = "Condition not met within timeout",
) -> None:
    """Wait for a condition to become true, checking periodically.

    Args:
        condition: Function that returns True when condition is met.
                  Can be sync or async.
        max_wait_time: Maximum time to wait in seconds.
        check_interval: Time between checks in seconds.
        timeout_message: Message to include in timeout assertion.

    Raises:
        AssertionError: If condition is not met within max_wait_time.
    """
    elapsed = 0.0

    while elapsed < max_wait_time:
        result = condition()
        # Handle both sync and async conditions
        if asyncio.iscoroutine(result):
            result = await result

        if result:
            return

        await asyncio.sleep(check_interval)
        elapsed += check_interval

    # Condition not met within timeout
    raise AssertionError(f"{timeout_message} (waited {elapsed:.1f}s)")


@pytest.fixture
def data_coordinator(
    enqueuer: Enqueuer,
    downloader: Downloader,
    pruner: Pruner,
    rss_generator: RSSFeedGenerator,
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    cookies_path: Path | None,
) -> DataCoordinator:
    """Provides a DataCoordinator instance combining all services."""
    return DataCoordinator(
        enqueuer,
        downloader,
        pruner,
        rss_generator,
        download_db,
        feed_db,
        MagicMock(spec=TranscriptIndex),
        cookies_path,
    )


def make_sync_run(run_id: str, feed_id: str, status: RunStatus) -> Run:
    """Build a scheduled sync run's row in the given status."""
    return Run(
        id=run_id,
        feed_id=feed_id,
        kind=RunKind.SYNC,
        trigger=RunTrigger.SCHEDULE,
        status=status,
        queued_at=MOCK_START_TIME,
    )


@pytest.fixture
def mock_run_manager() -> MagicMock:
    """Provides a mock RunManager whose sync runs succeed at once."""
    run_feed_ids: dict[str, str] = {}

    async def start_sync(
        feed_id: str, trigger: RunTrigger, since: datetime | None
    ) -> Run:
        run_id = f"run_{len(run_feed_ids)}"
        run_feed_ids[run_id] = feed_id
        return make_sync_run(run_id, feed_id, RunStatus.QUEUED)

    async def wait(run_id: str, timeout: float | None) -> Run:
        return make_sync_run(run_id, run_feed_ids[run_id], RunStatus.SUCCEEDED)

    mock = MagicMock(spec=RunManager)
    mock.start_sync = AsyncMock(side_effect=start_sync)
    mock.wait = AsyncMock(side_effect=wait)
    return mock


def create_scheduler(
    run_manager: MagicMock, feed_configs: dict[str, FeedConfig]
) -> FeedScheduler:
    """Create a FeedScheduler over a mock RunManager with every feed scheduled."""
    scheduler = FeedScheduler(
        config_store=config_store_with_feeds(feed_configs),
        run_manager=run_manager,
        feed_semaphore=Semaphore(1),
    )
    for feed_id in feed_configs:
        scheduler.schedule_feed(feed_id, first_run=None)
    return scheduler


async def create_test_feed(
    feed_db: FeedDatabase,
    feed_id: str,
    source_url: str,
    source_type: SourceType,
    resolved_url: str | None = None,
) -> Feed:
    """Create a test feed in the database."""
    feed = Feed(
        id=feed_id,
        is_enabled=True,
        source_type=source_type,
        source_url=source_url,
        resolved_url=resolved_url,
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
        title=f"Test Feed {feed_id}",
    )
    await feed_db.upsert_feed(feed)
    return feed


def create_feed_config(
    url: str = BIG_BUCK_BUNNY_SHORT_URL,
    schedule: str = CRON_EVERY_SECOND,
    yt_args: str = YT_DLP_MINIMAL_ARGS_STR,
) -> FeedConfig:
    """Create a FeedConfig instance for testing."""
    return FeedConfig(
        url=url,
        yt_args=yt_args,  # type: ignore
        schedule=schedule,
        keep_last=None,
        since=None,
        max_errors=3,
    )


# --- Integration Tests ---


@pytest.mark.asyncio
async def test_scheduler_lifecycle_basic(
    mock_run_manager: MagicMock,
):
    """Test basic scheduler lifecycle: create, start, stop."""
    feed_configs = {
        "test_feed": create_feed_config(schedule="0 0 * * *")  # Daily schedule
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    # Verify initial state
    assert scheduler.running is False
    assert scheduler.get_scheduled_feed_ids() == ["test_feed"]

    # Start scheduler
    await scheduler.start()
    assert scheduler.running is True

    # Stop scheduler
    await scheduler.stop()
    # Give APScheduler a moment to fully shut down
    await asyncio.sleep(0.1)
    assert scheduler.running is False


@pytest.mark.asyncio
async def test_scheduler_job_execution_with_mock(
    mock_run_manager: MagicMock,
):
    """Test that scheduled jobs start and wait on sync runs with a mock RunManager."""
    # Use a very frequent schedule for testing
    feed_configs = {
        "frequent_feed": create_feed_config(schedule=CRON_EVERY_SECOND)  # Every second
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    await scheduler.start()

    try:
        # Wait for job to start a run and wait on it
        await wait_for_condition(
            condition=lambda: mock_run_manager.wait.call_count > 0,
            timeout_message=f"Expected at least 1 call, got {mock_run_manager.wait.call_count}",
        )

        # Verify the sync was started as a scheduled sync of the feed
        call_args = mock_run_manager.start_sync.call_args_list[0]
        assert call_args.args == ("frequent_feed", RunTrigger.SCHEDULE)
        assert call_args.kwargs == {"since": None}

        # Verify the job waited on the run it started, until it finished
        wait_args = mock_run_manager.wait.call_args_list[0]
        assert wait_args.args == ("run_0",)
        assert wait_args.kwargs == {"timeout": None}

    finally:
        await scheduler.stop()
        await asyncio.sleep(0.1)  # Give time to shut down


@pytest.mark.asyncio
async def test_scheduler_multiple_feeds(
    mock_run_manager: MagicMock,
):
    """Test scheduler with multiple feeds having different schedules."""
    feed_configs = {
        "feed1": create_feed_config(schedule=CRON_EVERY_SECOND),  # Every second
        "feed2": create_feed_config(schedule=CRON_EVERY_2_SECONDS),  # Every 2 seconds
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    await scheduler.start()

    try:
        # Wait for both feeds to be called at least once
        def both_feeds_called() -> bool:
            call_args_list = mock_run_manager.start_sync.call_args_list
            feed_ids_called = {call[0][0] for call in call_args_list}
            return "feed1" in feed_ids_called and "feed2" in feed_ids_called

        await wait_for_condition(
            condition=both_feeds_called,
            max_wait_time=10,
            check_interval=0.5,
            timeout_message="Both feeds were not called within timeout",
        )

        # Verify both feeds were synced
        call_args_list = mock_run_manager.start_sync.call_args_list
        feed_ids_called = {call[0][0] for call in call_args_list}

        assert "feed1" in feed_ids_called, (
            f"feed1 not called. Called: {feed_ids_called}"
        )
        assert "feed2" in feed_ids_called, (
            f"feed2 not called. Called: {feed_ids_called}"
        )

        # feed1 should be called more frequently than feed2
        feed1_calls = sum(1 for call in call_args_list if call[0][0] == "feed1")
        feed2_calls = sum(1 for call in call_args_list if call[0][0] == "feed2")

        assert feed1_calls >= feed2_calls

    finally:
        await scheduler.stop()
        await asyncio.sleep(0.1)  # Give time to shut down


@pytest.mark.asyncio
async def test_scheduler_graceful_shutdown_wait_for_jobs(
    mock_run_manager: MagicMock,
):
    """Test graceful shutdown with wait_for_jobs parameter."""
    feed_configs = {
        "test_feed": create_feed_config(schedule=CRON_EVERY_SECOND)  # Every second
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    await scheduler.start()

    # Wait for a job to potentially execute
    await asyncio.sleep(2)

    # Test that stop with wait_for_jobs=True completes
    await scheduler.stop(wait_for_jobs=True)

    # Give APScheduler a moment to fully shut down
    await asyncio.sleep(0.1)
    assert scheduler.running is False


@pytest.mark.asyncio
async def test_scheduler_shutdown_no_wait(
    mock_run_manager: MagicMock,
):
    """Test shutdown without waiting for jobs."""

    # Mock a slow-running sync run
    async def slow_wait(run_id: str, timeout: float | None) -> Run:
        await asyncio.sleep(3)  # Simulate longer work
        return make_sync_run(run_id, "slow_feed", RunStatus.SUCCEEDED)

    mock_run_manager.wait.side_effect = slow_wait

    feed_configs = {
        "slow_feed": create_feed_config(schedule=CRON_EVERY_SECOND)  # Every second
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    await scheduler.start()

    # Wait for a job to start
    await asyncio.sleep(1.5)

    # Stop with wait_for_jobs=False (should not wait)
    start_time = time.time()
    await scheduler.stop(wait_for_jobs=False)
    stop_duration = time.time() - start_time

    # Should stop quickly without waiting
    assert stop_duration < 1.0
    # Give APScheduler a moment to fully shut down
    await asyncio.sleep(0.1)
    assert scheduler.running is False


@pytest.mark.asyncio
async def test_scheduler_job_failure_handling(
    mock_run_manager: MagicMock,
):
    """Test scheduler handles job failures gracefully."""

    # Mock a sync that cannot be started
    async def failing_start_sync(
        feed_id: str, trigger: RunTrigger, since: datetime | None
    ) -> Run:
        raise Exception("Start sync failed")

    mock_run_manager.start_sync.side_effect = failing_start_sync

    feed_configs = {
        "failing_feed": create_feed_config(schedule=CRON_EVERY_SECOND)  # Every second
    }

    scheduler = create_scheduler(mock_run_manager, feed_configs)

    await scheduler.start()

    try:
        # Wait for job to execute and fail
        await wait_for_condition(
            condition=lambda: mock_run_manager.start_sync.call_count > 0,
            max_wait_time=10,
            check_interval=0.5,
            timeout_message="Failing job was not attempted within timeout",
        )

        # Scheduler should still be running despite job failures
        assert scheduler.running is True

        # Verify the failing job was attempted
        assert mock_run_manager.start_sync.call_count >= 1

    finally:
        await scheduler.stop()
        await asyncio.sleep(0.1)  # Give time to shut down


@pytest.mark.asyncio
async def test_scheduler_with_real_run_manager_and_file_download(
    run_manager: RunManager,
    run_db: RunDatabase,
    config_store: ConfigStore,
    feed_configs: dict[str, FeedConfig],
    feed_lock: Semaphore,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Test scheduler with a real RunManager and DataCoordinator that download files.

    This test verifies that the scheduler starts a scheduled sync run that succeeds
    and results in actual file downloads and database records. Uses a sync timestamp
    from the same day as Big Buck Bunny to ensure the video is included in yt-dlp's
    day-level date filtering.
    """
    feed_id = "real_download_test_feed"

    # Create feed in database - Big Buck Bunny is a single video
    await create_test_feed(
        feed_db, feed_id, BIG_BUCK_BUNNY_SHORT_URL, SourceType.SINGLE_VIDEO
    )

    initial_sync_time = datetime(2014, 11, 10, 12, 0, 0, tzinfo=UTC)
    await feed_db.mark_sync_success(feed_id, initial_sync_time, None)

    feed_configs[feed_id] = create_feed_config(
        url=BIG_BUCK_BUNNY_SHORT_URL,
        schedule=CRON_EVERY_SECOND,  # Every second
    )

    scheduler = FeedScheduler(config_store, run_manager, feed_lock)
    scheduler.schedule_feed(feed_id, first_run=None)

    await scheduler.start()

    try:
        # Wait for a scheduled sync run to succeed with the download on disk
        async def download_completed() -> bool:
            runs = await run_db.list_runs(
                feed_id=feed_id,
                kind=RunKind.SYNC,
                status=RunStatus.SUCCEEDED,
                since=None,
                limit=1,
            )
            if not runs:
                return False
            assert runs[0].trigger == RunTrigger.SCHEDULE
            assert runs[0].errors == []
            # Check if feed was processed successfully
            updated_feed = await feed_db.get_feed_by_id(feed_id)
            if updated_feed.last_successful_sync > initial_sync_time:
                # Feed was processed, check for downloaded files
                downloads = await download_db.get_downloads_by_status(
                    DownloadStatus.DOWNLOADED, feed_id=feed_id
                )
                if downloads:
                    # Check if any files were actually written to disk
                    for download in downloads:
                        # Check if the downloaded file exists using FileManager
                        file_path = await file_manager._paths.media_file_path(
                            feed_id, download.id, download.ext
                        )
                        if file_path.exists():
                            # Success! We found downloaded files
                            assert file_path.is_file()
                            assert updated_feed.last_successful_sync > initial_sync_time
                            return True
            return False

        await wait_for_condition(
            condition=download_completed,
            max_wait_time=DOWNLOAD_MAX_WAIT,
            check_interval=DOWNLOAD_CHECK_INTERVAL,
            timeout_message="Download was not completed within timeout",
        )
        # Test passed - download completed successfully

    finally:
        await scheduler.stop()
        await asyncio.sleep(0.1)  # Give time to shut down
