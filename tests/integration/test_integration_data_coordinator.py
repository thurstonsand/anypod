# pyright: reportPrivateUsage=false

"""Integration tests for the DataCoordinator's sync and metadata refresh runs.

Tests focus on happy path scenarios and verify the complete end-to-end
feed processing pipeline including enqueue, download, prune, and RSS generation,
as recorded on the run's tracker.
"""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

from helpers.downloads import seed_download
import pytest

from anypod.config import FeedConfig
from anypod.data_coordinator import (
    DataCoordinator,
    Downloader,
    Enqueuer,
    Pruner,
    RunTracker,
)
from anypod.data_coordinator.types import Refresh
from anypod.db import DownloadDatabase, FeedDatabase, RunDatabase
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    Run,
    RunKind,
    RunPhase,
    RunStatus,
    RunTrigger,
    SourceType,
)
from anypod.file_manager import FileManager
from anypod.rss import RSSFeedGenerator
from anypod.state_reconciler import MIN_SYNC_DATE
from anypod.transcripts import TranscriptIndex

# Test constants - same as other integration tests for consistency
BIG_BUCK_BUNNY_VIDEO_ID = "aqz-KE-bpKQ"
BIG_BUCK_BUNNY_URL = f"https://www.youtube.com/watch?v={BIG_BUCK_BUNNY_VIDEO_ID}"
BIG_BUCK_BUNNY_SHORT_URL = f"https://youtu.be/{BIG_BUCK_BUNNY_VIDEO_ID}"
BIG_BUCK_BUNNY_TITLE = (
    "Big Buck Bunny 60fps 4K - Official Blender Foundation Short Film"
)
BIG_BUCK_BUNNY_PUBLISHED = datetime(2014, 11, 10, 14, 5, 55, tzinfo=UTC)

COLETDJNZ_CHANNEL_VIDEOS = "https://www.youtube.com/@coletdjnz/videos"
TWITTER_SINGLE_URL = "https://x.com/ActuallyNPH/status/560049149836808192"
# Test playlist URL - small playlist with known content for date filtering tests
TEST_PLAYLIST_URL = (
    "https://youtube.com/playlist?list=PLt5yu3-wZAlQAaPZ5Z-rJoTdbT-45Q7c0"
)

# CLI args for minimal quality downloads as a string
YT_DLP_MINIMAL_ARGS_STR = "--format worst*[ext=mp4]/worst[ext=mp4]/best[ext=mp4]"

# Test schedule and config
TEST_CRON_SCHEDULE = "0 * * * *"
MAX_ERRORS = 3


@pytest.fixture
def data_coordinator(
    enqueuer: Enqueuer,
    downloader: Downloader,
    pruner: Pruner,
    rss_generator: RSSFeedGenerator,
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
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
    )


async def start_tracker(run_db: RunDatabase, feed_id: str, kind: RunKind) -> RunTracker:
    """Record a run on the feed, start it, and return a tracker for it."""
    run_id = f"run_{uuid4().hex[:10]}"
    await run_db.create_run(
        Run(
            id=run_id,
            feed_id=feed_id,
            kind=kind,
            trigger=RunTrigger.API,
            status=RunStatus.QUEUED,
            queued_at=datetime.now(UTC),
        )
    )
    return RunTracker(run_db, await run_db.start_run(run_id, "rev"))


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
        last_successful_sync=MIN_SYNC_DATE,
        title=f"Test Feed {feed_id}",
        description=f"Test description for {feed_id}",  # Required for RSS generation
    )
    await feed_db.upsert_feed(feed)
    return feed


def create_feed_config(
    url: str = BIG_BUCK_BUNNY_SHORT_URL,
    yt_args: str = YT_DLP_MINIMAL_ARGS_STR,
    keep_last: int | None = None,
    since: datetime | None = None,
    max_errors: int = MAX_ERRORS,
) -> FeedConfig:
    """Create a FeedConfig instance for testing."""
    return FeedConfig(
        url=url,
        yt_args=yt_args,  # type: ignore
        schedule=TEST_CRON_SCHEDULE,
        keep_last=keep_last,
        since=since,
        max_errors=max_errors,
    )


async def setup_feed_with_initial_sync(
    feed_db: FeedDatabase,
    feed_id: str,
    source_url: str,
    source_type: SourceType,
    resolved_url: str | None = None,
) -> Feed:
    """Create and setup a test feed with initial sync timestamp."""
    _ = await create_test_feed(feed_db, feed_id, source_url, source_type, resolved_url)

    # Set an initial last_successful_sync timestamp for the sync to fetch from
    # Use November 10, 2014 at 12:00 to ensure Big Buck Bunny (published 2014-11-10 14:05:55) is in range
    # With hourly cron, this creates a 2-hour window from 12:00-14:00 that includes the video
    initial_sync_time = datetime(2014, 11, 10, 12, 0, 0, tzinfo=UTC)
    await feed_db.mark_sync_success(feed_id, initial_sync_time, None)

    return await feed_db.get_feed_by_id(feed_id)


async def setup_feed_with_channel_sync(
    feed_db: FeedDatabase,
    feed_id: str,
    source_url: str,
    source_type: SourceType,
    resolved_url: str | None = None,
) -> Feed:
    """Create and setup a test feed for channel testing with sync timestamp."""
    _ = await create_test_feed(feed_db, feed_id, source_url, source_type, resolved_url)

    # Set sync timestamp for July 9, 2024 to include newest coletdjnz videos (July 10, 2024)
    # With hourly cron, this creates a 2-hour window that includes the videos
    initial_sync_time = datetime(2024, 7, 9, 22, 0, 0, tzinfo=UTC)
    await feed_db.mark_sync_success(feed_id, initial_sync_time, None)

    return await feed_db.get_feed_by_id(feed_id)


@pytest.mark.asyncio
async def test_sync_complete_success(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
    rss_generator: RSSFeedGenerator,
    subtests: pytest.Subtests,
):
    """Tests complete end-to-end feed processing pipeline.

    Fresh feed with no existing data should run all phases:
    enqueue → download → prune → RSS generation.
    Verifies the run's counts, database state, files created, and RSS generated.
    """
    feed_id = "test_complete_success"
    feed_config = create_feed_config()

    assert feed_config.url is not None, (
        "Scheduled feed configuration must define 'url'."
    )
    # Setup feed with initial sync timestamp
    await setup_feed_with_initial_sync(
        feed_db, feed_id, feed_config.url, SourceType.SINGLE_VIDEO
    )

    tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)

    # Sync the feed
    await data_coordinator.sync(feed_id, feed_config, tracker, since=None)
    run = tracker.run

    # Verify the run reached the RSS phase without errors
    assert run.feed_id == feed_id
    assert run.errors == []
    assert run.phase == RunPhase.RSS
    assert run.sync_cursor_after is not None, "Sync cursor should have moved"
    assert run.sync_cursor_before == datetime(2014, 11, 10, 12, 0, 0, tzinfo=UTC)

    # Verify the run's counts
    assert run.seen_count >= 1, "Should have seen at least 1 entry"
    assert run.queued_count >= 1, "Should have enqueued at least 1 item"
    assert run.downloaded_count >= 1, "Should have downloaded at least 1 item"
    assert run.failed_count == 0
    assert run.archived_count >= 0, "Archive count should be non-negative"

    # Verify database state consistency
    downloaded_items = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert len(downloaded_items) >= 1, "Should have downloaded items in database"
    assert len(downloaded_items) == run.downloaded_count

    # Verify downloaded files exist
    for downloaded_item in downloaded_items:
        with subtests.test(msg=f"downloaded_item={downloaded_item.id}"):
            assert await file_manager.download_exists(
                feed_id, downloaded_item.id, downloaded_item.ext
            ), f"Downloaded file should exist for {downloaded_item.id}"
            media = await file_manager.get_download_file_path(
                feed_id, downloaded_item.id, downloaded_item.ext
            )
            assert downloaded_item.filesize == media.stat().st_size

    # Verify no items left in QUEUED status
    queued_items = await download_db.get_downloads_by_status(
        DownloadStatus.QUEUED, feed_id=feed_id
    )
    assert len(queued_items) == 0, (
        "Should have no queued items after successful processing"
    )

    # Verify RSS feed generation persisted to disk
    feed_xml_path = await file_manager.get_feed_xml_path(feed_id)
    feed_xml = Path(feed_xml_path).read_bytes()
    assert feed_xml, "RSS feed should be generated and have content"
    assert b"<?xml" in feed_xml, "RSS feed should be valid XML"

    # Verify feed sync status updated
    updated_feed = await feed_db.get_feed_by_id(feed_id)
    assert updated_feed.last_successful_sync is not None
    assert updated_feed.last_successful_sync > datetime(2024, 1, 1, tzinfo=UTC)


@pytest.mark.asyncio
async def test_sync_records_a_failed_download_and_downloads_the_rest(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
):
    """A video YouTube refuses reaches ERROR; the feed's other video still downloads."""
    feed_id = "test_failed_download"
    feed_config = create_feed_config(max_errors=1)
    await setup_feed_with_initial_sync(
        feed_db, feed_id, BIG_BUCK_BUNNY_SHORT_URL, SourceType.SINGLE_VIDEO
    )
    await seed_download(
        download_db,
        Download(
            feed_id=feed_id,
            id="missing",
            source_url="https://www.youtube.com/watch?v=thisvideodoesnotexistxyz",
            title="Missing",
            published=datetime.now(UTC),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1,
            duration=1,
            status=DownloadStatus.QUEUED,
        ),
    )
    tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)

    await data_coordinator.sync(feed_id, feed_config, tracker, since=None)

    assert (tracker.run.downloaded_count, tracker.run.failed_count) == (1, 1)
    failed = await download_db.get_download_by_id(feed_id, "missing")
    assert (failed.status, failed.retries) == (DownloadStatus.ERROR, 1)
    assert failed.last_error is not None
    assert failed.thumbnail_ext is None


@pytest.mark.asyncio
async def test_sync_incremental_processing(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Tests incremental processing of feed with existing data.

    Feed already has some downloaded items - should only process new items
    incrementally. Verifies existing items untouched, new items processed.
    """
    feed_id = "test_incremental"
    feed_config = create_feed_config()

    assert feed_config.url is not None, (
        "Scheduled feed configuration must define 'url'."
    )
    # Setup feed with initial sync timestamp
    await setup_feed_with_initial_sync(
        feed_db, feed_id, feed_config.url, SourceType.SINGLE_VIDEO
    )

    # Manually insert an existing downloaded item
    existing_download = Download(
        feed_id=feed_id,
        id=BIG_BUCK_BUNNY_VIDEO_ID,
        source_url=BIG_BUCK_BUNNY_URL,
        title=BIG_BUCK_BUNNY_TITLE,
        published=BIG_BUCK_BUNNY_PUBLISHED,
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=635,
        status=DownloadStatus.DOWNLOADED,
        retries=0,
        discovered_at=BIG_BUCK_BUNNY_PUBLISHED,
        updated_at=BIG_BUCK_BUNNY_PUBLISHED,
    )
    await seed_download(download_db, existing_download)

    # Create a dummy file for the existing download
    feed_data_dir = Path(file_manager._paths.base_data_dir) / feed_id
    feed_data_dir.mkdir(parents=True, exist_ok=True)
    dummy_file = feed_data_dir / f"{BIG_BUCK_BUNNY_VIDEO_ID}.mp4"
    dummy_file.write_bytes(b"dummy content")

    # Verify initial state
    initial_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert len(initial_downloaded) == 1
    initial_download_id = initial_downloaded[0].id
    tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)

    # Sync the feed
    await data_coordinator.sync(feed_id, feed_config, tracker, since=None)
    run = tracker.run

    # Verify every phase ran without errors, through RSS generation
    assert run.errors == []
    assert run.phase == RunPhase.RSS

    # Verify enqueue found no new items (since Big Buck Bunny already exists)
    assert run.queued_count == 0, "Should not enqueue existing items"

    # Verify download phase had nothing to download
    assert run.downloaded_count == 0, "Should not download existing items"

    # Verify existing download is untouched
    final_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert len(final_downloaded) == 1
    assert final_downloaded[0].id == initial_download_id
    assert final_downloaded[0].status == DownloadStatus.DOWNLOADED

    # Verify file still exists
    assert dummy_file.exists(), "Existing file should be preserved"


@pytest.mark.asyncio
async def test_sync_idempotency(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Tests that repeated syncs are idempotent.

    Sync the same feed twice - the second run should be essentially
    no-op. Verifies stable state and minimal processing.
    """
    feed_id = "test_idempotency"
    feed_config = create_feed_config()

    assert feed_config.url is not None, (
        "Scheduled feed configuration must define 'url'."
    )
    # Setup feed with initial sync timestamp
    await setup_feed_with_initial_sync(
        feed_db, feed_id, feed_config.url, SourceType.SINGLE_VIDEO
    )

    # First run - should process normally
    first_tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)
    await data_coordinator.sync(feed_id, feed_config, first_tracker, since=None)
    assert first_tracker.run.errors == []
    assert first_tracker.run.queued_count >= 1
    assert first_tracker.run.downloaded_count >= 1

    # Capture state after first run
    first_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    first_downloaded_count = len(first_downloaded)
    first_download_ids = {dl.id for dl in first_downloaded}

    # Verify files exist
    for dl in first_downloaded:
        assert await file_manager.download_exists(feed_id, dl.id, dl.ext)

    # Second run - should be minimal processing
    second_tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)
    await data_coordinator.sync(feed_id, feed_config, second_tracker, since=None)
    second_run = second_tracker.run

    # Verify second run succeeds through prune and RSS generation
    assert second_run.errors == []
    assert second_run.phase == RunPhase.RSS

    # Verify minimal enqueue activity (should find no new items)
    assert second_run.queued_count == 0, "Second run should find no new items"

    # Verify minimal download activity (nothing new to download)
    assert second_run.downloaded_count == 0, "Second run should download nothing new"

    # Verify stable state - same downloads exist
    second_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    second_downloaded_count = len(second_downloaded)
    second_download_ids = {dl.id for dl in second_downloaded}

    assert second_downloaded_count == first_downloaded_count, (
        "Download count should be stable"
    )
    assert second_download_ids == first_download_ids, "Same items should be downloaded"

    # Verify all files still exist
    for dl in second_downloaded:
        assert await file_manager.download_exists(feed_id, dl.id, dl.ext)


@pytest.mark.asyncio
async def test_sync_with_retention_pruning(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Tests feed processing with retention pruning integration.

    Feed with many items and keep_last config should download new items
    and prune old ones. Verifies pruning works correctly in full pipeline.
    """
    feed_id = "test_retention_pruning"
    # Use channel URL to get multiple items and set keep_last=1
    feed_config = create_feed_config(
        url=COLETDJNZ_CHANNEL_VIDEOS,
        keep_last=1,  # Keep only the most recent item
    )

    assert feed_config.url is not None, (
        "Scheduled feed configuration must define 'url'."
    )
    # Setup feed with channel sync timestamp (for 2024 videos)
    await setup_feed_with_channel_sync(
        feed_db, feed_id, feed_config.url, SourceType.PLAYLIST, feed_config.url
    )

    # Manually insert several old downloaded items to test pruning
    base_time = datetime(2020, 1, 1, tzinfo=UTC)
    old_downloads: list[Download] = []
    for i in range(3):
        old_download = Download(
            feed_id=feed_id,
            id=f"old_video_{i}",
            source_url=f"https://www.youtube.com/watch?v=old_video_{i}",
            title=f"Old Video {i}",
            published=base_time.replace(day=i + 1),
            ext="mp4",
            mime_type="video/mp4",
            filesize=12345,
            duration=100,
            status=DownloadStatus.DOWNLOADED,
            retries=0,
            discovered_at=base_time.replace(day=i + 1),
            updated_at=base_time.replace(day=i + 1),
        )
        await seed_download(download_db, old_download)
        old_downloads.append(old_download)

        # Create dummy files for old downloads
        feed_data_dir = Path(file_manager._paths.base_data_dir) / feed_id
        feed_data_dir.mkdir(parents=True, exist_ok=True)
        dummy_file = feed_data_dir / f"old_video_{i}.mp4"
        dummy_file.write_bytes(b"old dummy content")

    # Verify initial state - 3 old downloads
    initial_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert len(initial_downloaded) == 3
    tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)

    # Sync the feed
    await data_coordinator.sync(feed_id, feed_config, tracker, since=None)
    run = tracker.run

    # Verify every phase ran without errors, through RSS generation
    assert run.errors == []
    assert run.phase == RunPhase.RSS

    # Verify enqueue found and queued new items
    assert run.queued_count >= 1, "Should enqueue new items from channel"

    # Verify download phase processed new items
    assert run.downloaded_count >= 1, "Should download new items"

    # Verify prune phase removed old items (should keep only 1 most recent)
    # Archive count should be positive since we had 3 old items + new items, keeping only 1
    assert run.archived_count >= 2, "Should have pruned old items"

    # Verify final state - should have only keep_last=1 downloaded items
    final_downloaded = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert len(final_downloaded) == 1, (
        f"Should have exactly 1 downloaded item (keep_last=1), got {len(final_downloaded)}"
    )

    # Verify the remaining item is the most recent one
    remaining_download = final_downloaded[0]
    assert remaining_download.published > base_time, (
        "Remaining download should be newer than old items"
    )

    # Verify file exists for remaining download
    assert await file_manager.download_exists(
        feed_id, remaining_download.id, remaining_download.ext
    ), "File should exist for remaining download"

    # Verify some old files were deleted
    old_files_remaining = 0
    for old_dl in old_downloads:
        if await file_manager.download_exists(feed_id, old_dl.id, old_dl.ext):
            old_files_remaining += 1
    assert old_files_remaining < 3, "Some old files should have been deleted"

    # Verify archived items exist in database
    archived_downloads = await download_db.get_downloads_by_status(
        DownloadStatus.ARCHIVED, feed_id=feed_id
    )
    assert len(archived_downloads) >= 2, "Should have archived old downloads"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "test_case, url, source_type, resolved_url, sync_timestamp, expected_enqueue_count, description",
    [
        # Single video tests - should always ignore date filtering
        (
            "single_video_ignores_date_filter_out_of_range",
            BIG_BUCK_BUNNY_SHORT_URL,
            SourceType.SINGLE_VIDEO,
            None,
            datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
            1,
            "Single video should be downloaded regardless of out-of-range date (ignores date filtering)",
        ),
        (
            "single_video_ignores_date_filter_in_range",
            BIG_BUCK_BUNNY_SHORT_URL,
            SourceType.SINGLE_VIDEO,
            None,
            datetime(2014, 11, 10, 12, 0, 0, tzinfo=UTC),
            1,
            "Single video should be downloaded when in date range (but still ignores date filtering)",
        ),
        (
            "twitter_single_video_ignores_date_filter",
            TWITTER_SINGLE_URL,
            SourceType.SINGLE_VIDEO,
            None,
            datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
            1,
            "Twitter single video should download regardless of sync timestamp",
        ),
        # Channel tests - should respect date filtering (@coletdjnz has videos from 2024-07-10, 2024-03-08, 2022-07-29)
        (
            "channel_excludes_out_of_range",
            COLETDJNZ_CHANNEL_VIDEOS,
            SourceType.PLAYLIST,
            COLETDJNZ_CHANNEL_VIDEOS,
            datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
            0,
            "Channel should exclude all videos when sync date is after all uploads (2025 > 2024)",
        ),
        (
            "channel_includes_recent_videos",
            COLETDJNZ_CHANNEL_VIDEOS,
            SourceType.PLAYLIST,
            COLETDJNZ_CHANNEL_VIDEOS,
            datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
            2,
            "Channel should include 2024 videos (uploaded 2024-07-10 and 2024-03-08) when sync from 2024-01-01",
        ),
        # Playlist tests - should respect date filtering (playlist has 1 video from 2022-07-29)
        (
            "playlist_excludes_out_of_range",
            TEST_PLAYLIST_URL,
            SourceType.PLAYLIST,
            None,
            datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
            0,
            "Playlist should exclude videos when sync date is after all uploads (2025 > 2022)",
        ),
        (
            "playlist_includes_in_range",
            TEST_PLAYLIST_URL,
            SourceType.PLAYLIST,
            None,
            datetime(2022, 1, 1, 12, 0, 0, tzinfo=UTC),
            1,
            "Playlist should include video uploaded 2022-07-29 when sync from 2022-01-01",
        ),
    ],
)
async def test_date_filtering_behavior(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    test_case: str,
    url: str,
    source_type: SourceType,
    resolved_url: str | None,
    sync_timestamp: datetime,
    expected_enqueue_count: int,
    description: str,
):
    """Test date filtering behavior across different URL types.

    This comprehensive test demonstrates the complete date filtering behavior:

    **Single videos:** Always ignore date filtering to prevent partial metadata issues.
    Both in-range and out-of-range cases should download the video (count=1).

    **Channels:** Respect date filtering and include/exclude videos based on upload dates.
    @coletdjnz channel has videos from 2024-07-10, 2024-03-08, and 2022-07-29.

    **Playlists:** Respect date filtering and include/exclude videos based on upload dates.
    Test playlist contains 1 video from 2022-07-29.
    """
    feed_id = f"test_date_filtering_{test_case}"

    feed_config = create_feed_config(url=url)

    # Create feed
    await create_test_feed(feed_db, feed_id, url, source_type, resolved_url)

    # Set sync timestamp - this determines the date filtering window
    await feed_db.mark_sync_success(feed_id, sync_timestamp, None)

    tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)

    # Sync the feed
    await data_coordinator.sync(feed_id, feed_config, tracker, since=None)
    run = tracker.run

    # Verify every phase succeeds, through RSS generation
    assert run.errors == [], f"Sync should succeed for {test_case}"
    assert run.phase == RunPhase.RSS, f"Sync should reach RSS for {test_case}"

    # The key assertion: verify expected behavior based on URL type and date range
    assert run.queued_count == expected_enqueue_count, description
    assert run.downloaded_count == expected_enqueue_count, description

    downloads = await download_db.get_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed_id
    )
    assert [d.thumbnail_ext for d in downloads] == ["jpg"] * expected_enqueue_count


@pytest.mark.asyncio
async def test_refresh_metadata_with_thumbnail_refresh(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Tests metadata refresh including thumbnail refresh when URL changes.

    Creates a download with an old/missing thumbnail, refreshes metadata,
    and verifies the thumbnail gets downloaded when the URL changes.
    """
    feed_id = "test_thumbnail_refresh"
    feed_config = create_feed_config()

    assert feed_config.url is not None
    await setup_feed_with_initial_sync(
        feed_db, feed_id, feed_config.url, SourceType.SINGLE_VIDEO
    )

    existing_download = Download(
        feed_id=feed_id,
        id=BIG_BUCK_BUNNY_VIDEO_ID,
        source_url=BIG_BUCK_BUNNY_URL,
        title="Old Title",
        published=BIG_BUCK_BUNNY_PUBLISHED,
        ext="mp4",
        mime_type="video/mp4",
        filesize=12345,
        duration=635,
        status=DownloadStatus.DOWNLOADED,
        retries=0,
        discovered_at=BIG_BUCK_BUNNY_PUBLISHED,
        updated_at=BIG_BUCK_BUNNY_PUBLISHED,
        remote_thumbnail_url=None,
        thumbnail_ext=None,
    )
    await seed_download(download_db, existing_download)

    feed_data_dir = Path(file_manager._paths.base_data_dir) / feed_id
    feed_data_dir.mkdir(parents=True, exist_ok=True)
    dummy_file = feed_data_dir / f"{BIG_BUCK_BUNNY_VIDEO_ID}.mp4"
    dummy_file.write_bytes(b"dummy content")
    tracker = await start_tracker(run_db, feed_id, RunKind.REFRESH_METADATA)

    await data_coordinator.refresh_metadata(
        feed_id,
        feed_config,
        tracker,
        [BIG_BUCK_BUNNY_VIDEO_ID],
        what=frozenset({Refresh.METADATA}),
    )

    # A thumbnail or transcript that failed to download is recorded as an error
    assert tracker.run.errors == []
    assert tracker.run.failed_count == 0

    refreshed_download = await download_db.get_download_by_id(
        feed_id, BIG_BUCK_BUNNY_VIDEO_ID
    )
    assert refreshed_download.title == BIG_BUCK_BUNNY_TITLE
    assert refreshed_download.remote_thumbnail_url is not None
    assert refreshed_download.thumbnail_ext == "jpg"
    assert refreshed_download.status == DownloadStatus.DOWNLOADED
    assert refreshed_download.transcript_ext is None  # No transcript configured

    assert await file_manager.image_exists(feed_id, BIG_BUCK_BUNNY_VIDEO_ID, "jpg")


@pytest.mark.asyncio
async def test_refresh_metadata_thumbnail_unchanged(
    data_coordinator: DataCoordinator,
    run_db: RunDatabase,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    file_manager: FileManager,
):
    """Tests metadata refresh skips thumbnail download when URL unchanged."""
    feed_id = "test_thumbnail_unchanged"
    feed_config = create_feed_config()

    assert feed_config.url is not None
    await setup_feed_with_initial_sync(
        feed_db, feed_id, feed_config.url, SourceType.SINGLE_VIDEO
    )

    sync_tracker = await start_tracker(run_db, feed_id, RunKind.SYNC)
    await data_coordinator.sync(feed_id, feed_config, sync_tracker, since=None)
    assert sync_tracker.run.errors == []
    assert sync_tracker.run.downloaded_count >= 1

    original_download = await download_db.get_download_by_id(
        feed_id, BIG_BUCK_BUNNY_VIDEO_ID
    )
    original_thumbnail_url = original_download.remote_thumbnail_url
    assert original_thumbnail_url is not None
    assert original_download.thumbnail_ext is not None
    thumbnail_path = await file_manager.get_image_path(
        feed_id, BIG_BUCK_BUNNY_VIDEO_ID, original_download.thumbnail_ext
    )
    original_thumbnail_mtime = thumbnail_path.stat().st_mtime_ns
    refresh_tracker = await start_tracker(run_db, feed_id, RunKind.REFRESH_METADATA)

    await data_coordinator.refresh_metadata(
        feed_id,
        feed_config,
        refresh_tracker,
        [BIG_BUCK_BUNNY_VIDEO_ID],
        what=frozenset({Refresh.METADATA}),
    )

    assert refresh_tracker.run.errors == []
    assert refresh_tracker.run.failed_count == 0
    updated_download = await download_db.get_download_by_id(
        feed_id, BIG_BUCK_BUNNY_VIDEO_ID
    )
    assert updated_download.remote_thumbnail_url == original_thumbnail_url
    # The thumbnail is not downloaded again because its URL did not change
    assert thumbnail_path.stat().st_mtime_ns == original_thumbnail_mtime
