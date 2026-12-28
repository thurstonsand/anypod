# pyright: reportPrivateUsage=false

"""Tests for the Enqueuer service and its download queue management."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call

from helpers.sources import no_podcast_source
import pytest

from anypod.config import FeedConfig
from anypod.data_coordinator.enqueuer import Enqueuer
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    QueueCause,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    DatabaseOperationError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    EnqueueError,
    YtdlpApiError,
    YtdlpFieldMissingError,
)
from anypod.sources import SourceFetch, SourceSelector
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper

FEED_ID = "test_feed"
FEED_URL = "https://example.com/feed"
DEFAULT_MAX_ERRORS = 3
RUN_ID = "run-1"

# Mock Feed object for testing
MOCK_FEED = Feed(
    id=FEED_ID,
    title="Test Feed",
    subtitle=None,
    description=None,
    language=None,
    author=None,
    remote_image_url=None,
    is_enabled=True,
    source_type=SourceType.UNKNOWN,
    source_url="https://example.com/test",
    last_successful_sync=datetime.min.replace(tzinfo=UTC),
)


@pytest.fixture
def mock_feed_db() -> MagicMock:
    """Provides a MagicMock for FeedDatabase."""
    mock = MagicMock(spec=FeedDatabase)
    return mock


@pytest.fixture
def mock_download_db() -> MagicMock:
    """Provides a MagicMock for DownloadDatabase."""
    mock = MagicMock(spec=DownloadDatabase)
    mock.insert_download_if_absent = AsyncMock(return_value=True)
    mock.refresh_download_metadata = AsyncMock(return_value=False)
    return mock


@pytest.fixture
def mock_event_db() -> MagicMock:
    """Provides a MagicMock for EventDatabase."""
    mock = MagicMock(spec=EventDatabase)
    return mock


@pytest.fixture
def mock_ytdlp_wrapper() -> MagicMock:
    """Provides a MagicMock for YtdlpWrapper."""
    mock = MagicMock(spec=YtdlpWrapper)
    mock.fetch_source = AsyncMock(
        return_value=SourceFetch(downloads=[], sightings=[], retry=False)
    )
    mock.fetch_new_downloads_metadata = AsyncMock(return_value=[])
    return mock


@pytest.fixture
def sample_feed_config() -> FeedConfig:
    """Provides a sample FeedConfig."""
    return FeedConfig(
        url=FEED_URL,
        schedule="* * * * *",
        yt_args="",  # type: ignore # this gets preprocessed into a dict
        max_errors=DEFAULT_MAX_ERRORS,
        keep_last=None,
        since=None,
    )


@pytest.fixture
def enqueuer(
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_event_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
) -> Enqueuer:
    """Provides an Enqueuer instance with mocked dependencies."""
    return Enqueuer(
        feed_db=mock_feed_db,
        download_db=mock_download_db,
        event_db=mock_event_db,
        sources=SourceSelector(
            YtdlpSource(mock_ytdlp_wrapper, None), no_podcast_source()
        ),
    )


def create_download(
    id: str,
    status: DownloadStatus,
    title: str | None = None,
    duration: int = 120,
    retries: int = 0,
) -> Download:
    """Helper function to create Download objects for tests."""
    current_time = datetime.now(UTC)
    return Download(
        feed_id=FEED_ID,
        id=id,
        source_url=f"https://example.com/video/{id}",
        title=title or f"Test Video {id}",
        published=current_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=0,
        duration=duration,
        status=status,
        discovered_at=current_time,
        updated_at=current_time,
        retries=retries,
    )


FETCH_SINCE_DATE = datetime.now(UTC) - timedelta(days=1)


# --- Tests for Enqueuer._handle_remaining_upcoming_downloads ---


async def test_handle_existing_upcoming_downloads_none_found(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test _handle_remaining_upcoming_downloads when no upcoming downloads are in DB."""
    mock_download_db.get_downloads_by_status.return_value = []

    count = await enqueuer._handle_remaining_upcoming_downloads(
        MOCK_FEED, sample_feed_config, RUN_ID
    )
    assert count == 0
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.UPCOMING, feed_id=FEED_ID
    )


@pytest.mark.parametrize(
    "error",
    [YtdlpApiError("Fetch failed", feed_id=FEED_ID), YtdlpFieldMissingError("ext")],
    ids=["fetch", "unreadable"],
)
async def test_handle_existing_upcoming_download_refetch_fails_bumps_retries(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
    error: Exception,
):
    """An upcoming video that cannot be fetched or read costs a retry, not the sync."""
    upcoming_dl = create_download("video1", DownloadStatus.UPCOMING)
    mock_download_db.get_downloads_by_status.return_value = [upcoming_dl]
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.side_effect = error
    # Simulate bump_retries not transitioning to ERROR
    mock_download_db.bump_retries.return_value = (1, DownloadStatus.UPCOMING, False)

    count = await enqueuer._handle_remaining_upcoming_downloads(
        MOCK_FEED, sample_feed_config, RUN_ID
    )

    assert count == 0
    mock_download_db.bump_retries.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="video1",
        error_message="Failed to re-fetch metadata for upcoming download.",
        max_allowed_errors=sample_feed_config.max_errors,
        from_status=DownloadStatus.UPCOMING,
        output=None,
        run_id=RUN_ID,
    )
    mock_download_db.mark_as_queued_from_upcoming.assert_not_called()
    mock_download_db.requeue_downloads.assert_not_called()


async def test_handle_existing_upcoming_download_refetch_returns_no_match(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test upcoming download refetch returns no matching download or multiple."""
    upcoming_dl = create_download("video1", DownloadStatus.UPCOMING)
    mock_download_db.get_downloads_by_status.return_value = [upcoming_dl]
    # Simulate no matching download found in refetched results
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [
        create_download("video_other", DownloadStatus.QUEUED)
    ]
    mock_download_db.bump_retries.return_value = (1, DownloadStatus.UPCOMING, False)

    count = await enqueuer._handle_remaining_upcoming_downloads(
        MOCK_FEED, sample_feed_config, RUN_ID
    )

    assert count == 0
    mock_download_db.bump_retries.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="video1",
        error_message="Original ID not found in re-fetched metadata, or mismatched/multiple downloads found.",
        max_allowed_errors=sample_feed_config.max_errors,
        from_status=DownloadStatus.UPCOMING,
        output=None,
        run_id=RUN_ID,
    )


# --- Tests for Enqueuer._fetch_and_process_new_downloads ---


async def test_fetch_and_process_new_feed_downloads_no_new_downloads(
    enqueuer: Enqueuer,
    mock_ytdlp_wrapper: MagicMock,
    mock_download_db: MagicMock,
    mock_event_db: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test _fetch_and_process_new_downloads when no new downloads are fetched.

    What the source showed is still recorded for the sync's run.
    """
    filtered = Sighting(
        download_id="filtered1",
        title="Filtered",
        source_url="https://example.com/video/filtered1",
        upload_date=None,
        rejection=Rejection(RejectionRule.FILTER, {}),
    )
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[], sightings=[filtered], retry=False
    )

    _, count, _ = await enqueuer._fetch_and_process_new_downloads(
        MOCK_FEED, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )
    assert count == 0
    mock_event_db.record_sightings.assert_awaited_once_with(FEED_ID, RUN_ID, [filtered])
    mock_ytdlp_wrapper.fetch_source.assert_awaited_once_with(
        FEED_ID,
        MOCK_FEED.source_type,
        MOCK_FEED.source_url,
        MOCK_FEED.resolved_url,
        sample_feed_config.yt_args,
        FETCH_SINCE_DATE,
        sample_feed_config.since,
        sample_feed_config.keep_last,
        sample_feed_config.transcript_lang,
        sample_feed_config.transcript_source_priority,
        None,
    )
    mock_download_db.get_download_by_id.assert_not_called()
    mock_download_db.insert_download_if_absent.assert_not_called()


@pytest.mark.parametrize("stored", [DownloadStatus.DOWNLOADED, DownloadStatus.SKIPPED])
async def test_fetch_and_process_new_feed_downloads_existing_finished_ignored(
    enqueuer: Enqueuer,
    mock_ytdlp_wrapper: MagicMock,
    mock_download_db: MagicMock,
    sample_feed_config: FeedConfig,
    stored: DownloadStatus,
):
    """Test that a DOWNLOADED or SKIPPED item is not requeued if fetched again as QUEUED."""
    existing_downloaded_in_db = create_download("video_done", stored)
    fetched_again_as_queued = create_download("video_done", DownloadStatus.QUEUED)

    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[fetched_again_as_queued], sightings=[], retry=False
    )
    mock_download_db.get_download_by_id.return_value = existing_downloaded_in_db

    _, count, _ = await enqueuer._fetch_and_process_new_downloads(
        MOCK_FEED, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )

    assert count == 0
    mock_download_db.get_download_by_id.assert_awaited_once_with(FEED_ID, "video_done")
    mock_download_db.requeue_downloads.assert_not_called()
    mock_download_db.insert_download_if_absent.assert_not_called()
    mock_download_db.update_download.assert_not_called()


async def test_fetch_and_process_new_feed_downloads_unchanged_queued_is_left_alone(
    enqueuer: Enqueuer,
    mock_ytdlp_wrapper: MagicMock,
    mock_download_db: MagicMock,
    sample_feed_config: FeedConfig,
):
    """A download already queued, listed again unchanged, is neither written nor counted."""
    queued = create_download("video_queued", DownloadStatus.QUEUED)
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[queued.model_copy()], sightings=[], retry=False
    )
    mock_download_db.get_download_by_id.return_value = queued

    _, count, _ = await enqueuer._fetch_and_process_new_downloads(
        MOCK_FEED, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )

    assert count == 0
    mock_download_db.insert_download_if_absent.assert_not_called()
    mock_download_db.update_download.assert_not_called()


async def test_fetch_and_process_new_feed_downloads_existing_error_requeued(
    enqueuer: Enqueuer,
    mock_ytdlp_wrapper: MagicMock,
    mock_download_db: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test that if DB status is ERROR and fetched status is QUEUED, it calls requeue_downloads."""
    existing_error_in_db = create_download("video_err", DownloadStatus.ERROR, retries=1)
    fetched_as_queued = existing_error_in_db.model_copy(
        update={"status": DownloadStatus.QUEUED, "retries": 0}
    )

    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[fetched_as_queued], sightings=[], retry=False
    )
    mock_download_db.get_download_by_id.return_value = existing_error_in_db

    _, count, _ = await enqueuer._fetch_and_process_new_downloads(
        MOCK_FEED, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )

    assert count == 1  # Because it was re-queued
    mock_download_db.get_download_by_id.assert_awaited_once_with(FEED_ID, "video_err")
    mock_download_db.update_download.assert_awaited_once_with(
        fetched_as_queued, DownloadStatus.ERROR, [], RUN_ID
    )


async def test_fetch_and_process_new_feed_downloads_existing_removed_meanwhile(
    enqueuer: Enqueuer,
    mock_ytdlp_wrapper: MagicMock,
    mock_download_db: MagicMock,
    sample_feed_config: FeedConfig,
):
    """A download removed after it was read is not queued, and the sync goes on."""
    existing_error_in_db = create_download("video_err", DownloadStatus.ERROR, retries=1)
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[create_download("video_err", DownloadStatus.QUEUED)],
        sightings=[],
        retry=False,
    )
    mock_download_db.get_download_by_id.return_value = existing_error_in_db
    mock_download_db.update_download.side_effect = DownloadStatusChangedError(
        "Download is SKIPPED, not ERROR.",
        feed_id=FEED_ID,
        download_id="video_err",
        expected=DownloadStatus.ERROR,
        actual=DownloadStatus.SKIPPED,
    )

    _, count, _ = await enqueuer._fetch_and_process_new_downloads(
        MOCK_FEED, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )

    assert count == 0


# --- Tests for Enqueuer.enqueue_new_downloads ---


async def test_enqueue_new_downloads_full_flow_mixed_scenarios(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test the main enqueue_new_downloads with a mix of scenarios."""
    mock_feed_db.get_feed_by_id.return_value = MOCK_FEED  # Return mock feed
    # --- Setup for main feed fetch ---
    # 1. New VOD from feed
    new_vod_feed = create_download("feed_new_vod", DownloadStatus.QUEUED)
    # 2. Existing UPCOMING in DB, now fetched as VOD from feed
    existing_up3_db = create_download("feed_up3_now_vod", DownloadStatus.UPCOMING)
    fetched_up3_as_vod = existing_up3_db.model_copy(
        update={"status": DownloadStatus.QUEUED}
    )
    # 3. New upcoming from feed
    new_upcoming_feed = create_download("feed_new_upcoming", DownloadStatus.UPCOMING)

    # Main feed fetch returns these 3 items
    listed = [new_vod_feed, fetched_up3_as_vod, new_upcoming_feed]
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=listed,
        sightings=[
            Sighting(
                download_id=d.id,
                title=d.title,
                source_url=d.source_url,
                upload_date=None,
                rejection=None,
            )
            for d in listed
        ]
        + [
            Sighting(
                download_id="filtered",
                title=None,
                source_url=None,
                upload_date=None,
                rejection=Rejection(RejectionRule.FILTER, {}),
            )
        ],
        retry=False,
    )

    # --- Setup for _handle_remaining_upcoming_downloads ---
    # 4. Upcoming that becomes VOD (not returned by main feed)
    upcoming1_db = create_download("up1", DownloadStatus.UPCOMING)
    upcoming1_refetched_vod = create_download("up1", DownloadStatus.QUEUED)
    # 5. Upcoming that stays upcoming (not returned by main feed)
    upcoming2_db = create_download("up2", DownloadStatus.UPCOMING)
    upcoming2_refetched_upcoming = create_download("up2", DownloadStatus.UPCOMING)

    # get_downloads_by_status is called after main feed processing
    # By then, existing_up3_db would have been updated to QUEUED, so only return truly remaining UPCOMING
    mock_download_db.get_downloads_by_status.return_value = [upcoming1_db, upcoming2_db]

    # The individual re-fetches for remaining upcoming downloads
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.side_effect = [
        [upcoming1_refetched_vod],  # Re-fetch for up1
        [upcoming2_refetched_upcoming],  # Re-fetch for up2
    ]

    # Mock get_download_by_id calls for main feed processing
    # This depends on the order of the main fetch's downloads
    mock_download_db.get_download_by_id.side_effect = [
        DownloadNotFoundError(
            message="Not found", feed_id=FEED_ID, download_id="feed_new_vod"
        ),  # new_vod_feed
        existing_up3_db,  # fetched_up3_as_vod
        DownloadNotFoundError(
            message="Not found", feed_id=FEED_ID, download_id="feed_new_upcoming"
        ),  # new_upcoming_feed
    ]

    # --- Execute ---
    before_call = datetime.now(UTC)
    result = await enqueuer.enqueue_new_downloads(
        FEED_ID, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
    )

    # --- Assertions ---
    # Expected:
    # - upcoming1_db -> QUEUED (1)
    # - new_vod_feed -> QUEUED (1)
    # - existing_up3_db -> QUEUED (1)
    # Every entry the main listing showed counts as seen, taken or not; the
    # upcoming re-fetches do not.
    assert result.seen == 4
    assert result.queued == 3
    assert before_call <= result.sync_time

    # Assert calls for _handle_remaining_upcoming_downloads
    assert mock_download_db.get_downloads_by_status.call_count == 1
    assert mock_download_db.get_downloads_by_status.call_args_list[0] == call(
        DownloadStatus.UPCOMING, feed_id=FEED_ID
    )

    # Assert ytdlp_wrapper fetch calls
    # The main feed fetch, then a re-fetch for each of upcoming1_db and upcoming2_db
    mock_ytdlp_wrapper.fetch_source.assert_awaited_once_with(
        FEED_ID,
        MOCK_FEED.source_type,
        MOCK_FEED.source_url,
        MOCK_FEED.resolved_url,
        sample_feed_config.yt_args,
        FETCH_SINCE_DATE,
        sample_feed_config.since,
        sample_feed_config.keep_last,
        sample_feed_config.transcript_lang,
        sample_feed_config.transcript_source_priority,
        None,
    )
    assert mock_ytdlp_wrapper.fetch_new_downloads_metadata.call_count == 2
    expected_calls = [
        call(
            feed_id=FEED_ID,
            source_type=SourceType.SINGLE_VIDEO,
            source_url="https://example.com/video/up1",
            resolved_url=None,
            user_yt_cli_args=sample_feed_config.yt_args,
            fetch_since_date=None,
            keep_last=None,
            transcript_lang=sample_feed_config.transcript_lang,
            transcript_source_priority=sample_feed_config.transcript_source_priority,
            cookies_path=None,
        ),
        call(
            feed_id=FEED_ID,
            source_type=SourceType.SINGLE_VIDEO,
            source_url="https://example.com/video/up2",
            resolved_url=None,
            user_yt_cli_args=sample_feed_config.yt_args,
            fetch_since_date=None,
            keep_last=None,
            transcript_lang=sample_feed_config.transcript_lang,
            transcript_source_priority=sample_feed_config.transcript_source_priority,
            cookies_path=None,
        ),
    ]
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_has_calls(expected_calls)

    # Assert download_db calls
    # - mark_as_queued_from_upcoming called for upcoming1_db (from _handle_remaining_upcoming_downloads)
    # - insert_download_if_absent called for the new new_vod_feed and new_upcoming_feed
    # - update_download called for existing_up3_db, guarded on UPCOMING
    mock_download_db.mark_as_queued_from_upcoming.assert_has_calls(
        [
            call(FEED_ID, upcoming1_db.id, RUN_ID),
        ]
    )
    assert mock_download_db.mark_as_queued_from_upcoming.call_count == 1

    assert mock_download_db.insert_download_if_absent.call_args_list == [
        call(new_vod_feed, QueueCause.DISCOVERED, RUN_ID),
        call(new_upcoming_feed, QueueCause.DISCOVERED, RUN_ID),
    ]
    [(updated, from_status, changed, run_id)] = [
        c.args for c in mock_download_db.update_download.call_args_list
    ]
    assert (updated.id, updated.status, from_status, changed, run_id) == (
        existing_up3_db.id,
        DownloadStatus.QUEUED,
        DownloadStatus.UPCOMING,
        [],
        RUN_ID,
    )


async def test_enqueue_new_downloads_db_error_on_get_upcoming(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test EnqueueError when DB fails during fetching upcoming downloads."""
    mock_feed_db.get_feed_by_id.return_value = MOCK_FEED  # Return mock feed
    # Mock main feed fetch to succeed but get_downloads_by_status fails
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[], sightings=[], retry=False
    )
    mock_download_db.get_downloads_by_status.side_effect = DatabaseOperationError(
        "DB error"
    )
    with pytest.raises(EnqueueError) as exc_info:
        await enqueuer.enqueue_new_downloads(
            FEED_ID, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
        )
    assert "Could not fetch upcoming downloads from DB" in str(exc_info.value)
    assert exc_info.value.feed_id == FEED_ID


@pytest.mark.parametrize(
    "retry,cursor_age,held_back",
    [
        (False, timedelta(days=1), timedelta(0)),
        (True, timedelta(days=1), timedelta(days=1)),
        (True, timedelta(days=30), timedelta(days=7)),
    ],
    ids=["nothing_failed", "failed", "failed_with_an_old_cursor"],
)
async def test_enqueue_new_downloads_holds_the_cursor_back_for_a_failed_entry(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
    retry: bool,
    cursor_age: timedelta,
    held_back: timedelta,
):
    """The next sync lists the entry again, but never more than a week of the source."""
    mock_feed_db.get_feed_by_id.return_value = MOCK_FEED
    mock_download_db.get_downloads_by_status.return_value = []
    mock_ytdlp_wrapper.fetch_source.return_value = SourceFetch(
        downloads=[], sightings=[], retry=retry
    )
    now = datetime.now(UTC)

    result = await enqueuer.enqueue_new_downloads(
        FEED_ID, sample_feed_config, now - cursor_age, RUN_ID
    )

    assert abs(result.sync_time - (now - held_back)) < timedelta(minutes=1)


async def test_enqueue_new_downloads_malformed_source_metadata_is_an_enqueue_error(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Metadata yt-dlp returns but anypod cannot parse fails the fetch like an API error."""
    mock_feed_db.get_feed_by_id.return_value = MOCK_FEED
    mock_download_db.get_downloads_by_status.return_value = []
    mock_ytdlp_wrapper.fetch_source.side_effect = YtdlpFieldMissingError("upload_date")

    with pytest.raises(EnqueueError):
        await enqueuer.enqueue_new_downloads(
            FEED_ID, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
        )


async def test_enqueue_new_downloads_ytdlp_error_on_main_feed_fetch(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test EnqueueError when YTDLP fails during main feed metadata fetch."""
    mock_feed_db.get_feed_by_id.return_value = MOCK_FEED  # Return mock feed
    mock_download_db.get_downloads_by_status.return_value = []  # No upcoming
    mock_ytdlp_wrapper.fetch_source.side_effect = YtdlpApiError(
        "YTDLP error", feed_id=FEED_ID, url=FEED_URL
    )

    with pytest.raises(EnqueueError) as exc_info:
        await enqueuer.enqueue_new_downloads(
            FEED_ID, sample_feed_config, FETCH_SINCE_DATE, RUN_ID
        )

    assert "Could not fetch downloads metadata" in str(exc_info.value)
    assert exc_info.value.feed_id == FEED_ID
    assert exc_info.value.feed_url == FEED_URL
    # Ensure ytdlp_wrapper.fetch_source was called for the main feed
    mock_ytdlp_wrapper.fetch_source.assert_awaited_once_with(
        FEED_ID,
        MOCK_FEED.source_type,
        MOCK_FEED.source_url,
        MOCK_FEED.resolved_url,
        sample_feed_config.yt_args,
        FETCH_SINCE_DATE,
        sample_feed_config.since,
        sample_feed_config.keep_last,
        sample_feed_config.transcript_lang,
        sample_feed_config.transcript_source_priority,
        None,
    )


# --- Tests for Enqueuer.refresh_metadata ---


async def test_refresh_metadata_happy_path_metadata_changed(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test refresh_metadata when metadata changes are detected."""
    existing_download = create_download(
        "video1", DownloadStatus.DOWNLOADED, title="Old Title", duration=100
    )
    fetched_download = create_download(
        "video1", DownloadStatus.QUEUED, title="New Title", duration=150
    )

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [fetched_download]

    (
        download,
        changed_fields,
        thumbnail_url_changed,
        transcript_metadata_changed,
    ) = await enqueuer.refresh_metadata(
        MOCK_FEED,
        sample_feed_config,
        existing_download,
        RUN_ID,
    )

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once_with(
        feed_id=FEED_ID,
        source_type=SourceType.SINGLE_VIDEO,
        source_url=existing_download.source_url,
        resolved_url=None,
        user_yt_cli_args=sample_feed_config.yt_args,
        fetch_since_date=None,
        keep_last=None,
        transcript_lang=sample_feed_config.transcript_lang,
        transcript_source_priority=sample_feed_config.transcript_source_priority,
        cookies_path=None,
    )
    mock_download_db.refresh_download_metadata.assert_awaited_once_with(
        download, changed_fields, RUN_ID
    )
    assert download.title == "New Title"
    assert download.duration == 100  # Duration preserved from existing
    assert download.status == DownloadStatus.DOWNLOADED  # Status preserved
    assert "title" in changed_fields
    assert thumbnail_url_changed is False  # No thumbnail URL in test data
    assert transcript_metadata_changed is False


async def test_refresh_metadata_happy_path_no_changes(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test refresh_metadata when no metadata changes are detected.

    The refresh is still persisted, with no changed fields, so it is recorded.
    """
    existing_download = create_download(
        "video1", DownloadStatus.DOWNLOADED, title="Same Title", duration=100
    )
    # Create fetched download with identical content
    fetched_download = existing_download.model_copy()
    fetched_download.status = DownloadStatus.QUEUED

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [fetched_download]

    (
        download,
        changed_fields,
        thumbnail_url_changed,
        transcript_metadata_changed,
    ) = await enqueuer.refresh_metadata(
        MOCK_FEED,
        sample_feed_config,
        existing_download,
        RUN_ID,
    )

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once()
    mock_download_db.refresh_download_metadata.assert_awaited_once_with(
        existing_download, [], RUN_ID
    )
    assert download == existing_download
    assert changed_fields == []
    assert thumbnail_url_changed is False
    assert transcript_metadata_changed is False


async def test_refresh_metadata_ytdlp_error_raises_enqueue_error(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test refresh_metadata raises EnqueueError when yt-dlp fetch fails."""
    existing_download = create_download("video1", DownloadStatus.DOWNLOADED)

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.side_effect = YtdlpApiError(
        message="yt-dlp failure", feed_id=FEED_ID, url=existing_download.source_url
    )

    with pytest.raises(EnqueueError) as exc_info:
        await enqueuer.refresh_metadata(
            MOCK_FEED,
            sample_feed_config,
            existing_download,
            RUN_ID,
        )

    assert exc_info.value.feed_id == FEED_ID
    assert exc_info.value.download_id == "video1"
    mock_download_db.refresh_download_metadata.assert_not_called()


@pytest.mark.parametrize(
    ("update", "thumbnail_changed", "transcript_changed"),
    [
        ({"remote_thumbnail_url": "https://example.com/new_thumb.jpg"}, True, False),
        ({"transcript_source": TranscriptSource.AUTO}, False, True),
    ],
    ids=["thumbnail", "transcript"],
)
async def test_refresh_metadata_reports_what_changed(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
    update: dict[str, object],
    thumbnail_changed: bool,
    transcript_changed: bool,
):
    """Test refresh_metadata tells a thumbnail URL change from a transcript change."""
    existing_download = create_download(
        "video1",
        DownloadStatus.DOWNLOADED,
        title="Title",
    )
    existing_download.remote_thumbnail_url = "https://example.com/old_thumb.jpg"
    existing_download.transcript_lang = "en"
    existing_download.transcript_source = TranscriptSource.CREATOR

    fetched_download = existing_download.model_copy(update=update)
    fetched_download.status = DownloadStatus.QUEUED

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [fetched_download]

    (
        _,
        _,
        thumbnail_url_changed,
        transcript_metadata_changed,
    ) = await enqueuer.refresh_metadata(
        MOCK_FEED,
        sample_feed_config,
        existing_download,
        RUN_ID,
    )

    mock_download_db.refresh_download_metadata.assert_awaited_once()
    assert thumbnail_url_changed is thumbnail_changed
    assert transcript_metadata_changed is transcript_changed


async def test_refresh_metadata_database_operation_error(
    enqueuer: Enqueuer,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    sample_feed_config: FeedConfig,
):
    """Test refresh_metadata raises EnqueueError on DatabaseOperationError."""
    existing_download = create_download(
        "video1",
        DownloadStatus.DOWNLOADED,
        title="Old Title",
    )
    fetched_download = existing_download.model_copy(
        update={
            "title": "New Title",
        }
    )
    fetched_download.status = DownloadStatus.QUEUED

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [fetched_download]
    mock_download_db.refresh_download_metadata.side_effect = DatabaseOperationError(
        "Database failure"
    )

    with pytest.raises(EnqueueError) as exc_info:
        await enqueuer.refresh_metadata(
            MOCK_FEED,
            sample_feed_config,
            existing_download,
            RUN_ID,
        )

    assert exc_info.value.feed_id == FEED_ID
    assert exc_info.value.download_id == "video1"
    mock_download_db.refresh_download_metadata.assert_awaited_once()
