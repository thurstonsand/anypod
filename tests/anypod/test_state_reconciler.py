# pyright: reportPrivateUsage=false

"""Tests for the StateReconciler class.

This module contains unit tests for the StateReconciler, which manages
synchronization between YAML configuration and database state during startup
and when configuration changes are detected.
"""

from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

from helpers.config_store import config_store_with_feeds
from helpers.sources import no_podcast_source
import pytest

from anypod.config import FeedConfig
from anypod.config.types import (
    FeedMetadataOverrides,
    PodcastCategories,
    PodcastType,
)
from anypod.data_coordinator.downloader import Downloader
from anypod.data_coordinator.types import ArtifactDownloadResult, DownloadArtifact
from anypod.db import DownloadDatabase
from anypod.db.feed_db import FeedDatabase
from anypod.db.types import (
    CursorCause,
    Download,
    DownloadStatus,
    Feed,
    QueueCause,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    DatabaseOperationError,
    FeedNotFoundError,
    FileOperationError,
    ImageDownloadError,
    StateReconciliationError,
    YtdlpApiError,
)
from anypod.file_manager import FileManager
from anypod.image_downloader import ImageDownloader
from anypod.podcast_feed import PodcastSource
from anypod.sources import SourceSelector
from anypod.state_reconciler import (
    MIN_SYNC_DATE,
    FeedReconcileOutcome,
    StateReconciler,
)
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper

# Test constants
FEED_ID = "test_feed"
FEED_URL = "https://example.com/feed"
NEW_FEED_ID = "new_feed"
NEW_FEED_URL = "https://example.com/new_feed"
REMOVED_FEED_ID = "removed_feed"
TEST_CRON_SCHEDULE = "0 * * * *"

# Mock Feed objects for testing
BASE_TIME = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
MOCK_FEED = Feed(
    id=FEED_ID,
    title="Test Feed",
    subtitle=None,
    description=None,
    language=None,
    author=None,
    # author_email uses default "notifications@thurstons.house"
    remote_image_url=None,
    is_enabled=True,
    source_type=SourceType.UNKNOWN,
    source_url=FEED_URL,
    last_successful_sync=BASE_TIME,
    since=None,
    keep_last=None,
)

MOCK_DISABLED_FEED = Feed(
    id=REMOVED_FEED_ID,
    title="Removed Feed",
    subtitle=None,
    description=None,
    language=None,
    author=None,
    # author_email uses default "notifications@thurstons.house"
    remote_image_url=None,
    is_enabled=True,
    source_type=SourceType.UNKNOWN,
    source_url="https://example.com/removed",
    last_successful_sync=BASE_TIME,
)

# Mock Downloads for testing
MOCK_ARCHIVED_DOWNLOAD_1 = Download(
    feed_id=FEED_ID,
    id="archived_1",
    source_url="https://example.com/video1",
    title="Archived Video 1",
    published=datetime(2024, 6, 1, tzinfo=UTC),
    ext="mp4",
    mime_type="video/mp4",
    filesize=1024000,
    duration=120,
    status=DownloadStatus.ARCHIVED,
    discovered_at=datetime(2024, 6, 1, tzinfo=UTC),
    updated_at=datetime(2024, 6, 1, tzinfo=UTC),
)

MOCK_ARCHIVED_DOWNLOAD_2 = Download(
    feed_id=FEED_ID,
    id="archived_2",
    source_url="https://example.com/video2",
    title="Archived Video 2",
    published=datetime(2024, 7, 1, tzinfo=UTC),
    ext="mp4",
    mime_type="video/mp4",
    filesize=1024000,
    duration=120,
    status=DownloadStatus.ARCHIVED,
    discovered_at=datetime(2024, 7, 1, tzinfo=UTC),
    updated_at=datetime(2024, 7, 1, tzinfo=UTC),
)

MOCK_DOWNLOADED_DOWNLOAD_1 = Download(
    feed_id=FEED_ID,
    id="downloaded_1",
    source_url="https://example.com/video3",
    title="Downloaded Video 1",
    published=datetime(2024, 8, 1, tzinfo=UTC),
    ext="mp4",
    mime_type="video/mp4",
    filesize=2048000,
    duration=180,
    status=DownloadStatus.DOWNLOADED,
    discovered_at=datetime(2024, 8, 1, tzinfo=UTC),
    updated_at=datetime(2024, 8, 1, tzinfo=UTC),
)

MOCK_DOWNLOADED_DOWNLOAD_2 = Download(
    feed_id=FEED_ID,
    id="downloaded_2",
    source_url="https://example.com/video4",
    title="Downloaded Video 2",
    published=datetime(2024, 8, 2, tzinfo=UTC),
    ext="mp4",
    mime_type="video/mp4",
    filesize=3072000,
    duration=240,
    status=DownloadStatus.DOWNLOADED,
    discovered_at=datetime(2024, 8, 2, tzinfo=UTC),
    updated_at=datetime(2024, 8, 2, tzinfo=UTC),
)

MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT = Download(
    feed_id=FEED_ID,
    id="downloaded_3",
    source_url="https://example.com/video5",
    title="Downloaded Video with Transcript",
    published=datetime(2024, 8, 3, tzinfo=UTC),
    ext="mp4",
    mime_type="video/mp4",
    filesize=4096000,
    duration=300,
    status=DownloadStatus.DOWNLOADED,
    discovered_at=datetime(2024, 8, 3, tzinfo=UTC),
    updated_at=datetime(2024, 8, 3, tzinfo=UTC),
    transcript_ext="vtt",
    transcript_lang="en",
    transcript_source=TranscriptSource.CREATOR,
)


# --- Fixtures ---


@pytest.fixture
def mock_feed_db() -> MagicMock:
    """Provides a MagicMock for FeedDatabase."""
    mock = MagicMock(spec=FeedDatabase)
    # Configure async methods with AsyncMock
    mock.get_feeds = AsyncMock()
    mock.upsert_feed = AsyncMock()
    mock.retire_feed = AsyncMock()

    def _get_feed_by_id(feed_id: str) -> Feed:
        """Look the feed up in the configured ``get_feeds`` return value."""
        for feed in mock.get_feeds.return_value:
            if feed.id == feed_id:
                return feed
        raise FeedNotFoundError("Feed not found.", feed_id=feed_id)

    mock.get_feed_by_id = AsyncMock(side_effect=_get_feed_by_id)
    return mock


@pytest.fixture
def mock_download_db() -> MagicMock:
    """Provides a MagicMock for DownloadDatabase."""
    mock = MagicMock(spec=DownloadDatabase)
    # Configure async methods with AsyncMock
    mock.get_downloads_by_status = AsyncMock()
    mock.requeue_downloads = AsyncMock()
    mock.count_downloads_by_status = AsyncMock()
    mock.set_transcript_metadata = AsyncMock()
    return mock


@pytest.fixture
def mock_downloader() -> MagicMock:
    """Provides a MagicMock for Downloader."""
    downloader = MagicMock(spec=Downloader)
    downloader.download_artifacts = AsyncMock(
        return_value=ArtifactDownloadResult(transcript_downloaded=True)
    )
    return downloader


@pytest.fixture
def mock_ytdlp_wrapper() -> MagicMock:
    """Provides a MagicMock for YtdlpWrapper."""
    mock = MagicMock(spec=YtdlpWrapper)
    mock.fetch_playlist_metadata = AsyncMock(return_value=MOCK_FEED)
    mock.discover_feed_properties = AsyncMock(return_value=(SourceType.UNKNOWN, None))
    mock.fetch_new_downloads_metadata = AsyncMock()
    mock.download_transcript_only = AsyncMock()
    return mock


@pytest.fixture
def mock_file_manager() -> MagicMock:
    """Provides a MagicMock for FileManager."""
    mock = MagicMock(spec=FileManager)
    mock.delete_transcript = AsyncMock()
    return mock


@pytest.fixture
def mock_image_downloader() -> MagicMock:
    """Provides a MagicMock for ImageDownloader with async methods."""
    dl = MagicMock(spec=ImageDownloader)
    dl.download_feed_image_direct = AsyncMock(return_value="jpg")
    dl.download_feed_image_from_source = AsyncMock(return_value="jpg")
    return dl


@pytest.fixture
def config_feeds() -> dict[str, FeedConfig]:
    """Provides the feed configurations served by the reconciler's config store."""
    return {}


@pytest.fixture
def state_reconciler(
    mock_file_manager: MagicMock,
    mock_image_downloader: MagicMock,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    config_feeds: dict[str, FeedConfig],
) -> StateReconciler:
    """Provides a StateReconciler instance with mocked dependencies."""
    return StateReconciler(
        mock_file_manager,
        mock_image_downloader,
        mock_feed_db,
        mock_download_db,
        SourceSelector(YtdlpSource(mock_ytdlp_wrapper, None), no_podcast_source()),
        mock_downloader,
        config_store_with_feeds(config_feeds),
    )


@pytest.fixture
def base_feed_config() -> FeedConfig:
    """Provides a basic FeedConfig for testing."""
    return FeedConfig(
        url=FEED_URL,
        schedule=TEST_CRON_SCHEDULE,  # type: ignore
        enabled=True,
        keep_last=None,
        since=None,
        yt_args=None,  # type: ignore
        metadata=None,
    )


@pytest.fixture
def feed_config_with_metadata() -> FeedConfig:
    """Provides a FeedConfig with metadata overrides."""
    return FeedConfig(
        url=FEED_URL,
        schedule=TEST_CRON_SCHEDULE,  # type: ignore
        enabled=True,
        keep_last=None,
        since=None,
        yt_args=None,  # type: ignore
        metadata=FeedMetadataOverrides(
            title="Custom Title",
            subtitle="Custom Subtitle",
            description="Custom Description",
            language="en",
            author="Test Author",
            author_email="test@example.com",
            image_url="https://example.com/image.jpg",
            category=PodcastCategories("Technology"),
            podcast_type=PodcastType.EPISODIC,
            explicit=False,
        ),
    )


# --- Tests for StateReconciler._handle_new_feed ---


@pytest.mark.asyncio
async def test_handle_new_feed_basic(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """New feed is inserted with correct values."""
    await state_reconciler._handle_new_feed(NEW_FEED_ID, base_feed_config)

    mock_feed_db.upsert_feed.assert_called_once()
    inserted_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert inserted_feed.id == NEW_FEED_ID
    assert inserted_feed.source_url == base_feed_config.url
    assert inserted_feed.is_enabled is True
    assert inserted_feed.source_type == SourceType.UNKNOWN
    assert inserted_feed.last_successful_sync is not None


@pytest.mark.asyncio
async def test_handle_new_feed_with_metadata(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    feed_config_with_metadata: FeedConfig,
) -> None:
    """New feed with metadata is inserted correctly."""
    await state_reconciler._handle_new_feed(NEW_FEED_ID, feed_config_with_metadata)

    mock_feed_db.upsert_feed.assert_called_once()
    inserted_feed = mock_feed_db.upsert_feed.call_args[0][0]

    # For type safety - we know metadata is not None in this fixture
    assert feed_config_with_metadata.metadata is not None
    metadata = feed_config_with_metadata.metadata

    assert inserted_feed.title == metadata.title
    assert inserted_feed.subtitle == metadata.subtitle
    assert inserted_feed.description == metadata.description
    assert inserted_feed.language == metadata.language
    assert inserted_feed.author == metadata.author
    assert inserted_feed.remote_image_url == metadata.image_url
    assert inserted_feed.category == metadata.category
    assert inserted_feed.explicit == metadata.explicit


@pytest.mark.asyncio
async def test_handle_new_feed_with_since(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """New feed with 'since' date uses it as initial sync time."""
    since_date = datetime(2023, 1, 1, tzinfo=UTC)
    config = deepcopy(base_feed_config)
    config.since = since_date

    await state_reconciler._handle_new_feed(NEW_FEED_ID, config)

    mock_feed_db.upsert_feed.assert_called_once()
    inserted_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert inserted_feed.last_successful_sync == since_date
    assert inserted_feed.since == since_date


@pytest.mark.asyncio
async def test_handle_new_feed_database_error(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Database error during new feed insertion is propagated."""
    mock_feed_db.upsert_feed.side_effect = DatabaseOperationError("DB error")

    with pytest.raises(StateReconciliationError):
        await state_reconciler._handle_new_feed(NEW_FEED_ID, base_feed_config)


# --- Tests for StateReconciler._retire_feed ---


@pytest.mark.asyncio
async def test_retire_feed_disables_it_and_deletes_nothing(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """A retired feed is disabled; its files and downloads are left alone."""
    await state_reconciler._retire_feed(REMOVED_FEED_ID, None)

    mock_feed_db.retire_feed.assert_awaited_once_with(REMOVED_FEED_ID, None)
    assert not mock_file_manager.mock_calls
    assert not mock_download_db.mock_calls


@pytest.mark.asyncio
async def test_retire_feed_database_error(
    state_reconciler: StateReconciler, mock_feed_db: MagicMock
) -> None:
    """A database error while retiring a feed is wrapped."""
    mock_feed_db.retire_feed.side_effect = DatabaseOperationError("db down")

    with pytest.raises(StateReconciliationError) as exc_info:
        await state_reconciler._retire_feed(REMOVED_FEED_ID, None)

    assert exc_info.value.feed_id == REMOVED_FEED_ID


# --- Tests for StateReconciler._handle_existing_feed ---


@pytest.mark.asyncio
async def test_handle_existing_feed_no_changes(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """No changes to existing feed results in no database update."""
    existing_feed = deepcopy(MOCK_FEED)

    result = await state_reconciler._handle_existing_feed(
        existing_feed.id, base_feed_config, existing_feed, None
    )

    assert result is False
    mock_feed_db.upsert_feed.assert_not_called()


@pytest.mark.asyncio
async def test_handle_existing_feed_enable(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Enabling a disabled feed resets error state."""
    disabled_feed = deepcopy(MOCK_FEED)
    disabled_feed.is_enabled = False
    disabled_feed.consecutive_failures = 3
    disabled_feed.last_failed_sync = datetime.now(UTC)

    config = deepcopy(base_feed_config)
    config.enabled = True

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, disabled_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert updated_feed.is_enabled is True
    assert updated_feed.consecutive_failures == 0
    assert updated_feed.last_failed_sync is None


@pytest.mark.asyncio
async def test_handle_existing_feed_disable(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Disabling an enabled feed only updates enabled status."""
    enabled_feed = deepcopy(MOCK_FEED)
    enabled_feed.is_enabled = True

    config = deepcopy(base_feed_config)
    config.enabled = False

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, enabled_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert updated_feed.is_enabled is False


@pytest.mark.asyncio
@pytest.mark.parametrize("turned_on", [True, False])
async def test_handle_existing_feed_transcribe_change_empties_the_queue_only_when_off(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    base_feed_config: FeedConfig,
    turned_on: bool,
) -> None:
    """Turning transcribe on leaves the downloaded episodes alone; off takes queued ones out."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.transcribe = not turned_on
    config = base_feed_config.model_copy(update={"transcribe": turned_on})
    mock_download_db.reset_mock()
    mock_download_db.dequeue_transcriptions = AsyncMock(return_value=3)

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, existing_feed, None
    )

    assert result is True
    assert mock_feed_db.upsert_feed.call_args[0][0].transcribe is turned_on
    assert mock_download_db.mock_calls == (
        [] if turned_on else [call.dequeue_transcriptions(FEED_ID)]
    )


@pytest.mark.asyncio
async def test_handle_existing_feed_url_change(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """URL change resets error state."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.source_url = "https://old.example.com/feed"
    existing_feed.consecutive_failures = 2

    config = deepcopy(base_feed_config)
    config.url = "https://new.example.com/feed"

    new_feed_metadata = deepcopy(MOCK_FEED)
    new_feed_metadata.source_url = config.url
    mock_ytdlp_wrapper.fetch_playlist_metadata.return_value = new_feed_metadata

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, existing_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert updated_feed.source_url == "https://new.example.com/feed"
    assert updated_feed.consecutive_failures == 0


def _fetched_as_discovered(**kwargs: Any) -> Feed:
    """Return MOCK_FEED as yt-dlp fetches it, with the source discovery gave."""
    return MOCK_FEED.model_copy(
        update={
            "source_type": kwargs["source_type"],
            "source_url": kwargs["source_url"],
            "resolved_url": kwargs["resolved_url"],
        }
    )


@pytest.mark.asyncio
async def test_handle_existing_feed_manual_to_scheduled_rediscovers_the_source(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """A manual feed that keeps its url but gains a cron schedule gets its real source type."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.source_type = SourceType.MANUAL
    existing_feed.source_url = base_feed_config.url
    existing_feed.resolved_url = None
    mock_ytdlp_wrapper.discover_feed_properties.return_value = (
        SourceType.SINGLE_VIDEO,
        base_feed_config.url,
    )
    mock_ytdlp_wrapper.fetch_playlist_metadata.side_effect = _fetched_as_discovered

    await state_reconciler._handle_existing_feed(
        FEED_ID, base_feed_config, existing_feed, None
    )

    mock_ytdlp_wrapper.discover_feed_properties.assert_awaited_once()
    assert (
        mock_ytdlp_wrapper.fetch_playlist_metadata.call_args.kwargs["source_type"]
        == SourceType.SINGLE_VIDEO
    )
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert updated_feed.source_type == SourceType.SINGLE_VIDEO


@pytest.mark.asyncio
async def test_handle_existing_feed_without_resolved_url_discovers_it_once(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """A yt-dlp row without a resolved url is discovered at its next apply and keeps it."""
    videos_tab = f"{base_feed_config.url}/videos"
    existing_feed = MOCK_FEED.model_copy(
        update={
            "source_type": SourceType.CHANNEL,
            "source_url": base_feed_config.url,
            "resolved_url": None,
        }
    )
    mock_ytdlp_wrapper.discover_feed_properties.return_value = (
        SourceType.CHANNEL,
        videos_tab,
    )
    mock_ytdlp_wrapper.fetch_playlist_metadata.side_effect = _fetched_as_discovered

    first_changed = await state_reconciler._handle_existing_feed(
        FEED_ID, base_feed_config, existing_feed, None
    )
    assert first_changed is True
    stored_feed, cursor_cause, _ = mock_feed_db.upsert_feed.call_args[0]
    second_changed = await state_reconciler._handle_existing_feed(
        FEED_ID, base_feed_config, stored_feed, None
    )

    mock_ytdlp_wrapper.discover_feed_properties.assert_awaited_once()
    assert stored_feed.resolved_url == videos_tab
    assert stored_feed.source_type == SourceType.CHANNEL
    assert stored_feed.last_successful_sync == existing_feed.last_successful_sync
    assert cursor_cause is None
    assert (
        mock_ytdlp_wrapper.fetch_playlist_metadata.call_args.kwargs["resolved_url"]
        == videos_tab
    )
    assert second_changed is False
    mock_feed_db.upsert_feed.assert_called_once()


@pytest.fixture
def podcast_source() -> MagicMock:
    """Provides a podcast source that finds every URL is a podcast feed."""

    def fetched(
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        return MOCK_FEED.model_copy(
            update={
                "id": feed_id,
                "source_type": source_type,
                "source_url": feed_config.url,
                "resolved_url": resolved_url,
            }
        )

    source = MagicMock(spec=PodcastSource)
    source.is_podcast_feed = AsyncMock(return_value=True)
    source.fetch_feed = AsyncMock(side_effect=fetched)
    return source


@pytest.fixture
def podcast_reconciler(
    mock_file_manager: MagicMock,
    mock_image_downloader: MagicMock,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    podcast_source: MagicMock,
) -> StateReconciler:
    """Provides a StateReconciler whose feeds' URLs are all podcast feeds."""
    mock_ytdlp_wrapper.has_own_handler.return_value = False
    return StateReconciler(
        mock_file_manager,
        mock_image_downloader,
        mock_feed_db,
        mock_download_db,
        SourceSelector(YtdlpSource(mock_ytdlp_wrapper, None), podcast_source),
        mock_downloader,
        config_store_with_feeds({}),
    )


@pytest.mark.asyncio
async def test_handle_new_feed_stores_a_podcast_feed_as_podcast(
    podcast_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """A url that holds a podcast feed is stored as PODCAST and never reaches yt-dlp."""
    await podcast_reconciler._handle_new_feed(NEW_FEED_ID, base_feed_config)

    inserted_feed = mock_feed_db.upsert_feed.call_args[0][0]
    assert inserted_feed.source_type == SourceType.PODCAST
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_awaited()
    mock_ytdlp_wrapper.fetch_playlist_metadata.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_podcast_feed_with_yt_args_fails_its_apply(
    podcast_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    podcast_source: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """yt_args on a podcast feed fails the apply, found by discovery or by its row."""
    config = base_feed_config.model_copy(update={"yt_args": ["--no-playlist"]})
    existing_feed = MOCK_FEED.model_copy(
        update={"source_type": SourceType.PODCAST, "source_url": config.url}
    )

    with pytest.raises(StateReconciliationError):
        await podcast_reconciler._handle_new_feed(NEW_FEED_ID, config)
    with pytest.raises(StateReconciliationError):
        await podcast_reconciler._handle_existing_feed(
            FEED_ID, config, existing_feed, None
        )

    podcast_source.is_podcast_feed.assert_awaited_once()
    podcast_source.fetch_feed.assert_not_awaited()
    mock_feed_db.upsert_feed.assert_not_called()


@pytest.mark.asyncio
async def test_handle_existing_podcast_feed_is_not_rediscovered(
    podcast_reconciler: StateReconciler,
    podcast_source: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """A podcast row, whose resolved url is always empty, is not discovered again."""
    existing_feed = MOCK_FEED.model_copy(
        update={
            "source_type": SourceType.PODCAST,
            "source_url": base_feed_config.url,
            "resolved_url": None,
        }
    )

    await podcast_reconciler._handle_existing_feed(
        FEED_ID, base_feed_config, existing_feed, None
    )

    podcast_source.is_podcast_feed.assert_not_awaited()
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_awaited()
    podcast_source.fetch_feed.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_existing_feed_metadata_changes(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    feed_config_with_metadata: FeedConfig,
) -> None:
    """Metadata changes are applied correctly."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.title = "Old Title"
    existing_feed.description = "Old Description"

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, feed_config_with_metadata, existing_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]

    # For type safety - we know metadata is not None in this fixture
    assert feed_config_with_metadata.metadata is not None
    metadata = feed_config_with_metadata.metadata

    assert updated_feed.title == metadata.title
    assert updated_feed.subtitle == metadata.subtitle
    assert updated_feed.description == metadata.description
    assert updated_feed.language == metadata.language
    assert updated_feed.author == metadata.author
    assert updated_feed.remote_image_url == metadata.image_url


@pytest.mark.asyncio
async def test_handle_existing_feed_since_removal_resets_sync_timestamp(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Removing 'since' filter resets last_successful_sync to allow re-fetching all videos."""
    # Setup existing feed with a 'since' filter
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    existing_feed.last_successful_sync = datetime(2024, 6, 1, tzinfo=UTC)

    # Config removes the 'since' filter
    config = deepcopy(base_feed_config)
    config.since = None

    # Mock no archived downloads to restore
    mock_download_db.get_downloads_by_status.return_value = []

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, existing_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]

    # Verify that last_successful_sync was reset to MIN_SYNC_DATE
    assert updated_feed.last_successful_sync == MIN_SYNC_DATE
    assert updated_feed.since is None


@pytest.mark.asyncio
async def test_handle_existing_feed_enable_with_since(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Enabling a disabled feed with 'since' config respects that date for sync timestamp."""
    disabled_feed = deepcopy(MOCK_FEED)
    disabled_feed.is_enabled = False
    disabled_feed.consecutive_failures = 3
    disabled_feed.last_failed_sync = datetime.now(UTC)

    # Create config with 'since' date
    since_date = datetime(2023, 6, 1, tzinfo=UTC)
    config = deepcopy(base_feed_config)
    config.enabled = True
    config.since = since_date

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, disabled_feed, None
    )

    assert result is True
    mock_feed_db.upsert_feed.assert_called_once()
    updated_feed = mock_feed_db.upsert_feed.call_args[0][0]

    # Verify that last_successful_sync was set to the 'since' date, not MIN_SYNC_DATE
    assert updated_feed.last_successful_sync == since_date
    assert updated_feed.since == since_date
    assert updated_feed.is_enabled is True
    assert updated_feed.consecutive_failures == 0
    assert updated_feed.last_failed_sync is None


# --- Tests for StateReconciler._handle_constraint_changes ---


@pytest.mark.asyncio
async def test_handle_constraint_changes_no_changes(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """No changes to retention policies returns None."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 10

    log_params = {"feed_id": FEED_ID}
    result = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=db_feed.since,
        config_keep_last=db_feed.keep_last,
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert result is None
    mock_download_db.get_downloads_by_status.assert_not_called()


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_expansion_only(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Expanding 'since' date restores archived downloads."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = None

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
        MOCK_ARCHIVED_DOWNLOAD_2,
    ]
    mock_download_db.requeue_downloads.return_value = 2

    log_params = {"feed_id": FEED_ID}
    earlier_since = datetime(2024, 5, 1, tzinfo=UTC)
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=earlier_since,  # Earlier than DB since
        config_keep_last=None,
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (earlier_since, CursorCause.SINCE_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=earlier_since,
        limit=-1,  # No keep_last limit
    )
    mock_download_db.requeue_downloads.assert_awaited_once_with(
        FEED_ID,
        ["archived_1", "archived_2"],
        from_status=DownloadStatus.ARCHIVED,
        cause=QueueCause.RESTORED,
        run_id=None,
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_removal_only(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Removing 'since' filter restores all archived downloads."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = None

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
        MOCK_ARCHIVED_DOWNLOAD_2,
    ]
    mock_download_db.requeue_downloads.return_value = 2

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,  # Removing since filter
        config_keep_last=None,
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (MIN_SYNC_DATE, CursorCause.SINCE_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=None,  # No date filter
        limit=-1,  # No keep_last limit
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_stricter_no_restoration(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Making 'since' filter stricter does not restore downloads."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 5, 1, tzinfo=UTC)
    db_feed.keep_last = None

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=datetime(2024, 7, 1, tzinfo=UTC),  # Later than DB since
        config_keep_last=None,
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync is None
    mock_download_db.get_downloads_by_status.assert_not_called()


@pytest.mark.asyncio
async def test_handle_constraint_changes_keep_last_increase_only(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Increasing keep_last restores archived downloads."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = None
    db_feed.keep_last = 5
    # Mock feed has 5 downloads currently
    db_feed.total_downloads_internal = 5

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
        MOCK_ARCHIVED_DOWNLOAD_2,
    ]
    mock_download_db.requeue_downloads.return_value = 2

    log_params = {"feed_id": FEED_ID}
    new_keep_last = 10
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,
        config_keep_last=new_keep_last,  # Increase from 5 to 10
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (MIN_SYNC_DATE, CursorCause.KEEP_LAST_CHANGED)
    expected_limit = new_keep_last - db_feed.total_downloads_internal
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=None,  # No since filter
        limit=expected_limit,  # available slots
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_removal_with_keep_last_limit(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Removing 'since' filter is limited by keep_last constraint."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 8
    # Mock feed has 5 downloads currently
    db_feed.total_downloads_internal = 5

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
        MOCK_ARCHIVED_DOWNLOAD_2,
    ]
    mock_download_db.requeue_downloads.return_value = 2

    log_params = {"feed_id": FEED_ID}
    new_keep_last = 8
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,  # Remove since filter
        config_keep_last=new_keep_last,  # But keep_last limits restoration
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (MIN_SYNC_DATE, CursorCause.SINCE_CHANGED)
    expected_limit = new_keep_last - db_feed.total_downloads_internal
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=None,  # No date filter
        limit=expected_limit,  # available slots
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_expansion_blocked_by_keep_last(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Since expansion is blocked when keep_last limit is already reached."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 5
    # Mock feed has 5 downloads, which equals the keep_last limit
    db_feed.total_downloads_internal = 5  # Set the internal field directly

    log_params = {"feed_id": FEED_ID}
    earlier_since = datetime(2024, 5, 1, tzinfo=UTC)
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=earlier_since,  # Earlier than DB since
        config_keep_last=5,  # Already at limit
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (earlier_since, CursorCause.SINCE_CHANGED)
    mock_download_db.get_downloads_by_status.assert_not_called()


@pytest.mark.asyncio
async def test_handle_constraint_changes_both_policies_change(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Both since expansion and keep_last increase work together."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 5
    # Mock feed has 4 downloads currently
    db_feed.total_downloads_internal = 4

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
    ]
    mock_download_db.requeue_downloads.return_value = 1

    log_params = {"feed_id": FEED_ID}
    new_keep_last = 8
    earlier_since = datetime(2024, 5, 1, tzinfo=UTC)
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=earlier_since,  # Earlier than DB since
        config_keep_last=new_keep_last,  # Increase from 5 to 8
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (earlier_since, CursorCause.SINCE_CHANGED)
    expected_limit = new_keep_last - db_feed.total_downloads_internal
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=earlier_since,  # Since filter applied
        limit=expected_limit,
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_since_expansion_limited_by_new_keep_last(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Since expansion is limited by newly added keep_last constraint."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 8, 1, tzinfo=UTC)  # Original since date
    db_feed.keep_last = None  # No previous keep_last
    # Mock feed has 10 downloads currently
    db_feed.total_downloads_internal = 10

    # Mock 5 archived downloads that would be restored by since expansion
    mock_archived_downloads = [
        MOCK_ARCHIVED_DOWNLOAD_1,
        MOCK_ARCHIVED_DOWNLOAD_2,
    ]
    mock_download_db.get_downloads_by_status.return_value = mock_archived_downloads
    mock_download_db.requeue_downloads.return_value = 2  # Only 2 restored due to limit

    log_params = {"feed_id": FEED_ID}
    expanded_since = datetime(2024, 7, 1, tzinfo=UTC)
    new_keep_last = 12
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=expanded_since,  # Expand since further back
        config_keep_last=new_keep_last,  # Add keep_last allowing only 2 more
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (expanded_since, CursorCause.SINCE_CHANGED)
    expected_limit = new_keep_last - db_feed.total_downloads_internal
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=expanded_since,  # Since filter applied
        limit=expected_limit,
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_no_archived_downloads(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """No restoration when no archived downloads are available."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = None

    mock_download_db.get_downloads_by_status.return_value = []  # No archived downloads

    log_params = {"feed_id": FEED_ID}
    earlier_since = datetime(2024, 5, 1, tzinfo=UTC)
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=earlier_since,  # Earlier than DB since
        config_keep_last=None,
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (earlier_since, CursorCause.SINCE_CHANGED)
    mock_download_db.requeue_downloads.assert_not_called()


@pytest.mark.asyncio
async def test_handle_constraint_changes_database_error(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Database error during pruning changes is wrapped."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = None

    mock_download_db.get_downloads_by_status.side_effect = DatabaseOperationError(
        "DB error"
    )

    log_params = {"feed_id": FEED_ID}
    with pytest.raises(StateReconciliationError) as exc_info:
        await state_reconciler._handle_constraint_changes(
            FEED_ID,
            config_since=datetime(2024, 5, 1, tzinfo=UTC),
            config_keep_last=None,
            db_feed=db_feed,
            log_params=log_params,
            run_id=None,
        )

    assert exc_info.value.feed_id == FEED_ID


@pytest.mark.asyncio
async def test_keep_last_removed_with_since_sets_sync_to_since(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Removing keep_last sets sync to since."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 5
    db_feed.total_downloads_internal = 3

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
    ]
    mock_download_db.requeue_downloads.return_value = 1

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=datetime(2024, 6, 1, tzinfo=UTC),
        config_keep_last=None,  # removal
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (datetime(2024, 6, 1, tzinfo=UTC), CursorCause.KEEP_LAST_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=datetime(2024, 6, 1, tzinfo=UTC),
        limit=-1,
    )


@pytest.mark.asyncio
async def test_keep_last_increase_with_since_sets_sync_to_since(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Increasing keep_last sets sync to since."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.keep_last = 3
    db_feed.total_downloads_internal = 3

    mock_download_db.get_downloads_by_status.return_value = [
        MOCK_ARCHIVED_DOWNLOAD_1,
    ]
    mock_download_db.requeue_downloads.return_value = 1

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=datetime(2024, 6, 1, tzinfo=UTC),
        config_keep_last=5,  # increase
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (datetime(2024, 6, 1, tzinfo=UTC), CursorCause.KEEP_LAST_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=datetime(2024, 6, 1, tzinfo=UTC),
        limit=2,
    )


@pytest.mark.asyncio
async def test_handle_constraint_changes_keep_last_decrease_no_restoration(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
) -> None:
    """Decreasing keep_last should not trigger restoration or change sync."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = None
    db_feed.keep_last = 10
    db_feed.total_downloads_internal = 8

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,  # unchanged
        config_keep_last=5,  # decrease from 10 to 5
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync is None
    mock_download_db.get_downloads_by_status.assert_not_called()


@pytest.mark.asyncio
async def test_keep_last_removed_without_since_sets_sync_to_min(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Removing keep_last with no since set should baseline sync to MIN_SYNC_DATE."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = None
    db_feed.keep_last = 5
    db_feed.total_downloads_internal = 3

    mock_download_db.get_downloads_by_status.return_value = []

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,
        config_keep_last=None,  # removal
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (MIN_SYNC_DATE, CursorCause.KEEP_LAST_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=None,
        limit=-1,
    )


@pytest.mark.asyncio
async def test_keep_last_increase_no_archived_no_since_sets_sync_to_min(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Increasing keep_last with no since and no archived items still baselines sync to MIN."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = None
    db_feed.keep_last = 3
    db_feed.total_downloads_internal = 3

    mock_download_db.get_downloads_by_status.return_value = []

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=None,
        config_keep_last=5,  # increase
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (MIN_SYNC_DATE, CursorCause.KEEP_LAST_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=None,
        limit=2,
    )


@pytest.mark.asyncio
async def test_since_added_under_a_roomy_keep_last_blames_since(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Adding since resets the cursor through keep_last's room, and the cause is since."""
    db_feed = deepcopy(MOCK_FEED)
    db_feed.since = None
    db_feed.keep_last = 10
    db_feed.total_downloads_internal = 3
    mock_download_db.get_downloads_by_status.return_value = []
    since = datetime(2024, 10, 1, tzinfo=UTC)

    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=since,
        config_keep_last=10,
        db_feed=db_feed,
        log_params={"feed_id": FEED_ID},
        run_id=None,
    )

    assert new_sync == (since, CursorCause.SINCE_CHANGED)


@pytest.mark.asyncio
async def test_keep_last_increase_no_archived_with_since_sets_sync_to_since(
    state_reconciler: StateReconciler, mock_download_db: MagicMock
) -> None:
    """Increasing keep_last with since and no archived items baselines sync to since."""
    db_feed = deepcopy(MOCK_FEED)
    since_date = datetime(2024, 6, 1, tzinfo=UTC)
    db_feed.since = since_date
    db_feed.keep_last = 3
    db_feed.total_downloads_internal = 3

    mock_download_db.get_downloads_by_status.return_value = []

    log_params = {"feed_id": FEED_ID}
    new_sync = await state_reconciler._handle_constraint_changes(
        FEED_ID,
        config_since=since_date,
        config_keep_last=5,  # increase
        db_feed=db_feed,
        log_params=log_params,
        run_id=None,
    )

    assert new_sync == (since_date, CursorCause.KEEP_LAST_CHANGED)
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.ARCHIVED,
        feed_id=FEED_ID,
        published_after=since_date,
        limit=2,
    )


# --- Tests for StateReconciler._handle_image_url_changes ---


@pytest.mark.asyncio
async def test_handle_image_url_changes_override_added(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Config provides new image URL override."""
    # Setup existing feed without image override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = None

    # Setup config with new image URL
    config = deepcopy(base_feed_config)
    config.metadata = FeedMetadataOverrides(  # type: ignore # fields default to None
        image_url="https://example.com/new-image.jpg"
    )

    # Setup updated feed with the new URL
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/new-image.jpg"

    mock_image_downloader.download_feed_image_direct.return_value = "jpg"

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result == "jpg"
    mock_image_downloader.download_feed_image_direct.assert_called_once_with(
        FEED_ID, "https://example.com/new-image.jpg"
    )
    mock_image_downloader.download_feed_image_from_source.assert_not_called()


@pytest.mark.asyncio
async def test_handle_image_url_changes_override_changed(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Config changes existing image URL override."""
    # Setup existing feed with old image override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/old-image.jpg"

    # Setup config with different image URL
    config = deepcopy(base_feed_config)
    config.metadata = FeedMetadataOverrides(  # type: ignore # fields default to None
        image_url="https://example.com/new-image.jpg",
    )

    # Setup updated feed with the new URL
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/new-image.jpg"

    mock_image_downloader.download_feed_image_direct.return_value = "jpg"

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result == "jpg"
    mock_image_downloader.download_feed_image_direct.assert_called_once_with(
        FEED_ID, "https://example.com/new-image.jpg"
    )


@pytest.mark.asyncio
async def test_handle_image_url_changes_override_removed_with_natural_url(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Config removes image override, reverting to natural feed image."""
    # Setup existing feed with image override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/override.jpg"

    # Setup config without image URL (None)
    config = deepcopy(base_feed_config)
    config.metadata = None

    # Setup updated feed with natural URL (different from DB override)
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/natural.jpg"

    mock_image_downloader.download_feed_image_from_source.return_value = "jpg"

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result == "jpg"
    mock_image_downloader.download_feed_image_from_source.assert_called_once_with(
        updated_feed, config
    )
    mock_image_downloader.download_feed_image_direct.assert_not_called()


@pytest.mark.asyncio
async def test_handle_image_url_changes_no_change_needed(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """No image URL changes needed."""
    # Setup existing feed with image URL
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/image.jpg"

    # Setup config with same image URL
    config = deepcopy(base_feed_config)
    config.metadata = FeedMetadataOverrides(  # type: ignore # fields default to None
        image_url="https://example.com/image.jpg",
    )

    # Setup updated feed with same URL
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/image.jpg"

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_direct.assert_not_called()
    mock_image_downloader.download_feed_image_from_source.assert_not_called()


@pytest.mark.asyncio
async def test_handle_image_url_changes_override_removed_same_natural_url(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Config removes override but natural URL same as DB - no action needed."""
    # Setup existing feed with image override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/natural.jpg"

    # Setup config without image URL (None)
    config = deepcopy(base_feed_config)
    config.metadata = None

    # Setup updated feed with same natural URL as DB
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/natural.jpg"

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_direct.assert_not_called()
    mock_image_downloader.download_feed_image_from_source.assert_not_called()


@pytest.mark.asyncio
async def test_handle_image_url_changes_direct_download_failure(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Direct image download fails gracefully."""
    # Setup config with new image URL
    config = deepcopy(base_feed_config)
    config.metadata = FeedMetadataOverrides(
        image_url="https://example.com/image.jpg",
        title=None,
        subtitle=None,
        description=None,
        language=None,
        category=None,
        podcast_type=None,
        explicit=None,
        author=None,
        author_email=None,
    )

    db_feed = deepcopy(MOCK_FEED)
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/image.jpg"

    mock_image_downloader.download_feed_image_direct.side_effect = ImageDownloadError(
        "Download failed"
    )

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_direct.assert_called_once()


@pytest.mark.asyncio
async def test_handle_image_url_changes_ytdlp_download_failure(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """yt-dlp image download fails gracefully."""
    # Setup existing feed with override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/override.jpg"

    # Config removes override
    config = deepcopy(base_feed_config)
    config.metadata = None

    # Natural URL is different
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/natural.jpg"

    mock_image_downloader.download_feed_image_from_source.side_effect = (
        ImageDownloadError("yt-dlp failed")
    )

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_from_source.assert_called_once()


@pytest.mark.asyncio
async def test_handle_image_url_changes_direct_download_error(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Direct image download failures bubble up as ImageDownloadError and are handled."""
    # Setup config with new image URL
    image_url = "https://example.com/image.jpg"
    config = deepcopy(base_feed_config)
    config.metadata = FeedMetadataOverrides(  # type: ignore # fields default to None
        image_url=image_url,
    )

    db_feed = deepcopy(MOCK_FEED)
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = image_url

    mock_image_downloader.download_feed_image_direct.side_effect = ImageDownloadError(
        "download failed",
        feed_id=FEED_ID,
        url=image_url,
    )

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_direct.assert_called_once()


@pytest.mark.asyncio
async def test_handle_image_url_changes_ytdlp_download_returns_none(
    state_reconciler: StateReconciler,
    mock_image_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """YT-DLP image download returns None (no image found)."""
    # Setup existing feed with override
    db_feed = deepcopy(MOCK_FEED)
    db_feed.remote_image_url = "https://example.com/override.jpg"

    # Config removes override
    config = deepcopy(base_feed_config)
    config.metadata = None

    # Natural URL is different
    updated_feed = deepcopy(db_feed)
    updated_feed.remote_image_url = "https://example.com/natural.jpg"

    mock_image_downloader.download_feed_image_from_source.return_value = None

    result = await state_reconciler._handle_image_url_changes(
        FEED_ID, config, db_feed, updated_feed
    )

    assert result is None
    mock_image_downloader.download_feed_image_from_source.assert_called_once()


# --- Tests for StateReconciler.reconcile_feed ---


@pytest.mark.asyncio
async def test_reconcile_feed_retires_feed_removed_from_config_once(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
) -> None:
    """A feed absent from the config is retired once; reconciling it again changes nothing."""
    mock_feed_db.get_feeds.return_value = [MOCK_DISABLED_FEED]

    first = await state_reconciler.reconcile_feed(REMOVED_FEED_ID, None)

    mock_feed_db.get_feeds.return_value = [
        MOCK_DISABLED_FEED.model_copy(update={"is_enabled": False})
    ]
    second = await state_reconciler.reconcile_feed(REMOVED_FEED_ID, None)

    assert (first, second) == (
        FeedReconcileOutcome.RETIRED,
        FeedReconcileOutcome.UNCHANGED,
    )
    mock_feed_db.retire_feed.assert_awaited_once_with(REMOVED_FEED_ID, None)


# --- Tests for StateReconciler.reconcile_startup_state ---


@pytest.mark.asyncio
async def test_reconcile_startup_state_all_scenarios(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Full startup reconciliation with new, existing, and removed feeds."""
    # Setup: 1 existing feed, 1 removed feed in DB
    mock_feed_db.get_feeds.return_value = [MOCK_FEED, MOCK_DISABLED_FEED]

    # Setup config: 1 existing feed (updated), 1 new feed
    config_feeds |= {
        FEED_ID: base_feed_config,  # Existing
        NEW_FEED_ID: FeedConfig(
            url=NEW_FEED_URL,
            schedule=TEST_CRON_SCHEDULE,  # type: ignore
            enabled=True,
            keep_last=None,
            since=None,
            yt_args=None,  # type: ignore
            metadata=None,
        ),  # New
    }

    # Mock behaviors
    mock_download_db.count_downloads_by_status.return_value = 0
    mock_download_db.get_downloads_by_status.return_value = []

    def _mock_fetch_playlist_metadata(*, source_url: str, **_: object) -> Feed:
        feed = deepcopy(MOCK_FEED)
        feed.source_url = source_url
        return feed

    mock_ytdlp_wrapper.fetch_playlist_metadata.side_effect = (
        _mock_fetch_playlist_metadata
    )

    # Execute
    ready_feeds = await state_reconciler.reconcile_startup_state()

    # Verify results
    assert set(ready_feeds) == {FEED_ID, NEW_FEED_ID}

    # Verify new feed was inserted
    assert mock_feed_db.upsert_feed.call_count >= 1
    new_feed_call = None
    for call_args in mock_feed_db.upsert_feed.call_args_list:
        feed = call_args[0][0]
        if feed.id == NEW_FEED_ID:
            new_feed_call = feed
            break
    assert new_feed_call is not None
    assert new_feed_call.source_url == NEW_FEED_URL

    # Verify removed feed was retired
    mock_feed_db.retire_feed.assert_awaited_once_with(REMOVED_FEED_ID, None)


@pytest.mark.asyncio
async def test_reconcile_startup_state_database_error(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
) -> None:
    """Database error during startup fetch is fatal."""
    mock_feed_db.get_feeds.side_effect = DatabaseOperationError("DB error")

    with pytest.raises(StateReconciliationError):
        await state_reconciler.reconcile_startup_state()


@pytest.mark.asyncio
async def test_reconcile_startup_state_disabled_feeds_not_ready(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Disabled feeds are not included in ready list."""
    mock_feed_db.get_feeds.return_value = [MOCK_FEED]

    disabled_config = deepcopy(base_feed_config)
    disabled_config.enabled = False

    config_feeds[FEED_ID] = disabled_config

    ready_feeds = await state_reconciler.reconcile_startup_state()

    assert ready_feeds == []


@pytest.mark.asyncio
async def test_reconcile_startup_state_continues_on_individual_errors(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    base_feed_config: FeedConfig,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Individual feed errors don't stop overall reconciliation."""
    mock_feed_db.get_feeds.return_value = []

    # First feed will fail, second should succeed
    config_feeds |= {
        "failing_feed": base_feed_config,
        NEW_FEED_ID: FeedConfig(
            url=NEW_FEED_URL,
            schedule=TEST_CRON_SCHEDULE,  # type: ignore
            enabled=True,
            keep_last=None,
            since=None,
            yt_args=None,  # type: ignore
            metadata=None,
        ),
    }

    # Make first insert fail, second succeed
    mock_feed_db.upsert_feed.side_effect = [
        DatabaseOperationError("Insert failed"),
        None,
    ]

    ready_feeds = await state_reconciler.reconcile_startup_state()

    # Only the successful feed should be ready
    assert ready_feeds == [NEW_FEED_ID]
    assert mock_feed_db.upsert_feed.call_count == 2


@pytest.mark.asyncio
async def test_manual_feed_not_scheduled_but_inserted(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Manual feeds skip discovery and are excluded from scheduler."""
    mock_feed_db.get_feeds.return_value = []
    manual_config = FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(title="Manual Feed"),
    )

    config_feeds["manual"] = manual_config

    ready = await state_reconciler.reconcile_startup_state()

    assert ready == []
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_called()
    inserted_feed = mock_feed_db.upsert_feed.await_args[0][0]
    assert inserted_feed.id == "manual"
    assert inserted_feed.source_type == SourceType.MANUAL
    assert inserted_feed.source_url is None
    assert inserted_feed.title == "Manual Feed"


@pytest.mark.asyncio
async def test_fetch_feed_metadata_manual_skips_discovery(
    state_reconciler: StateReconciler,
    mock_ytdlp_wrapper: MagicMock,
) -> None:
    """Manual feeds synthesize metadata without yt-dlp discovery."""
    manual_config = FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(title="Manual Feed", description="Desc"),
    )

    result = await state_reconciler._fetch_feed_metadata("manual", manual_config, None)

    assert result.source_type == SourceType.MANUAL
    assert result.title == "Manual Feed"
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_called()
    mock_ytdlp_wrapper.fetch_playlist_metadata.assert_not_called()


@pytest.mark.asyncio
async def test_handle_existing_manual_feed_updates_metadata_and_image(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_image_downloader: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
) -> None:
    """Existing manual feeds update metadata and image via overrides."""
    manual_config = FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(
            title="Updated Manual Feed",
            description="Fresh description",
            image_url="https://example.com/manual-new.jpg",
        ),
    )
    db_feed = Feed(
        id="manual",
        title="Old Manual Feed",
        subtitle=None,
        description="Old description",
        language=None,
        author=None,
        # author_email uses default "notifications@thurstons.house"
        remote_image_url="https://example.com/manual-old.jpg",
        image_ext="png",
        is_enabled=True,
        source_type=SourceType.MANUAL,
        source_url=None,
        resolved_url=None,
        last_successful_sync=BASE_TIME,
        since=None,
        keep_last=None,
    )
    mock_image_downloader.download_feed_image_direct.return_value = "jpg"

    result = await state_reconciler._handle_existing_feed(
        "manual", manual_config, db_feed, None
    )

    assert result is True
    mock_image_downloader.download_feed_image_direct.assert_called_once_with(
        "manual", "https://example.com/manual-new.jpg"
    )
    updated_feed = mock_feed_db.upsert_feed.await_args[0][0]
    assert updated_feed.title == "Updated Manual Feed"
    assert updated_feed.description == "Fresh description"
    assert updated_feed.image_ext == "jpg"
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_called()
    mock_ytdlp_wrapper.fetch_playlist_metadata.assert_not_called()


# --- Tests for StateReconciler._handle_transcript_config_changes ---


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_enable_transcripts(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Enabling transcripts triggers download for existing downloads via Downloader."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1, MOCK_DOWNLOADED_DOWNLOAD_2]
    mock_download_db.get_downloads_by_status.return_value = downloads

    # Mock metadata refresh to return transcript source
    refreshed_download_1 = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_1)
    refreshed_download_1.transcript_source = TranscriptSource.CREATOR
    refreshed_download_2 = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_2)
    refreshed_download_2.transcript_source = TranscriptSource.AUTO

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.side_effect = [
        [refreshed_download_1],
        [refreshed_download_2],
    ]

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang=None,
        db_transcript_source_priority=None,
        log_params=log_params,
    )

    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.DOWNLOADED, feed_id=FEED_ID
    )
    assert mock_ytdlp_wrapper.fetch_new_downloads_metadata.await_count == 2
    assert mock_downloader.download_artifacts.await_count == 2
    first_call_args = mock_downloader.download_artifacts.call_args_list[0].args
    assert first_call_args[0].id == MOCK_DOWNLOADED_DOWNLOAD_1.id
    assert first_call_args[0].transcript_source == TranscriptSource.CREATOR
    assert first_call_args[2] == feed_config
    assert first_call_args[3] == DownloadArtifact.TRANSCRIPT
    second_call_args = mock_downloader.download_artifacts.call_args_list[1].args
    assert second_call_args[0].id == MOCK_DOWNLOADED_DOWNLOAD_2.id
    assert second_call_args[0].transcript_source == TranscriptSource.AUTO


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_disable_transcripts(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    mock_file_manager: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Disabling transcripts triggers deletion for existing transcripts."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    mock_download_db.get_downloads_by_status.return_value = downloads

    feed_config = base_feed_config.model_copy(
        update={"transcript_lang": None, "transcript_source_priority": None}
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang="en",
        db_transcript_source_priority=[TranscriptSource.CREATOR],
        log_params=log_params,
    )

    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.DOWNLOADED, feed_id=FEED_ID
    )
    mock_file_manager.delete_transcript.assert_awaited_once_with(
        FEED_ID, "downloaded_3", "en", "vtt"
    )
    mock_download_db.set_transcript_metadata.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="downloaded_3",
        transcript_ext=None,
        transcript_lang=None,
        transcript_source=None,
    )


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_language_change(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    mock_file_manager: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Changing transcript language triggers deletion and re-download via Downloader."""
    download_with_transcript = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT)
    mock_download_db.get_downloads_by_status.return_value = [download_with_transcript]

    refreshed_download = deepcopy(download_with_transcript)
    refreshed_download.transcript_source = TranscriptSource.CREATOR
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [refreshed_download]

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "es",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang="en",
        db_transcript_source_priority=[TranscriptSource.CREATOR],
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once_with(
        FEED_ID, "downloaded_3", "en", "vtt"
    )
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once()
    mock_download_db.set_transcript_metadata.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="downloaded_3",
        transcript_ext=None,
        transcript_lang=None,
        transcript_source=None,
    )
    mock_downloader.download_artifacts.assert_awaited_once()
    dl_arg, feed_arg, cfg_arg, artifact_arg, run_id_arg = (
        mock_downloader.download_artifacts.call_args.args
    )
    assert dl_arg.id == "downloaded_3"
    assert dl_arg.transcript_source == TranscriptSource.CREATOR
    assert cfg_arg == feed_config
    assert artifact_arg == DownloadArtifact.TRANSCRIPT
    assert feed_arg == MOCK_FEED
    assert run_id_arg is None


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_priority_change(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    mock_file_manager: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Changing transcript source priority triggers deletion and re-download via Downloader."""
    download_with_transcript = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT)
    mock_download_db.get_downloads_by_status.return_value = [download_with_transcript]

    refreshed_download = deepcopy(download_with_transcript)
    refreshed_download.transcript_source = TranscriptSource.AUTO
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [refreshed_download]

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.AUTO],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang="en",
        db_transcript_source_priority=[TranscriptSource.CREATOR],
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once()
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once()
    mock_download_db.set_transcript_metadata.assert_awaited_once()
    mock_downloader.download_artifacts.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_no_changes(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """No transcript config changes results in no operations."""
    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang="en",
        db_transcript_source_priority=[TranscriptSource.CREATOR],
        log_params=log_params,
    )

    mock_download_db.get_downloads_by_status.assert_not_called()


@pytest.mark.asyncio
async def test_handle_transcript_config_changes_no_downloads(
    state_reconciler: StateReconciler,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Enabling transcripts with no downloads completes without errors."""
    mock_download_db.get_downloads_by_status.return_value = []
    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._handle_transcript_config_changes(
        feed=MOCK_FEED,
        feed_config=feed_config,
        db_transcript_lang=None,
        db_transcript_source_priority=None,
        log_params=log_params,
    )

    mock_download_db.get_downloads_by_status.assert_awaited_once()
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_not_called()


# --- Tests for StateReconciler._download_transcripts_for_downloads ---


@pytest.mark.asyncio
async def test_download_transcripts_for_downloads_success(
    state_reconciler: StateReconciler,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Transcripts are downloaded via Downloader for downloads without transcripts."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1, MOCK_DOWNLOADED_DOWNLOAD_2]

    # Mock metadata refresh
    refreshed_download_1 = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_1)
    refreshed_download_1.transcript_source = TranscriptSource.CREATOR
    refreshed_download_2 = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_2)
    refreshed_download_2.transcript_source = TranscriptSource.AUTO

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.side_effect = [
        [refreshed_download_1],
        [refreshed_download_2],
    ]

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._download_transcripts_for_downloads(
        feed=MOCK_FEED,
        downloads=downloads,
        feed_config=feed_config,
        log_params=log_params,
    )

    assert mock_ytdlp_wrapper.fetch_new_downloads_metadata.await_count == 2
    assert mock_downloader.download_artifacts.await_count == 2


@pytest.mark.asyncio
async def test_download_transcripts_for_downloads_skips_existing(
    state_reconciler: StateReconciler,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Downloads with existing transcripts are skipped."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._download_transcripts_for_downloads(
        feed=MOCK_FEED,
        downloads=downloads,
        feed_config=feed_config,
        log_params=log_params,
    )

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_not_called()
    mock_downloader.download_artifacts.assert_not_called()


@pytest.mark.asyncio
async def test_download_transcripts_for_downloads_transcript_unavailable(
    state_reconciler: StateReconciler,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Unavailable transcripts are logged and not passed to Downloader."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1]

    # Mock metadata refresh showing no transcript available
    refreshed_download = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_1)
    refreshed_download.transcript_source = TranscriptSource.NOT_AVAILABLE
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [refreshed_download]

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._download_transcripts_for_downloads(
        feed=MOCK_FEED,
        downloads=downloads,
        feed_config=feed_config,
        log_params=log_params,
    )

    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once()
    mock_downloader.download_artifacts.assert_not_called()


@pytest.mark.asyncio
async def test_download_transcripts_for_downloads_download_returns_failure(
    state_reconciler: StateReconciler,
    mock_ytdlp_wrapper: MagicMock,
    mock_downloader: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Failed transcript download from Downloader is handled gracefully."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1]

    # Mock metadata refresh with transcript source
    refreshed_download = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_1)
    refreshed_download.transcript_source = TranscriptSource.CREATOR
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [refreshed_download]
    mock_downloader.download_artifacts.return_value = ArtifactDownloadResult(
        transcript_downloaded=False
    )

    feed_config = base_feed_config.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_source_priority": [TranscriptSource.CREATOR],
        }
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._download_transcripts_for_downloads(
        feed=MOCK_FEED,
        downloads=downloads,
        feed_config=feed_config,
        log_params=log_params,
    )

    mock_downloader.download_artifacts.assert_awaited_once()


# --- Tests for StateReconciler._delete_transcripts_for_downloads ---


@pytest.mark.asyncio
async def test_delete_transcripts_for_downloads_success(
    state_reconciler: StateReconciler,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """Transcripts are deleted successfully."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._delete_transcripts_for_downloads(
        feed_id=FEED_ID,
        downloads=downloads,
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once_with(
        FEED_ID, "downloaded_3", "en", "vtt"
    )
    mock_download_db.set_transcript_metadata.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="downloaded_3",
        transcript_ext=None,
        transcript_lang=None,
        transcript_source=None,
    )


@pytest.mark.asyncio
async def test_delete_transcripts_for_downloads_skips_without_transcript(
    state_reconciler: StateReconciler,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """Downloads without transcripts are skipped."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1]

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._delete_transcripts_for_downloads(
        feed_id=FEED_ID,
        downloads=downloads,
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_not_called()
    mock_download_db.set_transcript_metadata.assert_not_called()


@pytest.mark.asyncio
async def test_delete_transcripts_for_downloads_file_not_found(
    state_reconciler: StateReconciler,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """File not found during deletion is handled gracefully."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    mock_file_manager.delete_transcript.side_effect = FileNotFoundError("Not found")

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._delete_transcripts_for_downloads(
        feed_id=FEED_ID,
        downloads=downloads,
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once()
    # Should still clear metadata even if file not found
    mock_download_db.set_transcript_metadata.assert_awaited_once_with(
        feed_id=FEED_ID,
        download_id="downloaded_3",
        transcript_ext=None,
        transcript_lang=None,
        transcript_source=None,
    )


@pytest.mark.asyncio
async def test_delete_transcripts_for_downloads_file_operation_error(
    state_reconciler: StateReconciler,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """File operation errors during deletion are logged but don't fail."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    mock_file_manager.delete_transcript.side_effect = FileOperationError("IO error")

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._delete_transcripts_for_downloads(
        feed_id=FEED_ID,
        downloads=downloads,
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once()
    # Should still clear metadata even if deletion failed
    mock_download_db.set_transcript_metadata.assert_awaited_once()


@pytest.mark.asyncio
async def test_delete_transcripts_for_downloads_db_error(
    state_reconciler: StateReconciler,
    mock_file_manager: MagicMock,
    mock_download_db: MagicMock,
) -> None:
    """Database errors during metadata clearing are logged but don't fail."""
    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    mock_download_db.set_transcript_metadata.side_effect = DatabaseOperationError(
        "DB error"
    )

    log_params = {"feed_id": FEED_ID}
    await state_reconciler._delete_transcripts_for_downloads(
        feed_id=FEED_ID,
        downloads=downloads,
        log_params=log_params,
    )

    mock_file_manager.delete_transcript.assert_awaited_once()
    mock_download_db.set_transcript_metadata.assert_awaited_once()


# --- Tests for StateReconciler._handle_existing_feed with transcripts ---


@pytest.mark.asyncio
async def test_handle_existing_feed_transcript_lang_added(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Adding transcript_lang to existing feed triggers transcript downloads."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.transcript_lang = None

    config = deepcopy(base_feed_config)
    config.transcript_lang = "en"

    downloads = [MOCK_DOWNLOADED_DOWNLOAD_1]
    mock_download_db.get_downloads_by_status.return_value = downloads

    # Mock metadata refresh
    refreshed_download = deepcopy(MOCK_DOWNLOADED_DOWNLOAD_1)
    refreshed_download.transcript_source = TranscriptSource.CREATOR
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.return_value = [refreshed_download]
    mock_ytdlp_wrapper.download_transcript_only.return_value = "vtt"

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, existing_feed, None
    )

    assert result is True
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.DOWNLOADED, feed_id=FEED_ID
    )
    mock_ytdlp_wrapper.fetch_new_downloads_metadata.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_existing_feed_transcript_lang_removed(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_download_db: MagicMock,
    mock_file_manager: MagicMock,
    base_feed_config: FeedConfig,
) -> None:
    """Removing transcript_lang from existing feed triggers transcript deletions."""
    existing_feed = deepcopy(MOCK_FEED)
    existing_feed.transcript_lang = "en"

    config = deepcopy(base_feed_config)
    config.transcript_lang = None

    downloads = [MOCK_DOWNLOADED_DOWNLOAD_WITH_TRANSCRIPT]
    mock_download_db.get_downloads_by_status.return_value = downloads

    result = await state_reconciler._handle_existing_feed(
        FEED_ID, config, existing_feed, None
    )

    assert result is True
    mock_download_db.get_downloads_by_status.assert_awaited_once_with(
        DownloadStatus.DOWNLOADED, feed_id=FEED_ID
    )
    mock_file_manager.delete_transcript.assert_awaited_once()


# --- Tests for StateReconciler.reconcile_local_state ---


@pytest.mark.asyncio
async def test_reconcile_local_state_retires_removed_and_disables_paused_without_ytdlp(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Local reconciliation handles removed/paused feeds via SQLite with zero yt-dlp calls."""
    active_feed = deepcopy(MOCK_FEED)
    paused_feed = Feed(
        id="paused_feed",
        title="Paused",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://example.com/paused",
        last_successful_sync=BASE_TIME,
        image_ext="jpg",
    )
    removed_feed = deepcopy(MOCK_DISABLED_FEED)
    mock_feed_db.get_feeds.return_value = [active_feed, paused_feed, removed_feed]

    paused_config = deepcopy(base_feed_config)
    paused_config.enabled = False
    manual_config = FeedConfig.model_validate(
        {
            "schedule": "manual",
            "metadata": {"title": "Manual"},
        }
    )

    config_feeds |= {
        FEED_ID: base_feed_config,
        "paused_feed": paused_config,
        "manual_feed": manual_config,
    }

    await state_reconciler.reconcile_local_state()

    mock_feed_db.retire_feed.assert_awaited_once_with(REMOVED_FEED_ID, None)
    mock_feed_db.upsert_feed.assert_awaited_once()
    disabled_arg = mock_feed_db.upsert_feed.call_args.args[0]
    assert disabled_arg.id == "paused_feed"
    assert disabled_arg.is_enabled is False
    assert disabled_arg.image_ext == "jpg"
    mock_ytdlp_wrapper.discover_feed_properties.assert_not_called()
    mock_ytdlp_wrapper.fetch_playlist_metadata.assert_not_called()


@pytest.mark.asyncio
async def test_reconcile_startup_state_continues_after_ytdlp_api_error(
    state_reconciler: StateReconciler,
    mock_feed_db: MagicMock,
    mock_ytdlp_wrapper: MagicMock,
    base_feed_config: FeedConfig,
    config_feeds: dict[str, FeedConfig],
) -> None:
    """Transient YtdlpApiError on one feed does not abort reconciling remaining feeds."""
    mock_feed_db.get_feeds.return_value = []

    second_config = deepcopy(base_feed_config)
    second_config.url = NEW_FEED_URL

    async def discover_side_effect(
        feed_id: str, url: str, _cookies_path: object
    ) -> tuple[SourceType, str]:
        if feed_id == "failing_feed":
            raise YtdlpApiError("YouTube 429", feed_id=feed_id, url=url)
        return SourceType.CHANNEL, url

    mock_ytdlp_wrapper.discover_feed_properties.side_effect = discover_side_effect
    mock_ytdlp_wrapper.fetch_playlist_metadata.return_value = deepcopy(MOCK_FEED)

    config_feeds |= {
        "failing_feed": base_feed_config,
        NEW_FEED_ID: second_config,
    }

    ready = await state_reconciler.reconcile_startup_state()

    assert ready == [NEW_FEED_ID]
