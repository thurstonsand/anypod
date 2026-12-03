# pyright: reportPrivateUsage=false

"""Tests for the FeedDatabase and Feed model functionality."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path
import time

from helpers.alembic import run_migrations
from helpers.downloads import seed_download
from helpers.voices import recognised_as, stored_prints
import pytest
import pytest_asyncio
from sqlmodel import col, select

from anypod.config.types import PodcastCategories
from anypod.db import (
    ClipDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
)
from anypod.db.layer_db import EpisodeVoice
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    AS_TRANSCRIBED,
    Clip,
    ClipCaptions,
    ClipStatus,
    CursorCause,
    Download,
    DownloadStatus,
    EpisodeFix,
    EventType,
    Feed,
    PassageMove,
    RememberedSpelling,
    SourceType,
    Speaker,
)
from anypod.exceptions import DatabaseOperationError, FeedNotFoundError
from anypod.transcripts.voices import encode

# --- Fixtures ---


@pytest_asyncio.fixture
async def db_core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a SqlalchemyCore instance for testing."""
    # Run Alembic migrations to set up the database schema
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)

    # Create SqlalchemyCore instance
    core = SqlalchemyCore(tmp_path)
    yield core
    await core.close()


@pytest_asyncio.fixture
async def feed_db(db_core: SqlalchemyCore) -> FeedDatabase:
    """Provides a FeedDatabase instance for testing."""
    return FeedDatabase(db_core)


@pytest_asyncio.fixture
async def download_db(db_core: SqlalchemyCore) -> DownloadDatabase:
    """Provides a DownloadDatabase instance for testing."""
    return DownloadDatabase(db_core)


@pytest_asyncio.fixture
async def clip_db(db_core: SqlalchemyCore) -> ClipDatabase:
    """Provides a ClipDatabase instance for testing."""
    return ClipDatabase(db_core)


@pytest_asyncio.fixture
async def event_db(db_core: SqlalchemyCore) -> EventDatabase:
    """Provides an EventDatabase over the test database."""
    return EventDatabase(db_core)


@pytest.fixture
def sample_feed() -> Feed:
    """Provides a sample Feed instance for testing."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    return Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://www.youtube.com/@testchannel",
        created_at=base_time,
        updated_at=base_time,
        last_successful_sync=base_time + timedelta(hours=1),
        last_rss_generation=base_time + timedelta(hours=2),
        last_failed_sync=None,
        consecutive_failures=0,
        title="Test Feed Title",
        subtitle="Test Feed Subtitle",
        description="Test feed description",
        language="en",
        author="Test Author",
        remote_image_url="https://example.com/image.jpg",
        category=PodcastCategories("Technology"),
        explicit=True,
    )


@pytest.fixture
def minimal_feed() -> Feed:
    """Provides a minimal Feed instance with only required fields."""
    return Feed(
        id="minimal_feed",
        is_enabled=False,
        source_type=SourceType.SINGLE_VIDEO,
        source_url="https://www.youtube.com/watch?v=test123",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
        # All optional fields use defaults
    )


@pytest.fixture
def sample_downloads() -> list[Download]:
    """Provides sample Download instances for testing."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    return [
        Download(
            feed_id="test_feed",
            id="download1",
            source_url="https://www.youtube.com/watch?v=test1",
            title="Test Download 1",
            published=base_time,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=60,
            status=DownloadStatus.DOWNLOADED,
        ),
        Download(
            feed_id="test_feed",
            id="download2",
            source_url="https://www.youtube.com/watch?v=test2",
            title="Test Download 2",
            published=base_time + timedelta(hours=1),
            ext="mp4",
            mime_type="video/mp4",
            filesize=2048,
            duration=120,
            status=DownloadStatus.DOWNLOADED,
        ),
        Download(
            feed_id="test_feed",
            id="download3",
            source_url="https://www.youtube.com/watch?v=test3",
            title="Test Download 3",
            published=base_time + timedelta(hours=2),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1536,
            duration=90,
            status=DownloadStatus.QUEUED,
        ),
    ]


# --- Tests for FeedDatabase schema initialization ---


@pytest.mark.asyncio
async def test_feed_db_initialization_and_schema(feed_db: FeedDatabase):
    """Test that the schema (tables) is created upon initialization."""
    # The schema should already be created by the db_core fixture
    # Just verify we can interact with the database
    feeds = await feed_db.get_feeds()
    assert isinstance(feeds, list)
    assert len(feeds) == 0  # Should be empty initially


# --- Tests for FeedDatabase.upsert_feed ---


@pytest.mark.asyncio
async def test_upsert_and_get_feed(feed_db: FeedDatabase, sample_feed: Feed):
    """Test adding a new feed and then retrieving it."""
    await feed_db.upsert_feed(sample_feed)

    retrieved_feed = await feed_db.get_feed_by_id(sample_feed.id)

    assert retrieved_feed is not None, "Feed should be found in DB"
    assert retrieved_feed.id == sample_feed.id
    assert retrieved_feed.is_enabled == sample_feed.is_enabled
    assert retrieved_feed.source_type == sample_feed.source_type
    assert retrieved_feed.title == sample_feed.title
    assert retrieved_feed.subtitle == sample_feed.subtitle
    assert retrieved_feed.description == sample_feed.description
    assert retrieved_feed.language == sample_feed.language
    assert retrieved_feed.author == sample_feed.author
    assert retrieved_feed.remote_image_url == sample_feed.remote_image_url
    assert str(retrieved_feed.category) == str(sample_feed.category)
    assert str(retrieved_feed.explicit) == str(sample_feed.explicit)
    assert retrieved_feed.consecutive_failures == sample_feed.consecutive_failures


@pytest.mark.asyncio
async def test_upsert_feed_updates_existing(feed_db: FeedDatabase, sample_feed: Feed):
    """Test that upsert_feed updates an existing feed instead of raising an error."""
    # Add initial feed
    await feed_db.upsert_feed(sample_feed)

    # Create a modified version with the same id
    modified_feed = Feed(
        id=sample_feed.id,
        is_enabled=False,  # Changed
        source_type=SourceType.PLAYLIST,  # Changed
        source_url="https://www.youtube.com/playlist?list=PLupdated",  # Changed
        last_successful_sync=sample_feed.last_successful_sync,
        title="Updated Feed Title",  # Changed
        subtitle="Updated Subtitle",  # Changed
        description="Updated description",  # Changed
        language="es",  # Changed
        author="Updated Author",  # Changed
        remote_image_url="https://example.com/updated.jpg",  # Changed
        category=PodcastCategories("Business"),  # Changed
        explicit=True,  # Changed
        consecutive_failures=2,  # Changed
    )

    # Perform upsert with the modified feed
    await feed_db.upsert_feed(modified_feed)  # Should not raise IntegrityError

    # Retrieve and verify
    retrieved_feed = await feed_db.get_feed_by_id(sample_feed.id)

    assert retrieved_feed is not None, "Feed should still be found"
    assert retrieved_feed.id == modified_feed.id
    assert retrieved_feed.is_enabled == modified_feed.is_enabled
    assert retrieved_feed.source_type == modified_feed.source_type
    assert retrieved_feed.title == modified_feed.title
    assert retrieved_feed.subtitle == modified_feed.subtitle
    assert retrieved_feed.description == modified_feed.description
    assert retrieved_feed.language == modified_feed.language
    assert retrieved_feed.author == modified_feed.author
    assert retrieved_feed.remote_image_url == modified_feed.remote_image_url
    assert str(retrieved_feed.category) == str(modified_feed.category)
    assert str(retrieved_feed.explicit) == str(modified_feed.explicit)
    assert retrieved_feed.consecutive_failures == modified_feed.consecutive_failures


@pytest.mark.asyncio
async def test_upsert_feed_with_none_timestamps(
    feed_db: FeedDatabase, minimal_feed: Feed
):
    """Test that database defaults are applied when created_at/updated_at are None."""
    # Insert the feed with no timestamps
    await feed_db.upsert_feed(minimal_feed)

    # Retrieve and verify timestamps were set by database
    retrieved = await feed_db.get_feed_by_id(minimal_feed.id)

    assert retrieved.created_at is not None, (
        "created_at should be set by database default"
    )
    assert retrieved.updated_at is not None, (
        "updated_at should be set by database default"
    )

    # Verify the timestamps are reasonable (within a few seconds of now)
    current_time = datetime.now(UTC)
    time_diff_created = abs((current_time - retrieved.created_at).total_seconds())
    time_diff_updated = abs((current_time - retrieved.updated_at).total_seconds())

    assert time_diff_created < 5, "created_at should be close to current time"
    assert time_diff_updated < 5, "updated_at should be close to current time"


@pytest.mark.asyncio
async def test_upsert_feed_that_moves_the_cursor_records_its_cause(
    feed_db: FeedDatabase, event_db: EventDatabase, sample_feed: Feed
):
    """An update that moves an existing feed's cursor writes cursor_moved with its cause."""
    sample_feed.last_successful_sync = datetime(2026, 11, 29, 4, tzinfo=UTC)
    await feed_db.upsert_feed(sample_feed)
    reset = sample_feed.model_copy(
        update={"last_successful_sync": datetime(2026, 1, 1, tzinfo=UTC)}
    )

    await feed_db.upsert_feed(reset, CursorCause.URL_CHANGED, "run_apply")

    assert (
        await feed_db.get_feed_by_id(sample_feed.id)
    ).last_successful_sync == datetime(2026, 1, 1, tzinfo=UTC)
    events, _ = await event_db.list_events(
        feed_id=sample_feed.id,
        download_id=None,
        run_id=None,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    assert [(e.type, e.run_id, e.detail) for e in events] == [
        (
            EventType.CURSOR_MOVED,
            "run_apply",
            {
                "from": "2026-11-29T04:00:00+00:00",
                "to": "2026-01-01T00:00:00+00:00",
                "cause": "url_changed",
            },
        )
    ]


@pytest.mark.asyncio
async def test_upsert_feed_refuses_to_move_the_cursor_without_a_cause(
    feed_db: FeedDatabase, sample_feed: Feed
):
    """An update that moves the cursor without saying why changes nothing."""
    sample_feed.last_successful_sync = datetime(2026, 11, 29, 4, tzinfo=UTC)
    await feed_db.upsert_feed(sample_feed)
    reset = sample_feed.model_copy(
        update={"last_successful_sync": datetime(2026, 1, 1, tzinfo=UTC)}
    )

    with pytest.raises(DatabaseOperationError):
        await feed_db.upsert_feed(reset)

    assert (
        await feed_db.get_feed_by_id(sample_feed.id)
    ).last_successful_sync == datetime(2026, 11, 29, 4, tzinfo=UTC)


# --- Tests for FeedDatabase.purge_feed ---


@pytest.mark.asyncio
async def test_purge_feed_leaves_only_feed_purged_and_spares_other_feeds(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    event_db: EventDatabase,
    clip_db: ClipDatabase,
    db_core: SqlalchemyCore,
    sample_feed: Feed,
    minimal_feed: Feed,
    sample_downloads: list[Download],
):
    """A purge deletes the feed's row, downloads, clips, events and layers; another feed's stay."""
    await feed_db.upsert_feed(sample_feed)
    await feed_db.upsert_feed(minimal_feed)
    for download in sample_downloads:
        await seed_download(download_db, download)
    kept = sample_downloads[0].model_copy(update={"feed_id": minimal_feed.id})
    await seed_download(download_db, kept)
    for feed in (sample_feed, minimal_feed):
        await event_db.record(EventType.SEEN, feed.id, "Seen in the source.")
        await clip_db.add_clip(
            Clip(
                id=f"clip-{feed.id}",
                feed_id=feed.id,
                download_id=kept.id,
                asked_start=1,
                asked_end=2,
                asked_captions=None,
                start=1,
                end=2,
                title="A clip",
                audio_only=False,
                captions=ClipCaptions.NONE,
                video=True,
                ext="mp4",
                status=ClipStatus.READY,
                created_at=datetime(2026, 12, 1, tzinfo=UTC),
                last_opened_at=datetime(2026, 12, 1, tzinfo=UTC),
            )
        )

    layer_db = LayerDatabase(db_core)
    await layer_db.record_voices(
        sample_feed.id,
        kept.id,
        recognised_as([EpisodeVoice("v1", encode([1.0]), None, None)]),
    )
    await layer_db.record_voices(
        sample_feed.id,
        "other",
        recognised_as([EpisodeVoice("v1", encode([0.5]), None, None)]),
    )
    await layer_db.record_voices(
        minimal_feed.id,
        kept.id,
        recognised_as([EpisodeVoice("v2", encode([0.5]), None, None)]),
    )
    spared = (await layer_db.episode_speakers(minimal_feed.id, kept.id)).printed["v2"][
        0
    ]
    async with db_core.session() as session:
        session.add(
            RememberedSpelling(
                feed_id=sample_feed.id,
                wrong="c",
                wrong_key="c",
                right="d",
                download_id=kept.id,
                batch=None,
                created_at=datetime(2026, 12, 1, tzinfo=UTC),
            )
        )
        session.add(
            EpisodeFix(
                feed_id=sample_feed.id,
                download_id=kept.id,
                batch=0,
                wrong="a",
                right="b",
                by_owner=False,
            )
        )
        session.add(
            PassageMove(
                feed_id=sample_feed.id,
                download_id=kept.id,
                first_word=0,
                last_word=0,
                label="v1",
                transcript="t",
            )
        )
        await session.commit()

    deleted = await feed_db.purge_feed(sample_feed.id, 7, "run_purge")
    again = await feed_db.purge_feed(sample_feed.id, 0, "run_again")

    assert (deleted, again) == (3, 0)
    assert [feed.id for feed in await feed_db.get_feeds()] == [minimal_feed.id]
    assert (
        await download_db.get_download_by_id(minimal_feed.id, kept.id)
    ).id == kept.id
    events, _ = await event_db.list_events(
        feed_id=None,
        download_id=None,
        run_id=None,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=50,
    )
    assert sorted(
        (e.feed_id, e.type, e.run_id) for e in events if e.feed_id == sample_feed.id
    ) == [(sample_feed.id, EventType.FEED_PURGED, "run_again")]
    assert [e.type for e in events if e.feed_id == minimal_feed.id] == [EventType.SEEN]
    assert await clip_db.get_clip(f"clip-{sample_feed.id}") is None
    assert await clip_db.get_clip(f"clip-{minimal_feed.id}") is not None
    assert await layer_db.layers([(sample_feed.id, kept.id)]) == {
        (sample_feed.id, kept.id): AS_TRANSCRIBED
    }
    assert [speaker for speaker, _ in await stored_prints(db_core)] == [spared]
    async with db_core.session() as session:
        assert (await session.execute(select(col(Speaker.id)))).scalars().all() == [
            spared
        ]


# --- Tests for FeedDatabase.get_feed_by_id ---


@pytest.mark.asyncio
async def test_get_feed_by_id_not_found(feed_db: FeedDatabase):
    """Test that get_feed_by_id raises FeedNotFoundError for non-existent feed."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.get_feed_by_id("non_existent_feed")

    assert exc_info.value.feed_id == "non_existent_feed"


# --- Tests for FeedDatabase.get_feeds ---


@pytest.mark.asyncio
async def test_get_feeds_all_and_filtered(feed_db: FeedDatabase):
    """Test getting all feeds and filtering by enabled status."""
    # Create test feeds
    feed1 = Feed(
        id="feed1",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://www.youtube.com/@channel1",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
    )
    feed2 = Feed(
        id="feed2",
        is_enabled=False,
        source_type=SourceType.PLAYLIST,
        source_url="https://www.youtube.com/playlist?list=PLfeed2",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
    )
    feed3 = Feed(
        id="feed3",
        is_enabled=True,
        source_type=SourceType.SINGLE_VIDEO,
        source_url="https://www.youtube.com/watch?v=feed3",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
    )

    # Insert feeds
    for feed in [feed1, feed2, feed3]:
        await feed_db.upsert_feed(feed)

    # Test get all feeds
    all_feeds = await feed_db.get_feeds()
    assert len(all_feeds) == 3
    feed_ids = [f.id for f in all_feeds]
    assert "feed1" in feed_ids
    assert "feed2" in feed_ids
    assert "feed3" in feed_ids
    # Test ordering (should be by id ASC)
    assert feed_ids == ["feed1", "feed2", "feed3"]

    # Test get enabled feeds only
    enabled_feeds = await feed_db.get_feeds(enabled=True)
    assert len(enabled_feeds) == 2
    enabled_ids = [f.id for f in enabled_feeds]
    assert "feed1" in enabled_ids
    assert "feed3" in enabled_ids
    assert "feed2" not in enabled_ids

    # Test get disabled feeds only
    disabled_feeds = await feed_db.get_feeds(enabled=False)
    assert len(disabled_feeds) == 1
    assert disabled_feeds[0].id == "feed2"


# --- Tests for FeedDatabase.mark_sync_success ---


@pytest.mark.asyncio
async def test_mark_sync_success(
    feed_db: FeedDatabase, event_db: EventDatabase, sample_feed: Feed
):
    """A successful sync moves the cursor and resets failures; a move to another day is recorded."""
    sample_feed.consecutive_failures = 3
    sample_feed.last_successful_sync = datetime(2026, 11, 20, 4, tzinfo=UTC)
    await feed_db.upsert_feed(sample_feed)

    await feed_db.mark_sync_success(
        sample_feed.id, datetime(2026, 11, 29, 4, tzinfo=UTC), "run_1"
    )
    await feed_db.mark_sync_success(
        sample_feed.id, datetime(2026, 11, 29, 9, tzinfo=UTC), "run_2"
    )

    updated_feed = await feed_db.get_feed_by_id(sample_feed.id)
    assert updated_feed.last_successful_sync == datetime(2026, 11, 29, 9, tzinfo=UTC)
    assert updated_feed.consecutive_failures == 0
    events, _ = await event_db.list_events(
        feed_id=sample_feed.id,
        download_id=None,
        run_id=None,
        query=None,
        types=[EventType.CURSOR_MOVED],
        since=None,
        until=None,
        limit=10,
    )
    assert [(e.run_id, e.detail) for e in events] == [
        (
            "run_1",
            {
                "from": "2026-11-20T04:00:00+00:00",
                "to": "2026-11-29T04:00:00+00:00",
                "cause": "sync",
            },
        )
    ]


@pytest.mark.asyncio
async def test_mark_sync_success_not_found(feed_db: FeedDatabase):
    """Test marking sync success for non-existent feed."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.mark_sync_success("non_existent_feed", datetime.now(UTC), None)

    assert exc_info.value.feed_id == "non_existent_feed"


@pytest.mark.asyncio
async def test_rewind_sync_cursor_records_the_rewind(
    feed_db: FeedDatabase, event_db: EventDatabase, sample_feed: Feed
):
    """Rewinding the cursor records where it moved from and to."""
    sample_feed.last_successful_sync = datetime(2026, 11, 29, 4, tzinfo=UTC)
    await feed_db.upsert_feed(sample_feed)

    await feed_db.rewind_sync_cursor(
        sample_feed.id, datetime(2026, 11, 5, tzinfo=UTC), "run_2"
    )

    events, _ = await event_db.list_events(
        feed_id=sample_feed.id,
        download_id=None,
        run_id="run_2",
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    assert [
        (e.type, e.detail["from"], e.detail["to"], e.detail["cause"]) for e in events
    ] == [
        (
            EventType.CURSOR_MOVED,
            "2026-11-29T04:00:00+00:00",
            "2026-11-05T00:00:00+00:00",
            "rewind",
        )
    ]


# --- Tests for FeedDatabase.mark_sync_failure ---


@pytest.mark.asyncio
async def test_mark_sync_failure(feed_db: FeedDatabase, sample_feed: Feed):
    """Test marking a feed sync as failed."""
    # Set up feed with no previous failures
    sample_feed.consecutive_failures = 0
    await feed_db.upsert_feed(sample_feed)

    # Mark first failure
    await feed_db.mark_sync_failure(sample_feed.id)

    # Verify changes
    updated_feed = await feed_db.get_feed_by_id(sample_feed.id)
    assert updated_feed.last_failed_sync is not None
    assert updated_feed.consecutive_failures == 1

    # Mark second failure
    await feed_db.mark_sync_failure(sample_feed.id)

    # Verify consecutive failures incremented
    updated_feed2 = await feed_db.get_feed_by_id(sample_feed.id)
    assert updated_feed2.consecutive_failures == 2


@pytest.mark.asyncio
async def test_mark_sync_failure_not_found(feed_db: FeedDatabase):
    """Test marking sync failure for non-existent feed."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.mark_sync_failure("non_existent_feed")

    assert exc_info.value.feed_id == "non_existent_feed"


# --- Tests for FeedDatabase.mark_rss_generated ---


@pytest.mark.asyncio
async def test_mark_rss_generated(feed_db: FeedDatabase, sample_feed: Feed):
    """Test marking RSS generation for a feed."""
    # Set up feed with initial values
    await feed_db.upsert_feed(sample_feed)

    # Mark RSS generated
    await feed_db.mark_rss_generated(sample_feed.id)

    # Verify changes
    updated_feed = await feed_db.get_feed_by_id(sample_feed.id)
    assert updated_feed.last_rss_generation is not None

    # Verify timestamp is recent
    current_time = datetime.now(UTC)
    time_diff = abs((current_time - updated_feed.last_rss_generation).total_seconds())
    assert time_diff < 5, "last_rss_generation should be close to current time"


@pytest.mark.asyncio
async def test_mark_rss_generated_not_found(feed_db: FeedDatabase):
    """Test marking RSS generated for non-existent feed."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.mark_rss_generated("non_existent_feed")

    assert exc_info.value.feed_id == "non_existent_feed"


# --- Tests for FeedDatabase.retire_feed ---


@pytest.mark.asyncio
async def test_retire_feed_disables_it_and_records_feed_retired(
    feed_db: FeedDatabase, event_db: EventDatabase, sample_feed: Feed
):
    """Retiring disables the feed and its transcription, keeps its artwork, and writes feed_retired.

    With ``transcribe`` off, a config that restores the feed with it on turns
    it on, which queues the feed's episodes.
    """
    sample_feed.is_enabled = True
    sample_feed.image_ext = "jpg"
    sample_feed.transcribe = True
    await feed_db.upsert_feed(sample_feed)

    await feed_db.retire_feed(sample_feed.id, "run_apply")

    retired = await feed_db.get_feed_by_id(sample_feed.id)
    assert (retired.is_enabled, retired.transcribe, retired.image_ext) == (
        False,
        False,
        "jpg",
    )
    events, _ = await event_db.list_events(
        feed_id=sample_feed.id,
        download_id=None,
        run_id=None,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    assert [(e.type, e.run_id) for e in events] == [
        (EventType.FEED_RETIRED, "run_apply")
    ]


@pytest.mark.asyncio
async def test_retire_feed_not_found(feed_db: FeedDatabase):
    """Retiring a feed the database does not have raises FeedNotFoundError."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.retire_feed("non_existent_feed", None)

    assert exc_info.value.feed_id == "non_existent_feed"


# --- Tests for FeedDatabase.update_feed_metadata ---


@pytest.mark.asyncio
async def test_update_feed_metadata(feed_db: FeedDatabase, sample_feed: Feed):
    """Test updating feed metadata fields."""
    await feed_db.upsert_feed(sample_feed)

    new_title = "New Title"
    new_description = "New Description"
    new_language = "de"
    new_category = PodcastCategories("News")
    new_explicit = True

    # Update some metadata fields
    await feed_db.update_feed_metadata(
        sample_feed.id,
        title=new_title,
        description=new_description,
        language=new_language,
        category=new_category,
        explicit=new_explicit,
    )

    # Verify changes
    updated_feed = await feed_db.get_feed_by_id(sample_feed.id)
    assert updated_feed.title == new_title
    assert updated_feed.description == new_description
    assert updated_feed.language == new_language
    assert updated_feed.category == new_category
    assert updated_feed.explicit == new_explicit
    # Other fields should be unchanged
    assert updated_feed.subtitle == sample_feed.subtitle
    assert updated_feed.author == sample_feed.author
    assert updated_feed.remote_image_url == sample_feed.remote_image_url


@pytest.mark.asyncio
async def test_update_feed_metadata_no_op(feed_db: FeedDatabase, sample_feed: Feed):
    """Test that update_feed_metadata is no-op when all fields are None."""
    await feed_db.upsert_feed(sample_feed)

    # Get initial updated_at timestamp
    initial_feed = await feed_db.get_feed_by_id(sample_feed.id)
    initial_updated_at = initial_feed.updated_at

    # Call update with all None values
    await feed_db.update_feed_metadata(sample_feed.id)

    # Should be no change
    final_feed = await feed_db.get_feed_by_id(sample_feed.id)
    assert final_feed.title == sample_feed.title
    assert final_feed.subtitle == sample_feed.subtitle
    # updated_at should be unchanged since no actual update occurred
    assert final_feed.updated_at == initial_updated_at


@pytest.mark.asyncio
async def test_update_feed_metadata_not_found(feed_db: FeedDatabase):
    """Test updating metadata for non-existent feed."""
    with pytest.raises(FeedNotFoundError) as exc_info:
        await feed_db.update_feed_metadata("non_existent_feed", title="New Title")

    assert exc_info.value.feed_id == "non_existent_feed"


# --- Tests for FeedDatabase timestamp updates ---


@pytest.mark.asyncio
async def test_database_update_timestamp(feed_db: FeedDatabase, sample_feed: Feed):
    """Test that database correctly updates timestamps."""
    # Insert feed
    await feed_db.upsert_feed(sample_feed)

    # Get initial timestamp
    initial_feed = await feed_db.get_feed_by_id(sample_feed.id)
    initial_updated_at = initial_feed.updated_at
    assert initial_updated_at is not None

    # Wait a moment to ensure timestamp differences
    time.sleep(0.1)

    # Update the feed to trigger the updated_at change
    await feed_db.update_feed_metadata(sample_feed.id, title="Trigger Updated Title")

    # Check that updated_at was changed
    after_update = await feed_db.get_feed_by_id(sample_feed.id)
    assert after_update.updated_at is not None
    assert after_update.updated_at != initial_updated_at
    assert after_update.updated_at.tzinfo == UTC
    assert after_update.updated_at > initial_updated_at


# --- Tests for Feed.total_downloads property ---


@pytest.mark.asyncio
async def test_total_downloads_property(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    sample_feed: Feed,
    sample_downloads: list[Download],
):
    """Test that the total_downloads property correctly counts downloaded items."""
    # Insert the feed
    await feed_db.upsert_feed(sample_feed)

    # Insert sample downloads
    for download in sample_downloads:
        await seed_download(download_db, download)

    # Retrieve the feed and check total_downloads
    retrieved_feed = await feed_db.get_feed_by_id(sample_feed.id)

    # Should only count DOWNLOADED status downloads (2 out of 3)
    assert retrieved_feed.total_downloads == 2


@pytest.mark.asyncio
async def test_total_downloads_property_skip_downloads(
    feed_db: FeedDatabase, sample_feed: Feed
):
    """Test that the total_downloads property returns 0 when no downloads exist."""
    # Insert the feed
    await feed_db.upsert_feed(sample_feed)

    # Retrieve the feed and check total_downloads
    retrieved_feed = await feed_db.get_feed_by_id(sample_feed.id)

    # Should be 0 when no downloads exist
    assert retrieved_feed.total_downloads == 0


@pytest.mark.asyncio
async def test_total_downloads_property_mixed_statuses(
    feed_db: FeedDatabase, download_db: DownloadDatabase, sample_feed: Feed
):
    """Test that the total_downloads property only counts DOWNLOADED status."""
    # Insert the feed
    await feed_db.upsert_feed(sample_feed)

    # Create downloads with different statuses
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    downloads = [
        Download(
            feed_id="test_feed",
            id="downloaded1",
            source_url="https://www.youtube.com/watch?v=test1",
            title="Downloaded 1",
            published=base_time,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=60,
            status=DownloadStatus.DOWNLOADED,
        ),
        Download(
            feed_id="test_feed",
            id="downloaded2",
            source_url="https://www.youtube.com/watch?v=test2",
            title="Downloaded 2",
            published=base_time + timedelta(hours=1),
            ext="mp4",
            mime_type="video/mp4",
            filesize=2048,
            duration=120,
            status=DownloadStatus.DOWNLOADED,
        ),
        Download(
            feed_id="test_feed",
            id="queued1",
            source_url="https://www.youtube.com/watch?v=test3",
            title="Queued 1",
            published=base_time + timedelta(hours=2),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1536,
            duration=90,
            status=DownloadStatus.QUEUED,
        ),
        Download(
            feed_id="test_feed",
            id="error1",
            source_url="https://www.youtube.com/watch?v=test4",
            title="Error 1",
            published=base_time + timedelta(hours=3),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1200,
            duration=75,
            status=DownloadStatus.ERROR,
        ),
        Download(
            feed_id="test_feed",
            id="upcoming1",
            source_url="https://www.youtube.com/watch?v=test5",
            title="Upcoming 1",
            published=base_time + timedelta(hours=4),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1800,
            duration=105,
            status=DownloadStatus.UPCOMING,
        ),
    ]

    # Insert all downloads
    for download in downloads:
        await seed_download(download_db, download)

    # Retrieve the feed and check total_downloads
    retrieved_feed = await feed_db.get_feed_by_id(sample_feed.id)

    # Should only count the 2 DOWNLOADED status downloads
    assert retrieved_feed.total_downloads == 2
