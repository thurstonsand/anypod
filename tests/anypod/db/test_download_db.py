# pyright: reportPrivateUsage=false

"""Tests for the DownloadDatabase and Download model functionality."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
import inspect
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

from helpers.alembic import run_migrations
from helpers.downloads import queue_untranscribed, seed_download
from helpers.voices import recognised_as, stored_prints, voiceprint
import pytest
import pytest_asyncio
from sqlalchemy import update
from sqlmodel import col

from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase, events
from anypod.db.layer_db import EpisodeVoice
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    ArchiveRule,
    Chapter,
    Download,
    DownloadStatus,
    EventType,
    Feed,
    QueueCause,
    ShownStatus,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    DatabaseOperationError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    RSSGenerationError,
)
from anypod.transcripts.voices import encode

# --- Fixtures ---


@pytest_asyncio.fixture
async def db_core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a SqlalchemyCore instance for testing."""
    # Run Alembic migrations to set up the database schema
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)

    # Create SqlalchemyCore instance
    core = SqlalchemyCore(db_dir=tmp_path)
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
async def test_feed(feed_db: FeedDatabase) -> Feed:
    """Provides a test feed that sample downloads can reference."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="http://example.com/channel",
        last_successful_sync=base_time,
        transcribe=True,
    )
    await feed_db.upsert_feed(feed)
    return feed


@pytest.fixture
def sample_download_queued(test_feed: Feed) -> Download:
    """Provides a sample Download instance for adding to the DB."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    return Download(
        feed_id=test_feed.id,
        id="test_id_1",
        source_url="http://example.com/video1",
        title="Test Video 1",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        duration=120,
        status=DownloadStatus.QUEUED,
        remote_thumbnail_url="http://example.com/thumb1.jpg",
        description="Test video description",
        filesize=0,  # 0 for queued items
        retries=0,
        last_error=None,
    )


@pytest.fixture
def sample_download_upcoming(test_feed: Feed) -> Download:
    """Provides a sample Download instance with UPCOMING status for testing."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    return Download(
        feed_id=test_feed.id,
        id="test_id_upcoming",
        source_url="http://example.com/video_upcoming",
        title="Test Video Upcoming",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        duration=120,
        status=DownloadStatus.UPCOMING,
        remote_thumbnail_url="http://example.com/thumb_upcoming.jpg",
        description="Upcoming video description",
        filesize=0,
        retries=0,
        last_error=None,
    )


# --- Tests ---


@pytest.mark.asyncio
async def test_add_and_get_download(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Test adding a new download and then retrieving it."""
    await seed_download(download_db, sample_download_queued)

    retrieved_download = await download_db.get_download_by_id(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
    )

    assert retrieved_download is not None, "Download should be found in DB"
    assert retrieved_download.feed_id == sample_download_queued.feed_id
    assert retrieved_download.id == sample_download_queued.id
    assert retrieved_download.title == sample_download_queued.title
    assert retrieved_download.published == sample_download_queued.published
    assert retrieved_download.ext == sample_download_queued.ext
    assert retrieved_download.duration == sample_download_queued.duration
    assert (
        retrieved_download.remote_thumbnail_url
        == sample_download_queued.remote_thumbnail_url
    )
    assert retrieved_download.status == sample_download_queued.status
    assert retrieved_download.retries == 0, (
        "Retries should be 0 for a new download from fixture"
    )
    assert retrieved_download.last_error is None, (
        "Last_error should be None for a new download from fixture"
    )


@pytest.mark.asyncio
async def test_upsert_download_updates_existing(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Test that upsert_download updates an existing download instead of raising an error."""
    # Add initial download
    await seed_download(download_db, sample_download_queued)

    # Create a modified version with the same (feed, id)
    modified_download = Download(
        feed_id=sample_download_queued.feed_id,
        id=sample_download_queued.id,
        source_url="http://example.com/video/v123_updated",
        title="Updated Test Video Title",
        published=sample_download_queued.published + timedelta(hours=1),
        ext="mkv",  # Changed ext
        mime_type="video/x-matroska",  # Changed mime_type
        duration=150,  # Changed duration
        remote_thumbnail_url="http://example.com/thumb/v123_updated.jpg",
        description="Updated description",
        filesize=4096,  # Changed filesize
        status=DownloadStatus.DOWNLOADED,  # Changed status
        retries=1,  # Changed retries
        last_error="An old error",  # Changed last_error
    )

    # Perform upsert with the modified download
    await seed_download(
        download_db, modified_download
    )  # Should not raise IntegrityError

    # Retrieve and verify
    retrieved_download = await download_db.get_download_by_id(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
    )

    assert retrieved_download is not None, "Download should still be found"
    assert retrieved_download.title == modified_download.title
    assert retrieved_download.source_url == modified_download.source_url
    assert retrieved_download.published == modified_download.published
    assert retrieved_download.ext == modified_download.ext
    assert retrieved_download.duration == modified_download.duration
    assert (
        retrieved_download.remote_thumbnail_url
        == modified_download.remote_thumbnail_url
    )
    assert retrieved_download.status == modified_download.status
    assert retrieved_download.retries == modified_download.retries
    assert retrieved_download.last_error == modified_download.last_error


@pytest.mark.asyncio
async def test_update_download_raises_when_not_found(
    download_db: DownloadDatabase, test_feed: Feed
):
    """Test that update_download raises DownloadNotFoundError when download doesn't exist."""
    nonexistent_download = Download(
        feed_id=test_feed.id,
        id="nonexistent_id",
        source_url="http://example.com/video/nonexistent",
        title="Nonexistent Video",
        published=datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        duration=100,
        filesize=1024,
        status=DownloadStatus.QUEUED,
    )

    with pytest.raises(DownloadNotFoundError):
        await download_db.update_download(
            nonexistent_download, DownloadStatus.QUEUED, [], None
        )


@pytest.mark.asyncio
async def test_update_download_updates_existing(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Test that update_download modifies an existing download."""
    await seed_download(download_db, sample_download_queued)

    sample_download_queued.title = "Retitled"
    sample_download_queued.filesize = 4096

    await download_db.update_download(
        sample_download_queued, DownloadStatus.QUEUED, [], None
    )

    retrieved = await download_db.get_download_by_id(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
    )
    assert retrieved.status == DownloadStatus.QUEUED
    assert retrieved.title == "Retitled"
    assert retrieved.filesize == 4096


@pytest.mark.asyncio
async def test_status_transitions(
    download_db: DownloadDatabase,
    sample_download_queued: Download,
    sample_download_upcoming: Download,
):
    """Test various status transition methods."""
    # Start with an UPCOMING download
    await seed_download(download_db, sample_download_upcoming)
    feed_id = sample_download_upcoming.feed_id
    dl_id = sample_download_upcoming.id

    # UPCOMING -> QUEUED
    await download_db.mark_as_queued_from_upcoming(feed_id, dl_id, None)
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.QUEUED
    assert download.retries == 0  # Preserved from initial UPCOMING
    assert download.last_error is None  # Preserved from initial UPCOMING

    # QUEUED -> DOWNLOADED
    await download_db.mark_as_downloaded(
        feed_id,
        dl_id,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=987,
        download_logs="",
        thumbnail_ext=None,
        from_status=DownloadStatus.QUEUED,
        seconds_taken=1,
        queue_transcription=False,
        run_id=None,
    )
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.DOWNLOADED
    assert download.retries == 0, "Retries should be reset on DOWNLOADED"
    assert download.last_error is None, "Error should be cleared on DOWNLOADED"
    assert download.duration == 987, "Duration should be updated when provided"

    # DOWNLOADED -> REQUEUED
    await download_db.requeue_downloads(
        feed_id, dl_id, from_status=None, cause=QueueCause.RETRY, run_id=None
    )
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.QUEUED
    assert download.retries == 0, "Retries should be reset on REQUEUE"
    assert download.last_error is None, "Error should be cleared on REQUEUE"

    # QUEUED -> SKIPPED
    # To test preservation of error/retries, let's set them via bump_retries first
    # (though skip_download itself preserves whatever is there)
    await download_db.bump_retries(
        feed_id,
        dl_id,
        "Error before skip",
        3,
        DownloadStatus.QUEUED,
        output=None,
        run_id=None,
    )
    await download_db.skip_download(feed_id, dl_id, "test")
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.SKIPPED
    assert download.retries == 1, (
        "Retries should be preserved on SKIP"
    )  # from bump_retries
    assert download.last_error == "Error before skip", (
        "Error should be preserved on SKIP"
    )

    # SKIPPED -> UNSKIP (which re-queues)
    await download_db.requeue_downloads(
        feed_id,
        dl_id,
        from_status=DownloadStatus.SKIPPED,
        cause=QueueCause.RETRY,
        run_id=None,
    )
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.QUEUED
    assert download.retries == 0, "Retries should be reset on UNSKIP (via REQUEUE)"
    assert download.last_error is None, (
        "Error should be cleared on UNSKIP (via REQUEUE)"
    )

    # Set thumbnail_ext before archiving to test it gets cleared
    await download_db.set_thumbnail_extension(feed_id, dl_id, "jpg")
    before_archive = await download_db.get_download_by_id(feed_id, dl_id)
    assert before_archive.thumbnail_ext == "jpg"

    # QUEUED -> ARCHIVED (from a clean QUEUED state)
    await download_db.archive_download(
        feed_id, dl_id, DownloadStatus.QUEUED, ArchiveRule.KEEP_LAST, None
    )
    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.ARCHIVED
    assert download.retries == 0  # Preserved from last requeue
    assert download.last_error is None  # Preserved from last requeue
    assert download.thumbnail_ext is None  # Should be cleared when archived

    # Re-insert a fresh download to test archiving from an ERROR state
    sample_download_queued.status = DownloadStatus.QUEUED
    sample_download_queued.retries = 0
    sample_download_queued.last_error = None
    await seed_download(download_db, sample_download_queued)
    q_feed_id = sample_download_queued.feed_id
    q_dl_id = sample_download_queued.id

    # Transition to ERROR
    _, _, _ = await download_db.bump_retries(
        q_feed_id,
        q_dl_id,
        "Maxed out errors",
        1,
        DownloadStatus.QUEUED,
        output=None,
        run_id=None,
    )  # Max errors = 1
    download_error_state = await download_db.get_download_by_id(q_feed_id, q_dl_id)
    assert download_error_state.status == DownloadStatus.ERROR
    assert download_error_state.retries == 1
    assert download_error_state.last_error == "Maxed out errors"

    # Set thumbnail_ext before archiving from ERROR state
    await download_db.set_thumbnail_extension(q_feed_id, q_dl_id, "png")
    before_error_archive = await download_db.get_download_by_id(q_feed_id, q_dl_id)
    assert before_error_archive.thumbnail_ext == "png"

    # ERROR -> ARCHIVED
    await download_db.archive_download(
        q_feed_id, q_dl_id, DownloadStatus.ERROR, ArchiveRule.KEEP_LAST, None
    )
    download_archived_from_error = await download_db.get_download_by_id(
        q_feed_id, q_dl_id
    )
    assert download_archived_from_error.status == DownloadStatus.ARCHIVED
    assert download_archived_from_error.retries == 1, "Retries should be preserved"
    assert download_archived_from_error.thumbnail_ext is None  # Should be cleared
    assert download_archived_from_error.last_error == "Maxed out errors", (
        "Error should be preserved"
    )

    # Test non_existent_download for each relevant method
    with pytest.raises(DownloadNotFoundError):
        await download_db.mark_as_queued_from_upcoming("bad", "bad", None)
    with pytest.raises(DatabaseOperationError):
        await download_db.requeue_downloads(
            "bad", "bad", from_status=None, cause=QueueCause.RETRY, run_id=None
        )
    with pytest.raises(DownloadNotFoundError):
        await download_db.mark_as_downloaded(
            "bad",
            "bad",
            ext="mp4",
            mime_type="video/mp4",
            filesize=0,
            duration=60,
            download_logs="",
            thumbnail_ext=None,
            from_status=DownloadStatus.QUEUED,
            seconds_taken=1,
            queue_transcription=False,
            run_id=None,
        )
    with pytest.raises(DownloadNotFoundError):
        await download_db.skip_download("bad", "bad", "test")
    with pytest.raises(DatabaseOperationError):
        await download_db.requeue_downloads(
            "bad",
            "bad",
            from_status=DownloadStatus.SKIPPED,
            cause=QueueCause.RETRY,
            run_id=None,
        )
    with pytest.raises(DownloadNotFoundError):
        await download_db.archive_download(
            "bad", "bad", DownloadStatus.QUEUED, ArchiveRule.KEEP_LAST, None
        )

    # Test mark_as_downloaded from a non-QUEUED state (e.g., UPCOMING)
    await seed_download(download_db, sample_download_upcoming)  # dl_id is now UPCOMING
    with pytest.raises(DownloadStatusChangedError):
        await download_db.mark_as_downloaded(
            feed_id,
            sample_download_upcoming.id,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=60,
            download_logs="",
            thumbnail_ext=None,
            from_status=DownloadStatus.QUEUED,
            seconds_taken=1,
            queue_transcription=False,
            run_id=None,
        )

    # Test mark_as_downloaded from ERROR state
    # First, set an item to ERROR
    await seed_download(download_db, sample_download_queued)  # dl_id is now QUEUED
    await download_db.bump_retries(
        sample_download_queued.feed_id,
        sample_download_queued.id,
        "Error to test from",
        1,
        DownloadStatus.QUEUED,
        output=None,
        run_id=None,
    )  # max_errors = 1, so it becomes ERROR
    error_download = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert error_download.status == DownloadStatus.ERROR

    with pytest.raises(DownloadStatusChangedError):
        await download_db.mark_as_downloaded(
            sample_download_queued.feed_id,
            sample_download_queued.id,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=60,
            download_logs="",
            thumbnail_ext=None,
            from_status=DownloadStatus.QUEUED,
            seconds_taken=1,
            queue_transcription=False,
            run_id=None,
        )


@pytest.mark.asyncio
async def test_transitions_leave_a_download_skipped_meanwhile_alone(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Updating, downloading, archiving and failing a download removed meanwhile change nothing."""
    feed_id, dl_id = sample_download_queued.feed_id, sample_download_queued.id
    await seed_download(download_db, sample_download_queued)
    await download_db.skip_download(feed_id, dl_id, "test")

    with pytest.raises(DownloadStatusChangedError):
        await download_db.update_download(
            sample_download_queued.model_copy(update={"title": "Stale write"}),
            DownloadStatus.QUEUED,
            [],
            None,
        )

    with pytest.raises(DownloadStatusChangedError):
        await download_db.mark_as_downloaded(
            feed_id,
            dl_id,
            ext="webm",
            mime_type="video/webm",
            filesize=1,
            duration=1,
            download_logs="",
            thumbnail_ext=None,
            from_status=DownloadStatus.QUEUED,
            seconds_taken=1,
            queue_transcription=False,
            run_id=None,
        )
    with pytest.raises(DownloadStatusChangedError):
        await download_db.archive_download(
            feed_id, dl_id, DownloadStatus.DOWNLOADED, ArchiveRule.KEEP_LAST, None
        )
    with pytest.raises(DownloadStatusChangedError):
        await download_db.bump_retries(
            feed_id,
            dl_id,
            "failed",
            max_allowed_errors=1,
            from_status=DownloadStatus.QUEUED,
            output=None,
            run_id=None,
        )

    download = await download_db.get_download_by_id(feed_id, dl_id)
    assert download.status == DownloadStatus.SKIPPED
    assert download.ext == sample_download_queued.ext
    assert download.title == sample_download_queued.title
    assert (download.retries, download.last_error) == (
        sample_download_queued.retries,
        sample_download_queued.last_error,
    )


@pytest.mark.asyncio
async def test_insert_download_if_absent_inserts_once(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Only the first insert of a download ID inserts; later ones change nothing."""
    first = await download_db.insert_download_if_absent(
        sample_download_queued, QueueCause.DISCOVERED, None
    )
    changed = sample_download_queued.model_copy(update={"title": "Changed"})
    second = await download_db.insert_download_if_absent(
        changed, QueueCause.DISCOVERED, None
    )

    assert (first, second) == (True, False)
    stored = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert stored.title == sample_download_queued.title


@pytest.mark.asyncio
async def test_set_thumbnail_extension_sets_and_clears(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Verify setting and clearing thumbnail_ext works as expected."""
    # Insert base download (thumbnail_ext defaults to None)
    await seed_download(download_db, sample_download_queued)

    # Confirm initial state
    before = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert before.thumbnail_ext is None

    # Set to jpg
    await download_db.set_thumbnail_extension(
        sample_download_queued.feed_id, sample_download_queued.id, "jpg"
    )
    after_set = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert after_set.thumbnail_ext == "jpg"

    # Clear back to None
    await download_db.set_thumbnail_extension(
        sample_download_queued.feed_id, sample_download_queued.id, None
    )
    after_clear = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert after_clear.thumbnail_ext is None


@pytest.mark.asyncio
async def test_set_thumbnail_extension_updates_existing_value(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """Setting thumbnail_ext again should overwrite the existing value."""
    await seed_download(download_db, sample_download_queued)

    await download_db.set_thumbnail_extension(
        sample_download_queued.feed_id, sample_download_queued.id, "jpg"
    )
    await download_db.set_thumbnail_extension(
        sample_download_queued.feed_id, sample_download_queued.id, "png"
    )

    updated = await download_db.get_download_by_id(
        sample_download_queued.feed_id, sample_download_queued.id
    )
    assert updated.thumbnail_ext == "png"


@pytest.mark.asyncio
async def test_set_thumbnail_extension_nonexistent_download(
    download_db: DownloadDatabase,
):
    """Setting thumbnail_ext on a nonexistent download raises DownloadNotFoundError."""
    with pytest.raises(DownloadNotFoundError):
        await download_db.set_thumbnail_extension("missing_feed", "missing_id", "jpg")


_CHAPTER_LIST = "0:00 Intro\n0:20 Rockets\n0:40 Wrap"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "after", "queued"),
    [
        ("Rockets.", f"Rockets.\n\n{_CHAPTER_LIST}", True),
        (_CHAPTER_LIST, f"New words.\n\n{_CHAPTER_LIST}", False),
        (_CHAPTER_LIST, _CHAPTER_LIST.replace("Wrap", "Goodbye"), True),
    ],
)
async def test_refreshed_metadata_queues_chapters_when_the_chapter_list_changed(
    download_db: DownloadDatabase,
    sample_download_queued: Download,
    before: str,
    after: str,
    queued: bool,
) -> None:
    """A description whose chapter list changed has the chapters written again; other changes do not."""
    chaptered = sample_download_queued.model_copy(
        update={"duration": 60, "description": before, "chapters": []}
    )
    stored = await _seed_downloaded(download_db, chaptered, "a", 0)

    requeued = await download_db.refresh_download_metadata(
        stored.model_copy(update={"description": after}), ["description"], None
    )

    row = await download_db.get_download_by_id(stored.feed_id, stored.id)
    assert (requeued, row.chapters_queued_at is not None) == (queued, queued)


@pytest.mark.asyncio
async def test_a_changed_chapter_list_is_judged_from_the_row_as_stored_when_the_metadata_is(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """Read before its first chapters were queued, the episode's queue is renewed all the same, so the run that took the old description stores nothing."""
    read = await _seed_downloaded(
        download_db,
        sample_download_queued.model_copy(
            update={"duration": 60, "description": "Rockets."}
        ),
        "a",
        0,
    )
    await download_db.queue_chapters(read.feed_id, [read.id])
    taken = await download_db.get_download_by_id(read.feed_id, read.id)
    assert taken.chapters_queued_at is not None

    requeued = await download_db.refresh_download_metadata(
        read.model_copy(update={"description": f"Rockets.\n\n{_CHAPTER_LIST}"}),
        ["description"],
        None,
    )

    assert requeued
    assert not await download_db.write_chapters(
        taken,
        [],
        failed=True,
        event=events.chapters_failed(taken, "openai:gpt-test", "down.", None, 0),
    )


@pytest.mark.asyncio
async def test_set_transcript_metadata_updates_and_preserves_filesize(
    download_db: DownloadDatabase,
    sample_download_queued: Download,
):
    """set_transcript_metadata updates filesize when supplied and preserves it when None."""
    feed_id = sample_download_queued.feed_id
    dl_id = sample_download_queued.id
    await seed_download(download_db, sample_download_queued)
    await download_db.mark_as_downloaded(
        feed_id,
        dl_id,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=60,
        download_logs="",
        thumbnail_ext=None,
        from_status=DownloadStatus.QUEUED,
        seconds_taken=1,
        queue_transcription=False,
        run_id=None,
    )

    await download_db.set_transcript_metadata(
        feed_id=feed_id,
        download_id=dl_id,
        transcript_ext="vtt",
        transcript_lang="en",
        transcript_source=TranscriptSource.CREATOR,
        filesize=2048,
    )
    updated = await download_db.get_download_by_id(feed_id, dl_id)
    assert updated.transcript_ext == "vtt"
    assert updated.transcript_lang == "en"
    assert updated.transcript_source == TranscriptSource.CREATOR
    assert updated.filesize == 2048

    await download_db.set_transcript_metadata(
        feed_id=feed_id,
        download_id=dl_id,
        transcript_ext=None,
        transcript_lang=None,
        transcript_source=None,
    )
    cleared = await download_db.get_download_by_id(feed_id, dl_id)
    assert cleared.transcript_ext is None
    assert cleared.transcript_lang is None
    assert cleared.transcript_source is None
    assert cleared.filesize == 2048


@pytest.mark.asyncio
async def test_set_download_logs_persists_value(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """set_download_logs stores the provided log content for a download."""
    await seed_download(download_db, sample_download_queued)

    logs = "yt-dlp log output"
    await download_db.set_download_logs(
        sample_download_queued.feed_id,
        sample_download_queued.id,
        logs,
    )

    stored = await download_db.get_download_by_id(
        sample_download_queued.feed_id,
        sample_download_queued.id,
    )
    assert stored.download_logs == logs


@pytest.mark.asyncio
async def test_set_download_logs_overwrites_existing_value(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """set_download_logs replaces previously stored log content."""
    await seed_download(download_db, sample_download_queued)

    logs1 = "initial logs"
    logs2 = "updated logs"
    await download_db.set_download_logs(
        sample_download_queued.feed_id,
        sample_download_queued.id,
        logs1,
    )
    await download_db.set_download_logs(
        sample_download_queued.feed_id,
        sample_download_queued.id,
        logs2,
    )

    stored = await download_db.get_download_by_id(
        sample_download_queued.feed_id,
        sample_download_queued.id,
    )
    assert stored.download_logs == logs2


@pytest.mark.asyncio
async def test_set_download_logs_nonexistent_download_raises(
    download_db: DownloadDatabase,
):
    """set_download_logs raises DownloadNotFoundError when the row is missing."""
    with pytest.raises(DownloadNotFoundError):
        await download_db.set_download_logs("missing_feed", "missing_id", "logs")


@pytest.mark.asyncio
async def test_requeue_downloads_multi(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test requeue_downloads method with single/multiple downloads."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    feed_id = "requeue_test_feed"

    # Create the feed that downloads will reference
    feed = Feed(
        id=feed_id,
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url=f"http://example.com/{feed_id}",
        last_successful_sync=base_time,
    )
    await feed_db.upsert_feed(feed)

    # Create multiple downloads in different states
    downloads = [
        Download(
            feed_id=feed_id,
            id="error1",
            published=base_time,
            status=DownloadStatus.ERROR,
            source_url="url",
            title="Error 1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
            retries=3,
            last_error="Some error",
        ),
        Download(
            feed_id=feed_id,
            id="error2",
            published=base_time,
            status=DownloadStatus.ERROR,
            source_url="url",
            title="Error 2",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
            retries=2,
            last_error="Another error",
        ),
        Download(
            feed_id=feed_id,
            id="skipped1",
            published=base_time,
            status=DownloadStatus.SKIPPED,
            source_url="url",
            title="Skipped 1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
            retries=1,
            last_error="Skip error",
        ),
        Download(
            feed_id=feed_id,
            id="archived1",
            published=base_time,
            status=DownloadStatus.ARCHIVED,
            source_url="url",
            title="Archived 1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
            retries=0,
        ),
    ]

    for dl in downloads:
        await seed_download(download_db, dl)

    # Test requeue_downloads with single string download ID
    count = await download_db.requeue_downloads(
        feed_id, "error1", from_status=None, cause=QueueCause.RETRY, run_id=None
    )
    assert count == 1

    error1 = await download_db.get_download_by_id(feed_id, "error1")
    assert error1.status == DownloadStatus.QUEUED
    assert error1.retries == 0
    assert error1.last_error is None

    # Test requeue_downloads with single download ID in list
    count = await download_db.requeue_downloads(
        feed_id, ["error2"], from_status=None, cause=QueueCause.RETRY, run_id=None
    )
    assert count == 1

    error2 = await download_db.get_download_by_id(feed_id, "error2")
    assert error2.status == DownloadStatus.QUEUED
    assert error2.retries == 0
    assert error2.last_error is None

    # Test requeue_downloads with multiple download IDs
    count = await download_db.requeue_downloads(
        feed_id,
        ["skipped1", "archived1"],
        from_status=None,
        cause=QueueCause.RETRY,
        run_id=None,
    )
    assert count == 2

    skipped1 = await download_db.get_download_by_id(feed_id, "skipped1")
    assert skipped1.status == DownloadStatus.QUEUED
    assert skipped1.retries == 0
    assert skipped1.last_error is None

    archived1 = await download_db.get_download_by_id(feed_id, "archived1")
    assert archived1.status == DownloadStatus.QUEUED
    assert archived1.retries == 0
    assert archived1.last_error is None

    # Test with from_status filter
    # First reset both downloads to SKIPPED
    await download_db.skip_download(feed_id, "error1", "test")
    await download_db.skip_download(feed_id, "error2", "test")

    # Requeue only SKIPPED ones
    count = await download_db.requeue_downloads(
        feed_id,
        ["error1", "error2"],
        from_status=DownloadStatus.SKIPPED,
        cause=QueueCause.RETRY,
        run_id=None,
    )
    assert count == 2  # Both should be requeued

    error1_recheck = await download_db.get_download_by_id(feed_id, "error1")
    assert error1_recheck.status == DownloadStatus.QUEUED

    error2_recheck = await download_db.get_download_by_id(feed_id, "error2")
    assert error2_recheck.status == DownloadStatus.QUEUED

    # Test empty list
    count = await download_db.requeue_downloads(
        feed_id, [], from_status=None, cause=QueueCause.RETRY, run_id=None
    )
    assert count == 0

    # Test nonexistent download ID without from_status - should fail
    with pytest.raises(DatabaseOperationError):
        await download_db.requeue_downloads(
            feed_id,
            ["nonexistent"],
            from_status=None,
            cause=QueueCause.RETRY,
            run_id=None,
        )


@pytest.mark.asyncio
async def test_bulk_requeue_by_status_only_updates_matching(
    feed_db: FeedDatabase, download_db: DownloadDatabase, subtests: pytest.Subtests
):
    """Bulk requeue applies to all downloads with a given status for a feed."""
    base_time = datetime(2023, 2, 1, 12, 0, 0, tzinfo=UTC)
    feed_id = "bulk_requeue_feed"

    # Create feed
    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_id}",
            last_successful_sync=base_time,
        )
    )

    # Add downloads: two ERROR, one SKIPPED, one QUEUED
    d_error_a = Download(
        feed_id=feed_id,
        id="err_a",
        published=base_time,
        status=DownloadStatus.ERROR,
        source_url="url",
        title="err a",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=1,
        retries=2,
        last_error="boom",
    )
    d_error_b = d_error_a.model_copy(update={"id": "err_b", "retries": 5})
    d_skipped = d_error_a.model_copy(
        update={"id": "skip_1", "status": DownloadStatus.SKIPPED, "last_error": None}
    )
    d_queued = d_error_a.model_copy(
        update={"id": "q_1", "status": DownloadStatus.QUEUED, "last_error": None}
    )

    for dl in (d_error_a, d_error_b, d_skipped, d_queued):
        await seed_download(download_db, dl)

    # Bulk requeue only ERROR rows
    count = await download_db.requeue_downloads(
        feed_id,
        None,
        from_status=DownloadStatus.ERROR,
        cause=QueueCause.RETRY,
        run_id=None,
    )
    assert count == 2

    # Verify ERROR rows are now QUEUED and cleared, others unchanged
    err_a = await download_db.get_download_by_id(feed_id, "err_a")
    err_b = await download_db.get_download_by_id(feed_id, "err_b")
    skip_1 = await download_db.get_download_by_id(feed_id, "skip_1")
    q_1 = await download_db.get_download_by_id(feed_id, "q_1")

    for row in (err_a, err_b):
        with subtests.test(msg=f"requeued row {row.id}"):
            assert row.status == DownloadStatus.QUEUED
            assert row.retries == 0
            assert row.last_error is None

    assert skip_1.status == DownloadStatus.SKIPPED  # unaffected
    assert q_1.status == DownloadStatus.QUEUED  # unaffected

    # Re-running should be idempotent (no ERROR left)
    count_second = await download_db.requeue_downloads(
        feed_id,
        None,
        from_status=DownloadStatus.ERROR,
        cause=QueueCause.RETRY,
        run_id=None,
    )
    assert count_second == 0


@pytest.mark.asyncio
async def test_bulk_requeue_requires_status(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Bulk requeue without from_status should raise an error for safety."""
    base_time = datetime(2023, 2, 2, 12, 0, 0, tzinfo=UTC)
    feed_id = "bulk_require_status"

    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_id}",
            last_successful_sync=base_time,
        )
    )

    # Add one download just to have rows in the table
    await seed_download(
        download_db,
        Download(
            feed_id=feed_id,
            id="x",
            published=base_time,
            status=DownloadStatus.ERROR,
            source_url="url",
            title="x",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1,
            duration=1,
        ),
    )

    with pytest.raises(DatabaseOperationError):
        await download_db.requeue_downloads(
            feed_id, None, from_status=None, cause=QueueCause.RETRY, run_id=None
        )


@pytest.mark.asyncio
async def test_get_downloads_to_prune_by_keep_last(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test fetching downloads to prune based on 'keep_last'."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    feed1_name = "prune_feed1"

    # Create the feeds that downloads will reference
    for feed_id in [feed1_name, "prune_feed2"]:
        feed = Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_id}",
            last_successful_sync=base_time,
        )
        await feed_db.upsert_feed(feed)

    # Mix of statuses and published dates
    dl_f1v1_dl_oldest = Download(
        feed_id=feed1_name,
        id="f1v1_dl_oldest",
        published=base_time - timedelta(days=5),
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t1",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f1v2_err_mid1 = Download(
        feed_id=feed1_name,
        id="f1v2_err_mid1",
        published=base_time - timedelta(days=4),
        status=DownloadStatus.ERROR,
        source_url="url",
        title="t2",
        ext="mkv",
        mime_type="video/x-matroska",
        filesize=1024,
        duration=1,
    )
    dl_f1v3_q_mid2 = Download(
        feed_id=feed1_name,
        id="f1v3_q_mid2",
        published=base_time - timedelta(days=3),
        status=DownloadStatus.QUEUED,
        source_url="url",
        title="t3",
        ext="webm",
        mime_type="video/webm",
        filesize=1024,
        duration=1,
    )
    dl_f1v4_dl_newest = Download(
        feed_id=feed1_name,
        id="f1v4_dl_newest",
        published=base_time - timedelta(days=2),
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t4",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f1v5_arch = Download(
        feed_id=feed1_name,
        id="f1v5_arch",
        published=base_time - timedelta(days=1),
        status=DownloadStatus.ARCHIVED,
        source_url="url",
        title="t5",
        ext="mp3",
        mime_type="audio/mpeg",
        filesize=1024,
        duration=1,
    )
    dl_f1v6_upcoming_older = Download(  # New UPCOMING download, older
        feed_id=feed1_name,
        id="f1v6_upcoming_older",
        published=base_time - timedelta(days=6),  # Older than f1v1_dl_oldest
        status=DownloadStatus.UPCOMING,
        source_url="url",
        title="t6_upcoming",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f1v7_skipped = Download(
        feed_id=feed1_name,
        id="f1v7_skipped",
        published=base_time - timedelta(days=7),  # Very old
        status=DownloadStatus.SKIPPED,
        source_url="url",
        title="t7_skipped",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    # download for another feed, should be ignored
    dl_f2v1_dl = Download(
        feed_id="prune_feed2",
        id="f2v1_dl",
        published=base_time - timedelta(days=3),
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t_f2",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
        discovered_at=base_time,
        updated_at=base_time,
    )
    downloads_to_add = [
        dl_f1v1_dl_oldest,
        dl_f1v2_err_mid1,
        dl_f1v3_q_mid2,
        dl_f1v4_dl_newest,
        dl_f1v5_arch,
        dl_f2v1_dl,
        dl_f1v6_upcoming_older,
        dl_f1v7_skipped,
    ]
    for dl in downloads_to_add:
        await seed_download(download_db, dl)

    # Keep 2: f1v4_dl_newest (kept), f1v3_q_mid2 (kept)
    # Pruned: f1v2_err_mid1, f1v1_dl_oldest, f1v6_upcoming_older
    # Ignored from pruning: f1v5_arch, f1v7_skipped
    prune_keep2 = await download_db.get_downloads_to_prune_by_keep_last(
        feed_id=feed1_name, keep_last=2
    )
    assert len(prune_keep2) == 3, (
        "Should identify 3 downloads to prune (f1v1_dl_oldest, f1v2_err_mid1, f1v6_upcoming_older)"
    )
    pruned_ids_keep2 = sorted([row.id for row in prune_keep2])
    assert "f1v7_skipped" not in pruned_ids_keep2, (
        "SKIPPED download f1v7_skipped should NOT be in the prune list"
    )
    assert (
        sorted(["f1v1_dl_oldest", "f1v2_err_mid1", "f1v6_upcoming_older"])
        == pruned_ids_keep2
    )

    # Keep 5: All non-ARCHIVED and non-SKIPPED downloads are kept
    # (f1v4_dl_newest, f1v3_q_mid2, f1v2_err_mid1, f1v1_dl_oldest, f1v6_upcoming_older)
    # There are 5 such downloads. f1v5_arch and f1v7_skipped are ignored.
    prune_keep5 = await download_db.get_downloads_to_prune_by_keep_last(
        feed_id=feed1_name, keep_last=5
    )
    assert len(prune_keep5) == 0, (
        "Should identify 0 if keep_last >= total non-ARCHIVED/non-SKIPPED downloads for feed"
    )

    prune_keep0 = await download_db.get_downloads_to_prune_by_keep_last(
        feed_id=feed1_name, keep_last=0
    )
    assert len(prune_keep0) == 0, "Should return 0 if keep_last is 0"


@pytest.mark.asyncio
async def test_get_downloads_to_prune_by_since(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test fetching downloads to prune by 'since' date."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)
    feed_id = "prune_since_feed"
    other_feed_id = "other_feed"

    # Create the feeds that downloads will reference
    for feed_name in [feed_id, other_feed_id]:
        feed = Feed(
            id=feed_name,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_name}",
            last_successful_sync=base_time,
        )
        await feed_db.upsert_feed(feed)

    dl_ps_v1_older_dl = Download(
        feed_id=feed_id,
        id="ps_v1_older_dl",
        published=base_time - timedelta(days=5),
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t1",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_ps_v2_mid_err = Download(
        feed_id=feed_id,
        id="ps_v2_mid_err",
        published=base_time - timedelta(days=2),
        status=DownloadStatus.ERROR,
        source_url="url",
        title="t2",
        ext="mkv",
        mime_type="video/x-matroska",
        filesize=1024,
        duration=1,
    )
    dl_ps_v3_newer_q = Download(
        feed_id=feed_id,
        id="ps_v3_newer_q",
        published=base_time + timedelta(days=1),
        status=DownloadStatus.QUEUED,
        source_url="url",
        title="t3",
        ext="webm",
        mime_type="video/webm",
        filesize=1024,
        duration=1,
    )
    dl_ps_v4_arch = Download(
        feed_id=feed_id,
        id="ps_v4_arch",
        published=base_time,
        status=DownloadStatus.ARCHIVED,
        source_url="url",
        title="t4",
        ext="mp3",
        mime_type="audio/mpeg",
        filesize=1024,
        duration=1,
    )
    dl_ps_v5_upcoming_ancient = Download(  # New UPCOMING download, very old
        feed_id=feed_id,
        id="ps_v5_upcoming_ancient",
        published=base_time - timedelta(days=10),  # Much older than cutoff
        status=DownloadStatus.UPCOMING,
        source_url="url",
        title="t5_upcoming",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_ps_v6_skipped_ancient = Download(
        feed_id=feed_id,
        id="ps_v6_skipped_ancient",
        published=base_time - timedelta(days=12),  # Much older than cutoff
        status=DownloadStatus.SKIPPED,
        source_url="url",
        title="t6_skipped",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )

    # download for another feed
    dl_other_v1_older_dl = Download(
        feed_id=other_feed_id,
        id="other_v1_older_dl",
        published=base_time - timedelta(days=5),
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t_other",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    downloads_to_add = [
        dl_ps_v1_older_dl,
        dl_ps_v2_mid_err,
        dl_ps_v3_newer_q,
        dl_ps_v4_arch,
        dl_ps_v5_upcoming_ancient,
        dl_ps_v6_skipped_ancient,
        dl_other_v1_older_dl,
    ]
    for dl in downloads_to_add:
        await seed_download(download_db, dl)

    # Prune downloads older than 'base_time - 3 days' for feed_id
    # Candidates for pruning (ignoring ARCHIVED and SKIPPED):
    # - ps_v1_older_dl (day -5) -> YES
    # - ps_v2_mid_err (day -2) -> NO (not older than day -3)
    # - ps_v3_newer_q (day +1) -> NO
    # - ps_v4_arch (day 0) -> NO (archived)
    # - ps_v5_upcoming_ancient (day -10) -> YES
    # - ps_v6_skipped_ancient (day -12) -> NO
    since_cutoff_1 = base_time - timedelta(days=3)
    pruned_1 = await download_db.get_downloads_to_prune_by_since(
        feed_id=feed_id, since=since_cutoff_1
    )
    assert len(pruned_1) == 2
    pruned_ids_1 = sorted([row.id for row in pruned_1])
    assert pruned_ids_1 == sorted(["ps_v1_older_dl", "ps_v5_upcoming_ancient"])
    assert "ps_v6_skipped_ancient" not in pruned_ids_1, (
        "SKIPPED download should not be pruned by since_cutoff_1"
    )

    # Prune downloads older than 'base_time + 2 days' for feed_id
    # Candidates for pruning (ignoring ARCHIVED and SKIPPED):
    # - ps_v1_older_dl (day -5) -> YES
    # - ps_v2_mid_err (day -2) -> YES
    # - ps_v3_newer_q (day +1) -> YES
    # - ps_v4_arch (day 0) -> NO (archived)
    # - ps_v5_upcoming_ancient (day -10) -> YES
    # - ps_v6_skipped_ancient (day -12) -> NO
    since_cutoff_2 = base_time + timedelta(days=2)
    pruned_2 = await download_db.get_downloads_to_prune_by_since(
        feed_id=feed_id, since=since_cutoff_2
    )
    pruned_ids_2 = sorted([row.id for row in pruned_2])
    assert len(pruned_2) == 4
    assert pruned_ids_2 == sorted(
        ["ps_v1_older_dl", "ps_v2_mid_err", "ps_v3_newer_q", "ps_v5_upcoming_ancient"]
    )
    assert "ps_v6_skipped_ancient" not in pruned_ids_2, (
        "SKIPPED download should not be pruned by since_cutoff_2"
    )


# --- Tests for the transcription queue ---


async def _seed_downloaded(
    download_db: DownloadDatabase, template: Download, download_id: str, day: int
) -> Download:
    """Store a DOWNLOADED episode published ``day`` days after the template."""
    download = template.model_copy(
        update={
            "id": download_id,
            "status": DownloadStatus.DOWNLOADED,
            "published": template.published + timedelta(days=day),
        }
    )
    await seed_download(download_db, download)
    return download


async def _transcription_events(
    db_core: SqlalchemyCore, download: Download
) -> list[tuple[EventType, str]]:
    events, _ = await EventDatabase(db_core).list_events(
        feed_id=download.feed_id,
        download_id=download.id,
        run_id=None,
        query=None,
        types=[EventType.TRANSCRIBED, EventType.TRANSCRIPT_FAILED],
        since=None,
        until=None,
        limit=10,
    )
    return [(event.type, event.summary) for event in events]


@pytest.mark.asyncio
async def test_transcription_queue_takes_the_newest_request_then_the_newest_episode(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """Episodes queued together go newest first; one downloaded later goes before them."""
    feed_id = sample_download_queued.feed_id
    for day, download_id in enumerate(["old", "mid", "new"]):
        await _seed_downloaded(download_db, sample_download_queued, download_id, day)
    await seed_download(download_db, sample_download_queued)

    queued = await queue_untranscribed(download_db, feed_id)
    first = await download_db.next_transcription(excluding=[])
    await download_db.mark_as_downloaded(
        feed_id,
        sample_download_queued.id,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=60,
        download_logs="",
        thumbnail_ext=None,
        from_status=DownloadStatus.QUEUED,
        seconds_taken=1,
        queue_transcription=True,
        run_id=None,
    )
    after_download = await download_db.next_transcription(excluding=[])

    assert queued == 3
    assert first is not None and first.id == "new"
    assert after_download is not None and after_download.id == sample_download_queued.id
    assert await download_db.count_queued_transcriptions(excluding=[]) == 4


@pytest.mark.asyncio
async def test_an_episode_stays_next_until_its_transcription_is_recorded(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
) -> None:
    """A server that stops mid-episode takes the same episode again; finishing moves on."""
    feed_id = sample_download_queued.feed_id
    await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await _seed_downloaded(download_db, sample_download_queued, "b", 1)
    await queue_untranscribed(download_db, feed_id)

    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    assert (await download_db.next_transcription(excluding=[])) == taken

    publish = AsyncMock()
    published = await download_db.finish_transcription(
        taken,
        audio_seconds=3734.2,
        seconds=271.4,
        words=9812,
        speakers=3,
        recognise=recognised_as([]),
        publish=publish,
    )

    following = await download_db.next_transcription(excluding=[])
    stored = await download_db.get_download_by_id(feed_id, taken.id)
    assert published
    publish.assert_awaited_once()
    assert following is not None and following.id == "a"
    assert stored.transcribed_at is not None
    assert stored.transcription_queued_at is None
    assert await _transcription_events(db_core, taken) == [
        (
            EventType.TRANSCRIBED,
            "Transcribed 1:02:14 of audio in 4m 31s: 9,812 words, 3 speakers.",
        )
    ]
    assert await queue_untranscribed(download_db, feed_id) == 0


@pytest.mark.asyncio
async def test_a_failed_transcription_leaves_the_queue_and_says_why(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
) -> None:
    """A failure is recorded once and the episode is not taken again by itself."""
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await queue_untranscribed(download_db, download.feed_id)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None

    assert await download_db.fail_transcription(
        taken, "the media file has no audio stream."
    )

    stored = await download_db.get_download_by_id(download.feed_id, download.id)
    assert await download_db.next_transcription(excluding=[]) is None
    assert stored.transcribed_at is None
    assert await _transcription_events(db_core, download) == [
        (
            EventType.TRANSCRIPT_FAILED,
            "Transcription failed: the media file has no audio stream.",
        )
    ]


@pytest.mark.asyncio
async def test_an_episode_queued_again_while_it_is_transcribed_stays_queued(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """A transcript made before a newer request is not published; the newer request stays."""
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await queue_untranscribed(download_db, download.feed_id)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None

    await download_db.queue_transcriptions(download.feed_id, [download.id])
    publish = AsyncMock()
    published = await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=10,
        words=100,
        speakers=1,
        recognise=recognised_as([]),
        publish=publish,
    )

    again = await download_db.next_transcription(excluding=[])
    assert not published
    publish.assert_not_awaited()
    assert again is not None and again.id == download.id
    assert again.transcribed_at is None


async def _redownload_again(
    download_db: DownloadDatabase, download: Download, transcribe: bool
) -> None:
    await download_db.mark_as_downloaded(
        download.feed_id,
        download.id,
        ext="mp4",
        mime_type="video/mp4",
        filesize=2,
        duration=61,
        download_logs="",
        thumbnail_ext=None,
        from_status=DownloadStatus.DOWNLOADED,
        seconds_taken=1,
        queue_transcription=transcribe,
        run_id=None,
    )


async def _redownload_media(download_db: DownloadDatabase, download: Download) -> None:
    await _redownload_again(download_db, download, transcribe=False)


async def _archive_media(download_db: DownloadDatabase, download: Download) -> None:
    await download_db.archive_download(
        download.feed_id,
        download.id,
        DownloadStatus.DOWNLOADED,
        ArchiveRule.KEEP_LAST,
        None,
    )


async def _skip_media(download_db: DownloadDatabase, download: Download) -> None:
    await download_db.skip_download(download.feed_id, download.id, "test")


async def _retry_media(download_db: DownloadDatabase, download: Download) -> None:
    await download_db.requeue_downloads(
        download.feed_id,
        download.id,
        DownloadStatus.DOWNLOADED,
        QueueCause.RETRY,
        None,
    )


_MEDIA_CHANGES = pytest.mark.parametrize(
    "change",
    [_redownload_media, _archive_media, _skip_media, _retry_media],
    ids=["downloaded again", "archived", "skipped", "retried"],
)


@pytest.mark.asyncio
@_MEDIA_CHANGES
async def test_replacing_or_removing_media_forgets_anypods_transcript(
    db_core: SqlalchemyCore,
    download_db: DownloadDatabase,
    sample_download_queued: Download,
    change: Callable[[DownloadDatabase, Download], Awaitable[None]],
) -> None:
    """A transcript of the old media no longer counts, the episode leaves the transcription and chapters queues, and its chapters go.

    It stays released. Its voices stay: they are the server's memory of those speakers.
    """
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await queue_untranscribed(download_db, download.feed_id)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    voice = EpisodeVoice("v1", encode(voiceprint(1.0)), None, None)
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=10,
        words=100,
        speakers=1,
        recognise=recognised_as([voice]),
        publish=AsyncMock(),
    )
    waiting = await download_db.next_for_chapters(editor_on=False)
    assert waiting is not None
    await download_db.write_chapters(
        waiting,
        [
            Chapter(
                start=0,
                title="Intro",
                ad=False,
                resumed=False,
                creator_start=0,
                creator_title="Intro",
            )
        ],
        failed=True,
        event=events.chapters_failed(waiting, "openai:gpt-test", "down.", None, 1),
    )
    await download_db.release(
        download.feed_id, editor_on=False, publish=AsyncMock(return_value=1)
    )
    await download_db.queue_transcriptions(download.feed_id, [download.id])

    await change(download_db, download)

    stored = await download_db.get_download_by_id(download.feed_id, download.id)
    assert (
        stored.transcribed_at,
        stored.transcription_queued_at,
        stored.chapters_queued_at,
        stored.chapters,
        stored.chapters_written_at,
        stored.chapters_failed_at,
    ) == (None, None, None, None, None, None)
    assert stored.released_at is not None
    assert [data for _, data in await stored_prints(db_core)] == [voice.voiceprint]


@pytest.mark.asyncio
async def test_media_downloaded_again_on_a_transcribing_feed_is_queued_again(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """New media on a feed that transcribes waits for a transcript of its own."""
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await queue_untranscribed(download_db, download.feed_id)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=10,
        words=100,
        speakers=1,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )

    await _redownload_again(download_db, download, transcribe=True)

    again = await download_db.next_transcription(excluding=[])
    assert again is not None and again.id == download.id
    assert again.transcribed_at is None


@pytest.mark.asyncio
@_MEDIA_CHANGES
async def test_a_transcription_of_media_since_replaced_or_removed_is_not_recorded(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
    change: Callable[[DownloadDatabase, Download], Awaitable[None]],
) -> None:
    """A worker that finishes after its episode changed publishes nothing and records nothing."""
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    await queue_untranscribed(download_db, download.feed_id)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None

    await change(download_db, download)
    publish = AsyncMock()
    published = await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=10,
        words=100,
        speakers=1,
        recognise=recognised_as([]),
        publish=publish,
    )
    failed = await download_db.fail_transcription(taken, "the media file is gone.")

    stored = await download_db.get_download_by_id(download.feed_id, download.id)
    assert (published, failed) == (False, False)
    publish.assert_not_awaited()
    assert stored.transcribed_at is None
    assert await _transcription_events(db_core, download) == []


@pytest.mark.asyncio
async def test_count_queued_transcriptions_leaves_out_only_the_episode_named(
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    test_feed: Feed,
    sample_download_queued: Download,
) -> None:
    """An episode in progress that left the queue is not taken off the count again."""
    await feed_db.upsert_feed(test_feed.model_copy(update={"id": "other"}))
    await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    other = sample_download_queued.model_copy(update={"feed_id": "other"})
    await _seed_downloaded(download_db, other, "b", 0)
    await queue_untranscribed(download_db, test_feed.id)
    await queue_untranscribed(download_db, "other")
    current = await download_db.next_transcription(excluding=[])
    assert current is not None

    before = await download_db.count_queued_transcriptions(excluding=[current])
    await download_db.dequeue_transcriptions(current.feed_id)
    after = await download_db.count_queued_transcriptions(excluding=[current])

    assert (before, after) == (1, 1)


@pytest.mark.asyncio
async def test_queue_transcriptions_takes_only_downloaded_episodes(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """An episode whose media is not downloaded has nothing to transcribe."""
    await seed_download(download_db, sample_download_queued)
    downloaded = await _seed_downloaded(download_db, sample_download_queued, "a", 0)

    queued = await download_db.queue_transcriptions(
        downloaded.feed_id, [sample_download_queued.id, downloaded.id]
    )

    assert queued == 1
    assert await download_db.count_queued_transcriptions(excluding=[]) == 1


@pytest.mark.asyncio
async def test_dequeue_transcriptions_empties_only_that_feeds_part_of_the_queue(
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    test_feed: Feed,
    sample_download_queued: Download,
) -> None:
    """Turning transcription off for one feed leaves another feed's episodes queued."""
    await feed_db.upsert_feed(test_feed.model_copy(update={"id": "other"}))
    await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    other = sample_download_queued.model_copy(update={"feed_id": "other"})
    await _seed_downloaded(download_db, other, "b", 0)
    await queue_untranscribed(download_db, test_feed.id)
    await queue_untranscribed(download_db, "other")

    dequeued = await download_db.dequeue_transcriptions(test_feed.id)

    remaining = await download_db.next_transcription(excluding=[])
    assert dequeued == 1
    assert remaining is not None and remaining.feed_id == "other"
    assert await download_db.count_queued_transcriptions(excluding=[]) == 1


@pytest.mark.asyncio
async def test_a_sync_writing_a_stale_row_keeps_the_transcription_state(
    download_db: DownloadDatabase, sample_download_queued: Download
) -> None:
    """A row read before transcription changed it does not undo the queue or the transcript."""
    download = await _seed_downloaded(download_db, sample_download_queued, "a", 0)
    stale = await download_db.get_download_by_id(download.feed_id, download.id)
    await _release(download_db, download.feed_id, editor_on=False)
    await queue_untranscribed(download_db, download.feed_id)

    await download_db.update_download(
        stale.model_copy(update={"title": "Renamed"}),
        DownloadStatus.DOWNLOADED,
        [],
        None,
    )

    stored = await download_db.get_download_by_id(download.feed_id, download.id)
    assert stored.title == "Renamed"
    assert stored.transcription_queued_at is not None
    assert stored.released_at is not None


async def _release(
    download_db: DownloadDatabase, feed_id: str, editor_on: bool
) -> list[str]:
    """Release the feed's downloads no longer held; return the IDs its RSS would list."""
    listed: list[str] = []

    async def publish(downloads: list[Download]) -> int:
        listed.extend(d.id for d in downloads)
        return len(downloads)

    await download_db.release(feed_id, editor_on, publish)
    return listed


async def _shown(
    download_db: DownloadDatabase, feed_id: str, ids: list[str], editor_on: bool
) -> dict[str, ShownStatus]:
    return {
        download_id: status
        for download_id, (_, status) in (
            await download_db.get_shown_downloads(feed_id, ids, editor_on)
        ).items()
    }


@pytest.mark.asyncio
async def test_queue_edits_takes_only_the_named_feeds_episode(
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    test_feed: Feed,
    sample_download_queued: Download,
) -> None:
    """The same download ID in another feed keeps its edit."""
    await feed_db.upsert_feed(test_feed.model_copy(update={"id": "other"}))
    edited_at = datetime(2023, 1, 2, tzinfo=UTC)
    for feed_id in (test_feed.id, "other"):
        await _seed_downloaded(
            download_db,
            sample_download_queued.model_copy(
                update={
                    "feed_id": feed_id,
                    "transcribed_at": edited_at - timedelta(hours=1),
                    "edited_at": edited_at,
                }
            ),
            "ep",
            0,
        )

    queued = await download_db.queue_edits(test_feed.id, ["ep"])

    waiting = await download_db.next_for_editor()
    other = await download_db.get_download_by_id("other", "ep")
    assert queued == 1
    assert waiting is not None and waiting.feed_id == test_feed.id
    assert other.edited_at == edited_at


_T0 = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
_LATER = _T0 + timedelta(minutes=15)

# Each episode of a transcribing feed by the processing columns it has, and how
# it shows with the editor off and on. PROCESSING is held out of the RSS.
_HOLD_CASES: list[tuple[str, dict[str, datetime], ShownStatus, ShownStatus]] = [
    (
        "queued",
        {"transcription_queued_at": _T0},
        ShownStatus.PROCESSING,
        ShownStatus.PROCESSING,
    ),
    (
        "transcribed",
        {"transcribed_at": _T0},
        ShownStatus.DOWNLOADED,
        ShownStatus.PROCESSING,
    ),
    (
        "edited",
        {"transcribed_at": _T0, "edited_at": _LATER},
        ShownStatus.DOWNLOADED,
        ShownStatus.DOWNLOADED,
    ),
    (
        "edit_failed",
        {"transcribed_at": _T0, "edit_failed_at": _LATER},
        ShownStatus.DOWNLOADED,
        ShownStatus.DOWNLOADED,
    ),
    (
        "edit_failed_on_older_transcript",
        {"transcribed_at": _LATER, "edit_failed_at": _T0},
        ShownStatus.DOWNLOADED,
        ShownStatus.PROCESSING,
    ),
    (
        "chapters_queued",
        {"transcribed_at": _T0, "edited_at": _LATER, "chapters_queued_at": _LATER},
        ShownStatus.PROCESSING,
        ShownStatus.PROCESSING,
    ),
    (
        "chapters_written",
        {"transcribed_at": _T0, "edited_at": _LATER, "chapters_written_at": _LATER},
        ShownStatus.DOWNLOADED,
        ShownStatus.DOWNLOADED,
    ),
    ("transcription_failed", {}, ShownStatus.DOWNLOADED, ShownStatus.DOWNLOADED),
    (
        "redo_of_released",
        {"transcription_queued_at": _T0, "transcribed_at": _T0, "released_at": _T0},
        ShownStatus.DOWNLOADED,
        ShownStatus.DOWNLOADED,
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("editor_on", [False, True])
async def test_a_transcribing_feed_holds_an_episode_until_its_processing_ends(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    editor_on: bool,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """Release lets in every episode whose transcript is done, and only those.

    The same columns on a feed that does not transcribe hold nothing, and an
    episode once released stays in the RSS when the editor is turned on.
    Each release counts the episodes it let in, not those already in.
    """
    for feed_id, transcribe in (("hold", True), ("plain", False)):
        await feed_db.upsert_feed(
            Feed(
                id=feed_id,
                is_enabled=True,
                source_type=SourceType.CHANNEL,
                source_url=f"https://example.com/{feed_id}",
                last_successful_sync=_T0,
                transcribe=transcribe,
            )
        )
        for index, (name, columns, _, _) in enumerate(_HOLD_CASES):
            await seed_download(
                download_db,
                Download(
                    feed_id=feed_id,
                    id=name,
                    source_url=f"https://example.com/{name}",
                    title=name,
                    published=_T0 + timedelta(days=index),
                    ext="mp4",
                    mime_type="video/mp4",
                    filesize=100,
                    duration=60,
                    status=DownloadStatus.DOWNLOADED,
                ).model_copy(update=columns),
            )
    names = [name for name, *_ in _HOLD_CASES]
    expected = {name: on if editor_on else off for name, _, off, on in _HOLD_CASES}

    shown_before = await _shown(download_db, "hold", names, editor_on)
    published = await _release(download_db, "hold", editor_on)
    plain = await _release(download_db, "plain", editor_on)

    assert shown_before == expected
    assert sorted(published) == sorted(
        name for name, status in expected.items() if status == ShownStatus.DOWNLOADED
    )
    assert await _shown(download_db, "hold", names, editor_on) == expected
    assert sorted(plain) == sorted(names)
    _, in_file = metric_events()
    assert [
        (e["feed_id"], e["released"])
        for e in in_file
        if e["event"] == "episode_release"
    ] == [("hold", len(published) - 1), ("plain", len(names) - 1)]
    assert await download_db.feeds_to_release(editor_on) == set()
    held_after_editor_turned_on = {
        name
        for name, status in (
            await _shown(download_db, "hold", names, editor_on=True)
        ).items()
        if status == ShownStatus.PROCESSING
    }
    assert held_after_editor_turned_on == (
        {"queued", "transcribed", "edit_failed_on_older_transcript", "chapters_queued"}
        if editor_on
        else {"queued", "chapters_queued"}
    )


@pytest.mark.asyncio
async def test_feeds_to_release_names_a_feed_once_its_held_episode_is_done(
    feed_db: FeedDatabase, download_db: DownloadDatabase
) -> None:
    """A held episode whose transcription failed makes its feed one to release once its chapters are stored.

    The feed stays one to release until an RSS write with it succeeds.
    """
    await feed_db.upsert_feed(
        Feed(
            id="hold",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/hold",
            last_successful_sync=_T0,
            transcribe=True,
        )
    )
    held = Download(
        feed_id="hold",
        id="ep",
        source_url="https://example.com/ep",
        title="ep",
        published=_T0,
        ext="mp4",
        mime_type="video/mp4",
        filesize=100,
        duration=60,
        status=DownloadStatus.DOWNLOADED,
        transcription_queued_at=_T0,
    )
    await seed_download(download_db, held)
    before = await download_db.feeds_to_release(editor_on=True)

    assert await download_db.fail_transcription(held, "the media file has no audio.")
    waiting = await download_db.next_for_chapters(editor_on=True)
    assert waiting is not None
    before_chapters = await download_db.feeds_to_release(editor_on=True)
    assert await download_db.write_chapters(
        waiting,
        [],
        failed=False,
        event=events.chapters_written(waiting, None, 0, None, 0, 0, 0, 0, (), None),
    )

    after_failure = await download_db.feeds_to_release(editor_on=True)

    async def fail_to_publish(downloads: list[Download]) -> int:
        raise RSSGenerationError("Failed to persist RSS XML to disk.", feed_id="hold")

    with pytest.raises(RSSGenerationError):
        await download_db.release("hold", True, fail_to_publish)
    after_failed_write = await download_db.feeds_to_release(editor_on=True)
    listed = await _release(download_db, "hold", editor_on=True)

    assert (before, before_chapters, after_failure, after_failed_write) == (
        set(),
        set(),
        {"hold"},
        {"hold"},
    )
    assert (listed, await download_db.feeds_to_release(editor_on=True)) == (
        ["ep"],
        set(),
    )


@pytest.mark.asyncio
async def test_get_download_ids_by_status_lists_one_feeds_ids_in_that_status_newest_first(
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    sample_download_queued: Download,
) -> None:
    """Other statuses and other feeds are left out."""
    await _seed_downloaded(download_db, sample_download_queued, "older", 0)
    await _seed_downloaded(download_db, sample_download_queued, "newer", 2)
    await seed_download(
        download_db, sample_download_queued.model_copy(update={"id": "queued"})
    )
    await feed_db.upsert_feed(
        Feed(
            id="other",
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="http://example.com/other",
            last_successful_sync=sample_download_queued.published,
        )
    )
    await _seed_downloaded(
        download_db,
        sample_download_queued.model_copy(update={"feed_id": "other"}),
        "elsewhere",
        5,
    )

    ids = await download_db.get_download_ids_by_status(
        sample_download_queued.feed_id, DownloadStatus.DOWNLOADED
    )

    assert ids == ["newer", "older"]


@pytest.mark.asyncio
async def test_get_downloads_by_status(
    feed_db: FeedDatabase, download_db: DownloadDatabase, subtests: pytest.Subtests
):
    """Test fetching downloads by various statuses, including offset and limit."""
    base_time = datetime(2023, 1, 15, 12, 0, 0, tzinfo=UTC)
    feed1 = "status_feed1"
    feed2 = "status_feed2"
    feed3 = "feed3_no_match"

    # Create the feeds that downloads will reference
    for feed_id in [feed1, feed2, feed3]:
        feed = Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_id}",
            last_successful_sync=base_time,
        )
        await feed_db.upsert_feed(feed)

    # oldest, feed2, ERROR
    dl_f2e1 = Download(
        feed_id=feed2,
        id="f2e1",
        published=base_time - timedelta(days=3),
        status=DownloadStatus.ERROR,
        last_error="Feed 2 error",
        source_url="url",
        title="t_err_f2",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    # middle, feed1, ERROR
    dl_f1e1_old = Download(
        feed_id=feed1,
        id="f1e1_old",
        published=base_time - timedelta(days=2),
        status=DownloadStatus.ERROR,
        last_error="Old error 1",
        source_url="url",
        title="t_err_f1_old",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    # newest, feed1, ERROR
    dl_f1e2_new = Download(
        feed_id=feed1,
        id="f1e2_new",
        published=base_time - timedelta(days=1),
        status=DownloadStatus.ERROR,
        last_error="New error 1",
        source_url="url",
        title="t_err_f1_new",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    # Other status downloads for noise and testing other statuses
    dl_f1q1 = Download(
        feed_id=feed1,
        id="f1q1",
        published=base_time,
        status=DownloadStatus.QUEUED,
        source_url="url",
        title="t_q_f1",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f3d1 = Download(
        feed_id=feed3,
        id="f3d1",
        published=base_time,
        status=DownloadStatus.DOWNLOADED,
        source_url="url",
        title="t_d_f3",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f1_upcoming = Download(
        feed_id=feed1,
        id="f1upcoming",
        published=base_time - timedelta(days=4),  # Older than errors
        status=DownloadStatus.UPCOMING,
        source_url="url",
        title="t_up_f1",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    dl_f2_upcoming = Download(
        feed_id=feed2,
        id="f2upcoming",
        published=base_time - timedelta(days=5),
        status=DownloadStatus.UPCOMING,
        source_url="url",
        title="t_up_f2",
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=1,
    )
    downloads_to_add = [
        dl_f2e1,  # ERROR
        dl_f1e1_old,  # ERROR
        dl_f1e2_new,  # ERROR
        dl_f1q1,  # QUEUED
        dl_f3d1,  # DOWNLOADED
        dl_f1_upcoming,  # UPCOMING
        dl_f2_upcoming,  # UPCOMING
    ]
    for dl_data in downloads_to_add:
        await seed_download(download_db, dl_data)

    # Expected order for all errors: f2e1 (oldest), f1e1_old, f1e2_new (newest)
    all_errors = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.ERROR
    )
    assert len(all_errors) == 3, "Should fetch all 3 ERROR downloads"
    assert [row.id for row in all_errors] == ["f1e2_new", "f1e1_old", "f2e1"]
    for row in all_errors:
        with subtests.test(msg=f"error status for {row.id}"):
            assert row.status == DownloadStatus.ERROR

    feed1_errors = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.ERROR, feed_id=feed1
    )
    assert len(feed1_errors) == 2, "Should fetch 2 ERROR downloads for feed1"
    assert [row.id for row in feed1_errors] == ["f1e2_new", "f1e1_old"]

    limited_errors = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.ERROR, limit=1, offset=0
    )
    assert len(limited_errors) == 1, "Should fetch only 1 error with limit=1"
    assert limited_errors[0].id == "f1e2_new", "Should be the newest overall error"

    # --- Test UPCOMING status ---
    # Expected order for all UPCOMING: f2upcoming (oldest), f1upcoming (newest)
    all_upcoming = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.UPCOMING
    )
    assert len(all_upcoming) == 2, "Should fetch all 2 UPCOMING downloads"
    assert [row.id for row in all_upcoming] == ["f1upcoming", "f2upcoming"]
    for row in all_upcoming:
        with subtests.test(msg=f"upcoming status for {row.id}"):
            assert row.status == DownloadStatus.UPCOMING

    feed1_upcoming = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.UPCOMING, feed_id=feed1
    )
    assert len(feed1_upcoming) == 1, "Should fetch 1 UPCOMING download for feed1"
    assert feed1_upcoming[0].id == "f1upcoming"

    # --- Test QUEUED status (feed1 has one) ---
    feed1_queued = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED, feed_id=feed1
    )
    assert len(feed1_queued) == 1, "Should fetch 1 QUEUED download for feed1"
    assert feed1_queued[0].id == "f1q1"

    # --- Test DOWNLOADED status (feed3_no_match has one) ---
    downloaded_f3 = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.DOWNLOADED, feed_id=feed3
    )
    assert len(downloaded_f3) == 1, "Should fetch 1 DOWNLOADED for feed3_no_match"
    assert downloaded_f3[0].id == "f3d1"

    # --- Test with offset and limit for UPCOMING ---
    upcoming_limit1_offset1 = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.UPCOMING, limit=1, offset=1
    )  # Skips f1upcoming, gets f2upcoming
    assert len(upcoming_limit1_offset1) == 1
    assert upcoming_limit1_offset1[0].id == "f2upcoming"

    # --- Test no downloads for a status/feed combination ---
    no_feed2_queued = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED, feed_id=feed2
    )
    assert len(no_feed2_queued) == 0

    no_skipped_any_feed = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.SKIPPED
    )
    assert len(no_skipped_any_feed) == 0

    # --- Test offset greater than number of downloads ---
    offset_too_high_error = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.ERROR, limit=100, offset=5
    )
    assert len(offset_too_high_error) == 0

    # --- Test no downloads at all (after updating existing downloads to a different status) ---
    await download_db.requeue_downloads(
        feed1, "f1e1_old", from_status=None, cause=QueueCause.RETRY, run_id=None
    )  # ERROR -> QUEUED
    await download_db.requeue_downloads(
        feed1, "f1e2_new", from_status=None, cause=QueueCause.RETRY, run_id=None
    )  # ERROR -> QUEUED
    await download_db.skip_download(
        feed_id=feed2, download_id="f2e1", reason="test"
    )  # ERROR -> SKIPPED

    all_errors_cleared = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.ERROR
    )
    assert len(all_errors_cleared) == 0, (
        "Should return empty list when all ERROR downloads are cleared"
    )

    # Test original upcoming downloads are also gone if we query for them after updates
    await download_db.mark_as_queued_from_upcoming(
        feed_id=feed1, download_id="f1upcoming", run_id=None
    )  # UPCOMING -> QUEUED
    await download_db.mark_as_queued_from_upcoming(
        feed_id=feed2, download_id="f2upcoming", run_id=None
    )  # UPCOMING -> QUEUED
    all_upcoming_cleared = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.UPCOMING
    )
    assert len(all_upcoming_cleared) == 0, (
        "Should return empty list when all UPCOMING downloads are cleared"
    )


@pytest.mark.asyncio
async def test_get_downloads_by_status_date_filtering(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test get_downloads_by_status with published_after and published_before date filtering."""
    base_time = datetime(2023, 6, 15, 12, 0, 0, tzinfo=UTC)
    feed_id = "date_filter_feed"

    # Create the feed that downloads will reference
    feed = Feed(
        id=feed_id,
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url=f"http://example.com/{feed_id}",
        last_successful_sync=base_time,
    )
    await feed_db.upsert_feed(feed)

    # Create downloads with different published dates
    downloads = [
        Download(
            feed_id=feed_id,
            id="old_queued",
            published=base_time - timedelta(days=10),  # Very old
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="Old Queued",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed_id,
            id="mid_queued",
            published=base_time - timedelta(days=5),  # Middle
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="Mid Queued",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed_id,
            id="recent_queued",
            published=base_time - timedelta(days=1),  # Recent
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="Recent Queued",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed_id,
            id="future_queued",
            published=base_time + timedelta(days=2),  # Future
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="Future Queued",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed_id,
            id="old_downloaded",
            published=base_time - timedelta(days=8),  # Old, different status
            status=DownloadStatus.DOWNLOADED,
            source_url="url",
            title="Old Downloaded",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
    ]

    for dl in downloads:
        await seed_download(download_db, dl)

    # Test published_after filtering (inclusive)
    after_cutoff = base_time - timedelta(days=6)
    after_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=after_cutoff,
    )
    after_ids = [dl.id for dl in after_filtered]
    # Should include: mid_queued (day -5), recent_queued (day -1), future_queued (day +2)
    # Should exclude: old_queued (day -10)
    assert len(after_filtered) == 3
    assert set(after_ids) == {"mid_queued", "recent_queued", "future_queued"}

    # Test published_before filtering (exclusive)
    before_cutoff = base_time - timedelta(days=2)
    before_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_before=before_cutoff,
    )
    before_ids = [dl.id for dl in before_filtered]
    # Should include: old_queued (day -10), mid_queued (day -5)
    # Should exclude: recent_queued (day -1), future_queued (day +2)
    assert len(before_filtered) == 2
    assert set(before_ids) == {"old_queued", "mid_queued"}

    # Test both published_after and published_before together (date range)
    range_after = base_time - timedelta(days=6)
    range_before = base_time - timedelta(days=2)
    range_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=range_after,
        published_before=range_before,
    )
    range_ids = [dl.id for dl in range_filtered]
    # Should include: mid_queued (day -5)
    # Should exclude: old_queued (day -10, before range), recent_queued (day -1, after range), future_queued (day +2, after range)
    assert len(range_filtered) == 1
    assert range_ids == ["mid_queued"]

    # Test date filtering with different status
    old_downloaded_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.DOWNLOADED,
        feed_id=feed_id,
        published_before=base_time - timedelta(days=7),
    )
    assert len(old_downloaded_filtered) == 1
    assert old_downloaded_filtered[0].id == "old_downloaded"

    # Test date filtering that excludes everything
    far_future_after = base_time + timedelta(days=10)
    empty_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=far_future_after,
    )
    assert len(empty_filtered) == 0

    # Test date filtering that includes everything
    far_past_after = base_time - timedelta(days=20)
    all_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=far_past_after,
    )
    assert len(all_filtered) == 4  # All 4 QUEUED downloads

    # Test date filtering works correctly with ordering (newest first)
    ordered_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=base_time - timedelta(days=6),
    )
    ordered_ids = [dl.id for dl in ordered_filtered]
    # Should be ordered newest first: future_queued, recent_queued, mid_queued
    assert ordered_ids == ["future_queued", "recent_queued", "mid_queued"]

    # Test date filtering with limit and offset
    limited_filtered = await download_db.get_downloads_by_status(
        status_to_filter=DownloadStatus.QUEUED,
        feed_id=feed_id,
        published_after=base_time - timedelta(days=6),
        limit=2,
        offset=1,
    )
    limited_ids = [dl.id for dl in limited_filtered]
    # Should skip first (future_queued) and get next 2: recent_queued, mid_queued
    assert limited_ids == ["recent_queued", "mid_queued"]


# --- Tests for DownloadDatabase.count_downloads_by_status ---


@pytest.mark.asyncio
async def test_count_downloads_by_status(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test counting downloads by status with and without feed filtering."""
    base_time = datetime(2023, 1, 15, 12, 0, 0, tzinfo=UTC)
    feed1 = "count_feed1"
    feed2 = "count_feed2"

    # Create the feeds that downloads will reference
    for feed_id in [feed1, feed2]:
        feed = Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url=f"http://example.com/{feed_id}",
            last_successful_sync=base_time,
        )
        await feed_db.upsert_feed(feed)

    # Add downloads with various statuses
    downloads = [
        Download(
            feed_id=feed1,
            id="q1",
            published=base_time,
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="queued1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed1,
            id="q2",
            published=base_time,
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="queued2",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed1,
            id="d1",
            published=base_time,
            status=DownloadStatus.DOWNLOADED,
            source_url="url",
            title="downloaded1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed1,
            id="u1",
            published=base_time,
            status=DownloadStatus.UPCOMING,
            source_url="url",
            title="upcoming1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed2,
            id="q3",
            published=base_time,
            status=DownloadStatus.QUEUED,
            source_url="url",
            title="queued3",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed2,
            id="e1",
            published=base_time,
            status=DownloadStatus.ERROR,
            source_url="url",
            title="error1",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
        Download(
            feed_id=feed2,
            id="u2",
            published=base_time,
            status=DownloadStatus.UPCOMING,
            source_url="url",
            title="upcoming2",
            ext="mp4",
            mime_type="video/mp4",
            filesize=1024,
            duration=1,
        ),
    ]

    for dl in downloads:
        await seed_download(download_db, dl)

    # Test counting single status across all feeds
    queued_count = await download_db.count_downloads_by_status(DownloadStatus.QUEUED)
    assert queued_count == 3

    downloaded_count = await download_db.count_downloads_by_status(
        DownloadStatus.DOWNLOADED
    )
    assert downloaded_count == 1

    error_count = await download_db.count_downloads_by_status(DownloadStatus.ERROR)
    assert error_count == 1

    upcoming_count = await download_db.count_downloads_by_status(
        DownloadStatus.UPCOMING
    )
    assert upcoming_count == 2

    # Test counting single status with feed filter
    feed1_queued = await download_db.count_downloads_by_status(
        DownloadStatus.QUEUED, feed_id=feed1
    )
    assert feed1_queued == 2

    feed2_queued = await download_db.count_downloads_by_status(
        DownloadStatus.QUEUED, feed_id=feed2
    )
    assert feed2_queued == 1

    feed1_downloaded = await download_db.count_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed1
    )
    assert feed1_downloaded == 1

    feed2_downloaded = await download_db.count_downloads_by_status(
        DownloadStatus.DOWNLOADED, feed_id=feed2
    )
    assert feed2_downloaded == 0

    # Test counting multiple statuses across all feeds
    active_count = await download_db.count_downloads_by_status(
        [DownloadStatus.QUEUED, DownloadStatus.UPCOMING]
    )
    assert active_count == 5  # 3 QUEUED + 2 UPCOMING

    processing_count = await download_db.count_downloads_by_status(
        [DownloadStatus.QUEUED, DownloadStatus.DOWNLOADED, DownloadStatus.ERROR]
    )
    assert processing_count == 5  # 3 QUEUED + 1 DOWNLOADED + 1 ERROR

    # Test counting multiple statuses with feed filter
    feed1_active = await download_db.count_downloads_by_status(
        [DownloadStatus.QUEUED, DownloadStatus.UPCOMING], feed_id=feed1
    )
    assert feed1_active == 3  # 2 QUEUED + 1 UPCOMING

    feed2_active = await download_db.count_downloads_by_status(
        [DownloadStatus.QUEUED, DownloadStatus.UPCOMING], feed_id=feed2
    )
    assert feed2_active == 2  # 1 QUEUED + 1 UPCOMING

    # Test counting status that doesn't exist
    archived_count = await download_db.count_downloads_by_status(
        DownloadStatus.ARCHIVED
    )
    assert archived_count == 0

    # Test counting multiple statuses where none exist
    empty_count = await download_db.count_downloads_by_status(
        [DownloadStatus.ARCHIVED, DownloadStatus.SKIPPED]
    )
    assert empty_count == 0

    # Test with empty list (edge case)
    empty_list_count = await download_db.count_downloads_by_status([])
    assert empty_list_count == 0


# --- Tests for Download.from_row ---


@pytest.mark.asyncio
async def test_upsert_download_with_default_timestamps(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test that SQLModel default_factory sets timestamps when not explicitly provided."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)

    # Create the feed that downloads will reference
    feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="http://example.com/test_feed",
        last_successful_sync=base_time,
    )
    await feed_db.upsert_feed(feed)

    # Create a download without explicitly setting timestamp fields
    # This allows SQLModel default_factory to set them
    download_with_defaults = Download(
        feed_id=feed.id,
        id="test_default_timestamps",
        source_url="http://example.com/video1",
        title="Test Video with Default Timestamps",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        duration=120,
        status=DownloadStatus.QUEUED,
        filesize=1024,
        retries=0,
    )

    # Insert the download
    await seed_download(download_db, download_with_defaults)

    # Retrieve and verify timestamps were set by SQLModel default_factory
    retrieved = await download_db.get_download_by_id(feed.id, "test_default_timestamps")

    assert retrieved.discovered_at is not None, (
        "discovered_at should be set by SQLModel default_factory"
    )
    assert retrieved.updated_at is not None, (
        "updated_at should be set by SQLModel default_factory"
    )

    # Verify the timestamps are reasonable (within a few seconds of now)
    current_time = datetime.now(UTC)
    time_diff_discovered = abs((current_time - retrieved.discovered_at).total_seconds())
    time_diff_updated = abs((current_time - retrieved.updated_at).total_seconds())

    assert time_diff_discovered < 5, "discovered_at should be close to current time"
    assert time_diff_updated < 5, "updated_at should be close to current time"


@pytest.mark.asyncio
async def test_database_triggers_update_timestamps(
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Test that database triggers correctly update timestamps with proper timezone format."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)

    # First create the feed
    feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="http://example.com/channel",
        last_successful_sync=base_time,
    )
    await feed_db.upsert_feed(feed)

    # Create a download with explicit timestamps
    download = Download(
        feed_id="test_feed",
        id="test_triggers",
        source_url="http://example.com/video1",
        title="Test Video for Triggers",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        duration=120,
        status=DownloadStatus.QUEUED,
        filesize=1024,
        retries=0,
    )

    # Insert the download
    await seed_download(download_db, download)

    # Record the initial timestamps
    initial_retrieved = await download_db.get_download_by_id(
        "test_feed", "test_triggers"
    )
    initial_updated_at = initial_retrieved.updated_at
    initial_downloaded_at = initial_retrieved.downloaded_at

    # Verify initial state
    assert initial_downloaded_at is None, "downloaded_at should be None initially"

    # Wait a moment to ensure timestamp differences
    await asyncio.sleep(1.2)

    # Update the download to trigger the updated_at trigger
    # Change the title to trigger UPDATE (title is not in exclude_columns)
    async with download_db._db.session() as session:
        stmt = (
            update(Download)
            .where(
                col(Download.feed_id) == "test_feed",
                col(Download.id) == "test_triggers",
            )
            .values(title="Updated Title")
        )
        await session.execute(stmt)
        await session.commit()

    # Check that updated_at was changed by trigger
    after_update = await download_db.get_download_by_id("test_feed", "test_triggers")
    assert after_update.updated_at is not None, "updated_at should not be None"
    assert after_update.updated_at != initial_updated_at, (
        "updated_at should be changed by trigger"
    )
    assert after_update.updated_at.tzinfo == UTC, "updated_at should have UTC timezone"
    assert after_update.downloaded_at is None, "downloaded_at should still be None"

    # Wait a moment to ensure timestamp differences
    await asyncio.sleep(1.2)

    # Mark as downloaded to trigger the downloaded_at trigger
    await download_db.mark_as_downloaded(
        "test_feed",
        "test_triggers",
        ext="mp4",
        mime_type="video/mp4",
        filesize=2048,
        duration=60,
        download_logs="",
        thumbnail_ext=None,
        from_status=DownloadStatus.QUEUED,
        seconds_taken=1,
        queue_transcription=False,
        run_id=None,
    )

    # Check that both updated_at and downloaded_at were set by triggers
    final_retrieved = await download_db.get_download_by_id("test_feed", "test_triggers")

    # Both should be set and have proper timezone
    assert final_retrieved.updated_at is not None, "updated_at should not be None"
    assert final_retrieved.updated_at != after_update.updated_at, (
        "updated_at should be updated again"
    )
    assert final_retrieved.updated_at.tzinfo == UTC, (
        "updated_at should have UTC timezone"
    )
    assert final_retrieved.downloaded_at is not None, (
        "downloaded_at should be set by trigger"
    )
    assert final_retrieved.downloaded_at.tzinfo == UTC, (
        "downloaded_at should have UTC timezone"
    )

    # Verify timestamps are reasonable (within a few seconds of now)
    current_time = datetime.now(UTC)
    updated_diff = abs((current_time - final_retrieved.updated_at).total_seconds())
    downloaded_diff = abs(
        (current_time - final_retrieved.downloaded_at).total_seconds()
    )

    assert updated_diff < 5, "updated_at should be close to current time"
    assert downloaded_diff < 5, "downloaded_at should be close to current time"


@pytest.mark.asyncio
async def test_bump_retries_non_existent_download(download_db: DownloadDatabase):
    """Test bumping retries for a download that doesn't exist."""
    with pytest.raises(DownloadNotFoundError) as e:
        await download_db.bump_retries(
            feed_id="non_existent_feed",
            download_id="non_existent_id",
            error_message="Test error",
            max_allowed_errors=3,
            from_status=DownloadStatus.QUEUED,
            output=None,
            run_id=None,
        )
    assert e.value.feed_id == "non_existent_feed"
    assert e.value.download_id == "non_existent_id"


@pytest.mark.asyncio
async def test_bump_retries_below_max(
    download_db: DownloadDatabase, sample_download_upcoming: Download
):
    """Test bumping retries when new count is below max_allowed_errors."""
    await seed_download(download_db, sample_download_upcoming)

    new_retries, final_status, did_transition = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="First error",
        max_allowed_errors=3,
        from_status=sample_download_upcoming.status,
        output=None,
        run_id=None,
    )

    assert new_retries == 1
    assert final_status == DownloadStatus.UPCOMING
    assert not did_transition

    updated_row = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert updated_row is not None
    assert updated_row.retries == 1
    assert updated_row.status == DownloadStatus.UPCOMING
    assert updated_row.last_error == "First error"


@pytest.mark.asyncio
async def test_bump_retries_reaches_max(
    download_db: DownloadDatabase, sample_download_upcoming: Download
):
    """Test bumping retries when new count reaches max_allowed_errors."""
    sample_download_upcoming.retries = 2
    await seed_download(download_db, sample_download_upcoming)

    new_retries, final_status, did_transition = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="Third error - reaching max",
        max_allowed_errors=3,
        from_status=sample_download_upcoming.status,
        output=None,
        run_id=None,
    )

    assert new_retries == 3
    assert final_status == DownloadStatus.ERROR
    assert did_transition

    updated_row = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert updated_row is not None
    assert updated_row.retries == 3
    assert updated_row.status == DownloadStatus.ERROR
    assert updated_row.last_error == "Third error - reaching max"


@pytest.mark.asyncio
async def test_bump_retries_exceeds_max(
    download_db: DownloadDatabase, sample_download_upcoming: Download
):
    """Test bumping retries when new count would exceed max_allowed_errors."""
    sample_download_upcoming.retries = 3
    await seed_download(download_db, sample_download_upcoming)

    new_retries, final_status, did_transition = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="Fourth error - exceeds max from upcoming",
        max_allowed_errors=3,
        from_status=sample_download_upcoming.status,
        output=None,
        run_id=None,
    )

    assert new_retries == 4
    assert final_status == DownloadStatus.ERROR
    assert did_transition

    updated_row = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert updated_row is not None
    assert updated_row.retries == 4
    assert updated_row.status == DownloadStatus.ERROR
    assert updated_row.last_error == "Fourth error - exceeds max from upcoming"


@pytest.mark.asyncio
async def test_bump_retries_already_error_status(
    download_db: DownloadDatabase, sample_download_upcoming: Download
):
    """Test bumping retries when the item is already in ERROR state."""
    # Modify fixture to be in ERROR state initially
    sample_download_upcoming.status = DownloadStatus.ERROR
    sample_download_upcoming.retries = 5
    sample_download_upcoming.last_error = "Previous major error"
    await seed_download(download_db, sample_download_upcoming)

    (
        new_retries,
        final_status,
        did_transition_to_error_state,
    ) = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="Another error while already in ERROR state",
        max_allowed_errors=3,
        from_status=sample_download_upcoming.status,
        output=None,
        run_id=None,
    )

    assert new_retries == 6
    assert final_status == DownloadStatus.ERROR
    assert not did_transition_to_error_state  # Should be False as it was already ERROR

    updated_row = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert updated_row is not None
    assert updated_row.retries == 6
    assert updated_row.status == DownloadStatus.ERROR
    assert updated_row.last_error == "Another error while already in ERROR state"


@pytest.mark.asyncio
async def test_bump_retries_max_errors_is_one(
    download_db: DownloadDatabase, sample_download_upcoming: Download
):
    """Test bumping retries transitions to ERROR immediately if max_allowed_errors is 1."""
    await seed_download(download_db, sample_download_upcoming)

    new_retries, final_status, did_transition = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="First and only error allowed",
        max_allowed_errors=1,
        from_status=sample_download_upcoming.status,
        output=None,
        run_id=None,
    )

    assert new_retries == 1
    assert final_status == DownloadStatus.ERROR
    assert did_transition

    updated_row = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert updated_row is not None
    assert updated_row.retries == 1
    assert updated_row.status == DownloadStatus.ERROR
    assert updated_row.last_error == "First and only error allowed"


# --- Tests validating computed total_downloads column ---


@pytest.mark.asyncio
async def test_total_downloads_computed_column(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
):
    """Verify that total_downloads is computed correctly based on DOWNLOADED status."""
    base_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)

    feed = Feed(
        id="feed_computed_test",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="http://example.com/channel",
        last_successful_sync=base_time,
    )
    await feed_db.upsert_feed(feed)

    # Initially should be 0
    assert (await feed_db.get_feed_by_id(feed.id)).total_downloads == 0

    # Add a QUEUED download - should not count
    queued_download = Download(
        feed_id=feed.id,
        id="queued_video",
        source_url="http://example.com/queued_video",
        title="Queued Video",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=60,
        status=DownloadStatus.QUEUED,
    )
    await seed_download(download_db, queued_download)
    assert (await feed_db.get_feed_by_id(feed.id)).total_downloads == 0

    # Add a DOWNLOADED download - should count
    downloaded_download = Download(
        feed_id=feed.id,
        id="downloaded_video",
        source_url="http://example.com/downloaded_video",
        title="Downloaded Video",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=60,
        status=DownloadStatus.DOWNLOADED,
    )
    await seed_download(download_db, downloaded_download)
    assert (await feed_db.get_feed_by_id(feed.id)).total_downloads == 1

    # Add another DOWNLOADED download - should count
    downloaded_download2 = Download(
        feed_id=feed.id,
        id="downloaded_video2",
        source_url="http://example.com/downloaded_video2",
        title="Downloaded Video 2",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=60,
        status=DownloadStatus.DOWNLOADED,
    )
    await seed_download(download_db, downloaded_download2)
    assert (await feed_db.get_feed_by_id(feed.id)).total_downloads == 2

    # Archive one downloaded item - should reduce count
    await download_db.archive_download(
        feed.id,
        "downloaded_video",
        DownloadStatus.DOWNLOADED,
        ArchiveRule.KEEP_LAST,
        None,
    )
    assert (await feed_db.get_feed_by_id(feed.id)).total_downloads == 1


@pytest.mark.asyncio
async def test_list_downloads_and_grouped_status_counts(
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
) -> None:
    """Listing filters combine, pages newest first, and counts every match.

    A downloaded episode its transcribing feed holds lists and counts as
    PROCESSING; one already released stays DOWNLOADED while it is queued.
    """
    base_time = datetime(2025, 1, 10, 12, 0, tzinfo=UTC)
    for fid in ("admin_feed_1", "admin_feed_2"):
        await feed_db.upsert_feed(
            Feed(
                id=fid,
                is_enabled=True,
                source_type=SourceType.CHANNEL,
                source_url=f"https://example.com/{fid}",
                last_successful_sync=base_time,
                transcribe=fid == "admin_feed_1",
            )
        )

    for dl_id, fid, status, offset_days, title, released_at in [
        ("d1", "admin_feed_1", DownloadStatus.DOWNLOADED, 1, "Ep. 083 Intro", None),
        ("d2", "admin_feed_1", DownloadStatus.ERROR, 2, "Ep. 084 Main", None),
        (
            "d3",
            "admin_feed_1",
            DownloadStatus.DOWNLOADED,
            3,
            "ep. 084 100% Bonus",
            base_time,
        ),
        ("d4", "admin_feed_2", DownloadStatus.QUEUED, 1, "Ep. 084 Main", None),
    ]:
        await seed_download(
            download_db,
            Download(
                feed_id=fid,
                id=dl_id,
                source_url=f"https://example.com/{dl_id}",
                title=title,
                published=base_time + timedelta(days=offset_days),
                ext="mp4",
                mime_type="video/mp4",
                filesize=100,
                duration=60,
                status=status,
                transcription_queued_at=base_time
                if status == DownloadStatus.DOWNLOADED
                else None,
                released_at=released_at,
            ),
        )

    async def list_ids(**filters: Any) -> tuple[list[str], int]:
        arguments: dict[str, Any] = {
            "status": None,
            "title_query": None,
            "published_after": None,
            "published_before": None,
            "limit": 10,
            "offset": 0,
            "editor_on": False,
            **filters,
        }
        page, total = await download_db.list_downloads("admin_feed_1", **arguments)
        return [d.id for d, _ in page], total

    assert await list_ids() == (["d3", "d2", "d1"], 3)
    assert await list_ids(limit=1, offset=1) == (["d2"], 3)
    assert await list_ids(status=ShownStatus.ERROR) == (["d2"], 1)
    assert await list_ids(status=ShownStatus.PROCESSING) == (["d1"], 1)
    assert await list_ids(status=ShownStatus.DOWNLOADED) == (["d3"], 1)
    assert await list_ids(title_query="EP. 084") == (["d3", "d2"], 2)
    assert await list_ids(title_query="100%") == (["d3"], 1)
    assert await list_ids(title_query="4%") == ([], 0)
    assert await list_ids(
        published_after=base_time + timedelta(days=2),
        published_before=base_time + timedelta(days=3),
    ) == (["d2"], 1)

    counts = await download_db.count_downloads_by_feed_and_status(editor_on=False)
    assert counts["admin_feed_1"] == {
        ShownStatus.PROCESSING: 1,
        ShownStatus.DOWNLOADED: 1,
        ShownStatus.ERROR: 1,
    }
    assert counts["admin_feed_2"] == {ShownStatus.QUEUED: 1}


# --- Every status change writes its event ---

_EVENT_OF_STATUS = {
    DownloadStatus.QUEUED: EventType.QUEUED,
    DownloadStatus.UPCOMING: EventType.UPCOMING,
    DownloadStatus.DOWNLOADED: EventType.DOWNLOADED,
    DownloadStatus.ERROR: EventType.FAILED,
    DownloadStatus.ARCHIVED: EventType.ARCHIVED,
    DownloadStatus.SKIPPED: EventType.SKIPPED,
}


async def _insert_queued(db: DownloadDatabase, d: Download) -> None:
    await db.insert_download_if_absent(d, QueueCause.DISCOVERED, "run_1")


async def _insert_upcoming(db: DownloadDatabase, d: Download) -> None:
    d.status = DownloadStatus.UPCOMING
    await db.insert_download_if_absent(d, QueueCause.DISCOVERED, "run_1")


async def _update_to_queued(db: DownloadDatabase, d: Download) -> None:
    previous = d.status
    d.status = DownloadStatus.QUEUED
    await db.update_download(d, previous, [], "run_1")


async def _update_to_upcoming(db: DownloadDatabase, d: Download) -> None:
    previous = d.status
    d.status = DownloadStatus.UPCOMING
    await db.update_download(d, previous, [], "run_1")


async def _queue_from_upcoming(db: DownloadDatabase, d: Download) -> None:
    await db.mark_as_queued_from_upcoming(d.feed_id, d.id, "run_1")


async def _requeue(db: DownloadDatabase, d: Download) -> None:
    await db.requeue_downloads(d.feed_id, [d.id], None, QueueCause.RETRY, "run_1")


async def _mark_downloaded(db: DownloadDatabase, d: Download) -> None:
    await db.mark_as_downloaded(
        d.feed_id,
        d.id,
        ext="mp3",
        mime_type="audio/mpeg",
        filesize=1_000,
        duration=60,
        download_logs="logs",
        thumbnail_ext=None,
        from_status=d.status,
        seconds_taken=3,
        queue_transcription=False,
        run_id="run_1",
    )


async def _skip(db: DownloadDatabase, d: Download) -> None:
    await db.skip_download(d.feed_id, d.id, "A duplicate of ep2.")


async def _archive(db: DownloadDatabase, d: Download) -> None:
    await db.archive_download(d.feed_id, d.id, d.status, ArchiveRule.SINCE, "run_1")


async def _fail_finally(db: DownloadDatabase, d: Download) -> None:
    await db.bump_retries(d.feed_id, d.id, "HTTP 403", 1, d.status, "out", "run_1")


# (name, status the download starts in or None for none, the transition,
# the status it must end in)
_TRANSITIONS = [
    ("insert_download_if_absent", None, _insert_queued, DownloadStatus.QUEUED),
    ("insert_download_if_absent", None, _insert_upcoming, DownloadStatus.UPCOMING),
    (
        "update_download",
        DownloadStatus.ERROR,
        _update_to_queued,
        DownloadStatus.QUEUED,
    ),
    (
        "update_download",
        DownloadStatus.QUEUED,
        _update_to_upcoming,
        DownloadStatus.UPCOMING,
    ),
    (
        "mark_as_queued_from_upcoming",
        DownloadStatus.UPCOMING,
        _queue_from_upcoming,
        DownloadStatus.QUEUED,
    ),
    ("requeue_downloads", DownloadStatus.SKIPPED, _requeue, DownloadStatus.QUEUED),
    (
        "mark_as_downloaded",
        DownloadStatus.QUEUED,
        _mark_downloaded,
        DownloadStatus.DOWNLOADED,
    ),
    ("skip_download", DownloadStatus.DOWNLOADED, _skip, DownloadStatus.SKIPPED),
    ("archive_download", DownloadStatus.DOWNLOADED, _archive, DownloadStatus.ARCHIVED),
    ("bump_retries", DownloadStatus.QUEUED, _fail_finally, DownloadStatus.ERROR),
]

# Public methods that never change a download's status.
_NO_STATUS_CHANGE = {
    "refresh_download_metadata",
    "record_failed_redownload",
    "set_download_logs",
    "set_thumbnail_extension",
    "set_transcript_metadata",
    "delete_download",
    "get_downloads_to_prune_by_keep_last",
    "get_downloads_to_prune_by_since",
    "get_download_by_id",
    "get_downloads_by_ids",
    "get_downloads_by_status",
    "get_download_ids_by_status",
    "count_downloads_by_status",
    "list_downloads",
    "count_downloads_by_feed_and_status",
    "queue_transcriptions",
    "dequeue_transcriptions",
    "next_transcription",
    "count_queued_transcriptions",
    "finish_transcription",
    "fail_transcription",
    "next_for_editor",
    "queue_edits",
    "editor_failures",
    "fail_edit",
    "queue_chapters",
    "next_for_chapters",
    "write_chapters",
    "release",
    "feeds_to_release",
    "get_shown_downloads",
}


def test_every_download_db_write_is_classified() -> None:
    """A new DownloadDatabase method must be added to the transitions below or declared statusless."""
    public = {
        name
        for name, member in inspect.getmembers(DownloadDatabase)
        if not name.startswith("_") and inspect.iscoroutinefunction(member)
    }

    assert public == {name for name, *_ in _TRANSITIONS} | _NO_STATUS_CHANGE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("_name", "start", "transition", "end"),
    _TRANSITIONS,
    ids=[f"{name}-{end}" for name, _, _, end in _TRANSITIONS],
)
async def test_every_status_change_writes_its_event(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
    _name: str,
    start: DownloadStatus | None,
    transition: Callable[[DownloadDatabase, Download], Awaitable[None]],
    end: DownloadStatus,
) -> None:
    """Each transition leaves exactly one event of the new status, in its run."""
    download = sample_download_queued.model_copy()
    if start is not None:
        download.status = start
        await seed_download(download_db, download)

    await transition(download_db, download.model_copy())

    stored = await download_db.get_download_by_id(download.feed_id, download.id)
    events, _ = await EventDatabase(db_core).list_events(
        feed_id=download.feed_id,
        download_id=download.id,
        run_id=None,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    assert stored.status == end
    assert [event.type for event in events] == [_EVENT_OF_STATUS[end]]
    expected_run = None if end == DownloadStatus.SKIPPED else "run_1"
    assert events[0].run_id == expected_run


@pytest.mark.asyncio
async def test_failed_event_carries_the_attempt_and_its_output(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
) -> None:
    """A failed attempt records which attempt it was, whether anypod gave up, and the output's last lines."""
    await seed_download(download_db, sample_download_queued)
    output = "\n".join(f"line {n}" for n in range(1, 31)) + "\n\nERROR: HTTP 403\n"

    for _ in range(2):
        current = await download_db.get_download_by_id(
            sample_download_queued.feed_id, sample_download_queued.id
        )
        await download_db.bump_retries(
            current.feed_id, current.id, "HTTP 403", 2, current.status, output, "run_1"
        )

    events, _ = await EventDatabase(db_core).list_events(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
        run_id=None,
        query=None,
        types=[EventType.FAILED],
        since=None,
        until=None,
        limit=10,
    )
    newest, first = events
    assert (first.detail["attempt"], first.detail["gave_up"]) == (1, False)
    assert (newest.detail["attempt"], newest.detail["gave_up"]) == (2, True)
    assert newest.detail["error"] == "HTTP 403"
    assert newest.detail["output"].splitlines() == [
        *(f"line {n}" for n in range(12, 31)),
        "ERROR: HTTP 403",
    ]
    assert newest.summary == (
        "Attempt 2 of 2 failed, so it is now ERROR until retried: HTTP 403"
    )


@pytest.mark.asyncio
async def test_failed_event_keeps_the_tail_of_an_output_with_a_huge_line(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
) -> None:
    """One huge line cannot make a huge row: the output keeps its last 4,000 characters."""
    await seed_download(download_db, sample_download_queued)
    output = "x" * 1_000_000 + "\nERROR: HTTP 403"

    await download_db.bump_retries(
        sample_download_queued.feed_id,
        sample_download_queued.id,
        "HTTP 403",
        3,
        sample_download_queued.status,
        output,
        "run_1",
    )

    [event], _ = await EventDatabase(db_core).list_events(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
        run_id=None,
        query=None,
        types=[EventType.FAILED],
        since=None,
        until=None,
        limit=10,
    )
    assert event.detail["output"] == "x" * 3984 + "\nERROR: HTTP 403"


@pytest.mark.asyncio
async def test_skipped_event_carries_the_reason(
    download_db: DownloadDatabase,
    db_core: SqlalchemyCore,
    sample_download_queued: Download,
) -> None:
    """Removing a download records the reason its caller gave, once.

    Removing it again, as a retry of a removal that failed part way does,
    changes nothing and records nothing.
    """
    sample_download_queued.status = DownloadStatus.DOWNLOADED
    await seed_download(download_db, sample_download_queued)

    await download_db.skip_download(
        sample_download_queued.feed_id, sample_download_queued.id, "A duplicate of ep2."
    )
    await download_db.skip_download(
        sample_download_queued.feed_id, sample_download_queued.id, "Removed again."
    )

    events, _ = await EventDatabase(db_core).list_events(
        feed_id=sample_download_queued.feed_id,
        download_id=sample_download_queued.id,
        run_id=None,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    assert [(e.type, e.detail, e.summary) for e in events] == [
        (
            EventType.SKIPPED,
            {"reason": "A duplicate of ep2."},
            "Removed from the feed: A duplicate of ep2.",
        )
    ]
