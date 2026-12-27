# pyright: reportPrivateUsage=false

"""Tests for the DownloadDatabase and Download model functionality."""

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
        feed_id, [dl_id], from_status=None, cause=QueueCause.RETRY, run_id=None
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
        [dl_id],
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
    with pytest.raises(DownloadNotFoundError) as error:
        await download_db.archive_download(
            "bad", "missing", DownloadStatus.QUEUED, ArchiveRule.KEEP_LAST, None
        )
    assert (error.value.feed_id, error.value.download_id) == ("bad", "missing")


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
    """Requeueing resets every listed download, and refuses an ID the feed lacks."""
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
async def test_bulk_requeue_requires_status(download_db: DownloadDatabase):
    """Bulk requeue without from_status should raise an error for safety."""
    with pytest.raises(DatabaseOperationError):
        await download_db.requeue_downloads(
            "any_feed", None, from_status=None, cause=QueueCause.RETRY, run_id=None
        )


_PRUNE_BASE = datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def prune_feed(feed_db: FeedDatabase, download_db: DownloadDatabase) -> str:
    """A feed with a download in each status, a day apart, beside another feed's download."""
    for feed_id in ("prune_feed", "other_feed"):
        await feed_db.upsert_feed(
            Feed(
                id=feed_id,
                source_type=SourceType.CHANNEL,
                source_url=f"http://example.com/{feed_id}",
                last_successful_sync=_PRUNE_BASE,
            )
        )
    for feed_id, download_id, day, status in (
        ("prune_feed", "queued_new", 1, DownloadStatus.QUEUED),
        ("prune_feed", "archived", -1, DownloadStatus.ARCHIVED),
        ("prune_feed", "downloaded_new", -2, DownloadStatus.DOWNLOADED),
        ("prune_feed", "error", -4, DownloadStatus.ERROR),
        ("prune_feed", "downloaded_old", -5, DownloadStatus.DOWNLOADED),
        ("prune_feed", "upcoming", -6, DownloadStatus.UPCOMING),
        ("prune_feed", "skipped", -7, DownloadStatus.SKIPPED),
        ("other_feed", "other", -5, DownloadStatus.DOWNLOADED),
    ):
        await seed_download(
            download_db,
            Download(
                feed_id=feed_id,
                id=download_id,
                published=_PRUNE_BASE + timedelta(days=day),
                status=status,
                source_url="url",
                title=download_id,
                ext="mp4",
                mime_type="video/mp4",
                filesize=1024,
                duration=1,
            ),
        )
    return "prune_feed"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("keep_last", "pruned"),
    [(2, {"error", "downloaded_old", "upcoming"}), (5, set[str]())],
)
async def test_get_downloads_to_prune_by_keep_last(
    download_db: DownloadDatabase, prune_feed: str, keep_last: int, pruned: set[str]
) -> None:
    """Only the feed's downloads past the newest ``keep_last`` are pruned; ARCHIVED and SKIPPED ones neither count nor go."""
    found = await download_db.get_downloads_to_prune_by_keep_last(prune_feed, keep_last)

    assert {download.id for download in found} == pruned


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("day", "pruned"),
    [
        (-3, {"error", "downloaded_old", "upcoming"}),
        (2, {"queued_new", "downloaded_new", "error", "downloaded_old", "upcoming"}),
    ],
)
async def test_get_downloads_to_prune_by_since(
    download_db: DownloadDatabase, prune_feed: str, day: int, pruned: set[str]
) -> None:
    """Only the feed's downloads published before the cutoff are pruned, except ARCHIVED and SKIPPED ones."""
    found = await download_db.get_downloads_to_prune_by_since(
        prune_feed, _PRUNE_BASE + timedelta(days=day)
    )

    assert {download.id for download in found} == pruned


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
        [download.id],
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
    feed_db: FeedDatabase, download_db: DownloadDatabase
):
    """Status, feed, limit and an inclusive earliest date each narrow the list, newest first."""
    base = datetime(2023, 1, 15, 12, 0, 0, tzinfo=UTC)
    for feed_id in ("feed1", "feed2"):
        await feed_db.upsert_feed(
            Feed(
                id=feed_id,
                source_type=SourceType.CHANNEL,
                source_url=f"http://example.com/{feed_id}",
                last_successful_sync=base,
            )
        )
    for feed_id, download_id, day, status in (
        ("feed1", "middle", 2, DownloadStatus.ERROR),
        ("feed1", "newest", 3, DownloadStatus.ERROR),
        ("feed2", "oldest", 1, DownloadStatus.ERROR),
        ("feed1", "queued", 4, DownloadStatus.QUEUED),
    ):
        await seed_download(
            download_db,
            Download(
                feed_id=feed_id,
                id=download_id,
                published=base + timedelta(days=day),
                status=status,
                source_url="url",
                title=download_id,
                ext="mp4",
                mime_type="video/mp4",
                filesize=1024,
                duration=1,
            ),
        )
    error = DownloadStatus.ERROR

    every = await download_db.get_downloads_by_status(error)
    of_feed = await download_db.get_downloads_by_status(error, feed_id="feed1")
    limited = await download_db.get_downloads_by_status(error, limit=1)
    since = await download_db.get_downloads_by_status(
        error, published_after=base + timedelta(days=2)
    )
    skipped = await download_db.get_downloads_by_status(DownloadStatus.SKIPPED)

    assert [d.id for d in every] == ["newest", "middle", "oldest"]
    assert [d.id for d in of_feed] == ["newest", "middle"]
    assert [d.id for d in limited] == ["newest"]
    assert [d.id for d in since] == ["newest", "middle"]
    assert skipped == []


@pytest.mark.asyncio
async def test_the_database_stamps_discovery_and_download(
    download_db: DownloadDatabase, sample_download_queued: Download
):
    """A new row gets its discovery time, and marking it downloaded its download time."""
    feed_id, dl_id = sample_download_queued.feed_id, sample_download_queued.id
    await seed_download(download_db, sample_download_queued)
    queued = await download_db.get_download_by_id(feed_id, dl_id)

    await download_db.mark_as_downloaded(
        feed_id,
        dl_id,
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

    downloaded = await download_db.get_download_by_id(feed_id, dl_id)
    assert queued.downloaded_at is None
    assert queued.discovered_at is not None
    assert downloaded.downloaded_at is not None
    recently = datetime.now(UTC) - timedelta(seconds=5)
    assert recently < queued.discovered_at <= datetime.now(UTC)
    assert recently < downloaded.downloaded_at <= datetime.now(UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "retries", "final_status", "transitioned"),
    [
        (DownloadStatus.UPCOMING, 0, DownloadStatus.UPCOMING, False),
        (DownloadStatus.UPCOMING, 2, DownloadStatus.ERROR, True),
        (DownloadStatus.UPCOMING, 3, DownloadStatus.ERROR, True),
        (DownloadStatus.ERROR, 5, DownloadStatus.ERROR, False),
    ],
    ids=["below-max", "reaches-max", "past-max", "already-error"],
)
async def test_bump_retries(
    download_db: DownloadDatabase,
    sample_download_upcoming: Download,
    status: DownloadStatus,
    retries: int,
    final_status: DownloadStatus,
    transitioned: bool,
):
    """A failure adds a retry, and the download turns ERROR once at the maximum of 3."""
    sample_download_upcoming.status = status
    sample_download_upcoming.retries = retries
    sample_download_upcoming.last_error = "Earlier error"
    await seed_download(download_db, sample_download_upcoming)

    result = await download_db.bump_retries(
        feed_id=sample_download_upcoming.feed_id,
        download_id=sample_download_upcoming.id,
        error_message="New error",
        max_allowed_errors=3,
        from_status=status,
        output=None,
        run_id=None,
    )

    stored = await download_db.get_download_by_id(
        sample_download_upcoming.feed_id, sample_download_upcoming.id
    )
    assert result == (retries + 1, final_status, transitioned)
    assert (stored.retries, stored.status, stored.last_error) == (
        retries + 1,
        final_status,
        "New error",
    )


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

    # Add an UPCOMING download - should not count
    upcoming_download = Download(
        feed_id=feed.id,
        id="upcoming_video",
        source_url="http://example.com/upcoming_video",
        title="Upcoming Video",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024,
        duration=60,
        status=DownloadStatus.UPCOMING,
    )
    await seed_download(download_db, upcoming_download)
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
    "get_downloads_to_prune_by_keep_last",
    "get_downloads_to_prune_by_since",
    "get_download_by_id",
    "get_downloads_by_ids",
    "get_downloads_by_status",
    "get_download_ids_by_status",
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
