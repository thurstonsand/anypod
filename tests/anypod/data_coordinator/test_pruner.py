# pyright: reportPrivateUsage=false

"""Tests for the Pruner service.

This module contains unit tests for the Pruner class, which is responsible
for identifying and removing old downloads according to configured retention
rules, including file deletion and database record archiving.
"""

import datetime
from unittest.mock import AsyncMock, MagicMock, call

import pytest

from anypod.data_coordinator.pruner import Pruner
from anypod.db import DownloadDatabase
from anypod.db.feed_db import FeedDatabase
from anypod.db.types import ArchiveRule, Download, DownloadStatus
from anypod.exceptions import (
    DatabaseOperationError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    FileOperationError,
    PruneError,
)
from anypod.file_manager import FileManager

RUN_ID = "run_1"

# --- Fixtures ---


@pytest.fixture
def mock_feed_db() -> MagicMock:
    """Provides a mock FeedDatabase."""
    mock = MagicMock(spec=FeedDatabase)
    # Mock async methods
    mock.update_total_downloads = AsyncMock()
    return mock


@pytest.fixture
def mock_download_db() -> MagicMock:
    """Provides a mock DownloadDatabase."""
    mock = MagicMock(spec=DownloadDatabase)
    # Mock async methods
    mock.get_downloads_by_status = AsyncMock()
    mock.get_downloads_to_prune_by_keep_last = AsyncMock()
    mock.get_downloads_to_prune_by_since = AsyncMock()
    mock.archive_download = AsyncMock()
    mock.count_downloads_by_status = AsyncMock()
    return mock


@pytest.fixture
def mock_file_manager() -> AsyncMock:
    """Provides a mock FileManager."""
    return AsyncMock(spec=FileManager)


@pytest.fixture
def pruner(
    mock_download_db: MagicMock,
    mock_feed_db: MagicMock,
    mock_file_manager: AsyncMock,
) -> Pruner:
    """Provides a Pruner instance with mocked dependencies."""
    return Pruner(mock_feed_db, mock_download_db, mock_file_manager)


@pytest.fixture
def sample_downloaded_item() -> Download:
    """Provides a sample Download object with DOWNLOADED status."""
    base_time = datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
    return Download(
        feed_id="test_feed",
        id="test_dl_id_1",
        source_url="http://example.com/video1",
        title="Test Video 1",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024000,
        duration=120,
        status=DownloadStatus.DOWNLOADED,
        discovered_at=base_time,
        updated_at=base_time,
    )


@pytest.fixture
def sample_queued_item() -> Download:
    """Provides a sample Download object with QUEUED status."""
    base_time = datetime.datetime(2023, 1, 2, 12, 0, 0, tzinfo=datetime.UTC)
    return Download(
        feed_id="test_feed",
        id="test_dl_id_2",
        source_url="http://example.com/video2",
        title="Test Video 2",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=0,
        duration=180,
        status=DownloadStatus.QUEUED,
        discovered_at=base_time,
        updated_at=base_time,
    )


@pytest.fixture
def sample_upcoming_item() -> Download:
    """Provides a sample Download object with UPCOMING status."""
    base_time = datetime.datetime(2023, 1, 3, 12, 0, 0, tzinfo=datetime.UTC)
    return Download(
        feed_id="test_feed",
        id="test_dl_id_3",
        source_url="http://example.com/video3",
        title="Test Video 3",
        published=base_time,
        ext="live",
        mime_type="application/octet-stream",
        filesize=0,
        duration=200,
        status=DownloadStatus.UPCOMING,
        discovered_at=base_time,
        updated_at=base_time,
    )


@pytest.fixture
def sample_skipped_item() -> Download:
    """Provides a sample Download object with SKIPPED status."""
    base_time = datetime.datetime(2023, 1, 4, 12, 0, 0, tzinfo=datetime.UTC)
    return Download(
        feed_id="test_feed",
        id="test_dl_id_4",
        source_url="http://example.com/video4",
        title="Test Video 4",
        published=base_time,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1024000,
        duration=220,
        status=DownloadStatus.SKIPPED,
        discovered_at=base_time,
        updated_at=base_time,
    )


# --- Tests for Pruner.identify_prune_candidates ---


@pytest.mark.asyncio
async def testidentify_prune_candidates_keep_last_only(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
):
    """Tests identify_prune_candidates with only keep_last rule."""
    downloads_to_prune = [sample_downloaded_item]
    mock_download_db.get_downloads_to_prune_by_keep_last.return_value = (
        downloads_to_prune
    )

    result = await pruner.identify_prune_candidates(
        "test_feed", keep_last=5, prune_before_date=None
    )

    assert len(result) == 1
    download, rule = result[sample_downloaded_item.id]
    assert download.content_equals(sample_downloaded_item)
    assert rule == ArchiveRule.KEEP_LAST

    mock_download_db.get_downloads_to_prune_by_keep_last.assert_awaited_once_with(
        "test_feed", 5
    )
    mock_download_db.get_downloads_to_prune_by_since.assert_not_called()


@pytest.mark.asyncio
async def testidentify_prune_candidates_date_only(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
):
    """Tests identify_prune_candidates with only prune_before_date rule."""
    downloads_to_prune = [sample_downloaded_item]
    cutoff_date = datetime.datetime(2023, 6, 1, tzinfo=datetime.UTC)
    mock_download_db.get_downloads_to_prune_by_since.return_value = downloads_to_prune

    result = await pruner.identify_prune_candidates(
        "test_feed", keep_last=None, prune_before_date=cutoff_date
    )

    assert len(result) == 1
    download, rule = result[sample_downloaded_item.id]
    assert download.content_equals(sample_downloaded_item)
    assert rule == ArchiveRule.SINCE

    mock_download_db.get_downloads_to_prune_by_since.assert_awaited_once_with(
        "test_feed", cutoff_date
    )
    mock_download_db.get_downloads_to_prune_by_keep_last.assert_not_called()


@pytest.mark.asyncio
async def testidentify_prune_candidates_both_rules_union(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
    sample_queued_item: Download,
):
    """Tests identify_prune_candidates combines results from both rules."""
    keep_last_results = [sample_downloaded_item]
    date_results = [sample_downloaded_item, sample_queued_item]  # overlap + additional
    cutoff_date = datetime.datetime(2023, 6, 1, tzinfo=datetime.UTC)

    mock_download_db.get_downloads_to_prune_by_keep_last.return_value = (
        keep_last_results
    )
    mock_download_db.get_downloads_to_prune_by_since.return_value = date_results

    result = await pruner.identify_prune_candidates(
        "test_feed", keep_last=3, prune_before_date=cutoff_date
    )

    # Should be union: {sample_downloaded_item, sample_queued_item}, and the
    # download both rules select is archived by since
    assert len(result) == 2
    downloaded, downloaded_rule = result[sample_downloaded_item.id]
    queued, queued_rule = result[sample_queued_item.id]
    assert downloaded.content_equals(sample_downloaded_item)
    assert queued.content_equals(sample_queued_item)
    assert (downloaded_rule, queued_rule) == (ArchiveRule.SINCE, ArchiveRule.SINCE)
    mock_download_db.get_downloads_to_prune_by_keep_last.assert_awaited_once_with(
        "test_feed", 3
    )
    mock_download_db.get_downloads_to_prune_by_since.assert_awaited_once_with(
        "test_feed", cutoff_date
    )


@pytest.mark.asyncio
async def testidentify_prune_candidates_no_rules_returns_empty(
    pruner: Pruner,
    mock_download_db: MagicMock,
):
    """Tests identify_prune_candidates returns no candidates when no rules provided."""
    result = await pruner.identify_prune_candidates(
        "test_feed", keep_last=None, prune_before_date=None
    )

    assert result == {}
    mock_download_db.get_downloads_to_prune_by_keep_last.assert_not_called()
    mock_download_db.get_downloads_to_prune_by_since.assert_not_called()


@pytest.mark.asyncio
async def testidentify_prune_candidates_keep_last_db_error_raises_prune_error(
    pruner: Pruner,
    mock_download_db: MagicMock,
):
    """Tests identify_prune_candidates raises PruneError on DB error for keep_last."""
    db_error = DatabaseOperationError("DB fetch failed")
    mock_download_db.get_downloads_to_prune_by_keep_last.side_effect = db_error

    with pytest.raises(PruneError) as exc_info:
        await pruner.identify_prune_candidates(
            "test_feed", keep_last=5, prune_before_date=None
        )

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.__cause__ is db_error


# --- Tests for Pruner._handle_image_deletion ---


@pytest.mark.asyncio
async def test_handle_image_deletion_success(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_image_deletion successfully deletes image."""
    # Add thumbnail extension to the download
    download_with_image = sample_downloaded_item.model_copy(
        update={"thumbnail_ext": "jpg"}
    )

    await pruner._handle_image_deletion(download_with_image, "test_feed")

    mock_file_manager.delete_image.assert_called_once_with(
        "test_feed", "test_dl_id_1", "jpg"
    )


@pytest.mark.asyncio
async def test_handle_image_deletion_no_thumbnail_ext(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_image_deletion skips deletion when no thumbnail_ext."""
    # Download without thumbnail_ext (None by default)
    await pruner._handle_image_deletion(sample_downloaded_item, "test_feed")

    mock_file_manager.delete_image.assert_not_called()


# --- Tests for Pruner._handle_transcript_deletion ---


@pytest.mark.asyncio
async def test_handle_transcript_deletion_success(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion successfully deletes transcript."""
    download_with_transcript = sample_downloaded_item.model_copy(
        update={"transcript_lang": "en", "transcript_ext": "vtt"}
    )

    await pruner._handle_transcript_deletion(download_with_transcript, "test_feed")

    mock_file_manager.delete_transcript.assert_called_once_with(
        "test_feed", "test_dl_id_1", "en", "vtt"
    )


@pytest.mark.asyncio
async def test_handle_transcript_deletion_no_transcript_metadata(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion skips deletion when no transcript metadata."""
    # Download without transcript metadata (None by default)
    await pruner._handle_transcript_deletion(sample_downloaded_item, "test_feed")

    mock_file_manager.delete_transcript.assert_not_called()


@pytest.mark.asyncio
async def test_handle_transcript_deletion_missing_lang_skips(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion skips deletion when transcript_lang is missing."""
    download_with_ext_only = sample_downloaded_item.model_copy(
        update={"transcript_ext": "vtt"}
    )

    await pruner._handle_transcript_deletion(download_with_ext_only, "test_feed")

    mock_file_manager.delete_transcript.assert_not_called()


@pytest.mark.asyncio
async def test_handle_transcript_deletion_missing_ext_skips(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion skips deletion when transcript_ext is missing."""
    download_with_lang_only = sample_downloaded_item.model_copy(
        update={"transcript_lang": "en"}
    )

    await pruner._handle_transcript_deletion(download_with_lang_only, "test_feed")

    mock_file_manager.delete_transcript.assert_not_called()


@pytest.mark.asyncio
async def test_handle_transcript_deletion_file_not_found_continues(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion continues when transcript file not found."""
    download_with_transcript = sample_downloaded_item.model_copy(
        update={"transcript_lang": "en", "transcript_ext": "vtt"}
    )
    mock_file_manager.delete_transcript.side_effect = FileNotFoundError(
        "Transcript not found"
    )

    # Should not raise an exception
    await pruner._handle_transcript_deletion(download_with_transcript, "test_feed")

    mock_file_manager.delete_transcript.assert_called_once_with(
        "test_feed", "test_dl_id_1", "en", "vtt"
    )


@pytest.mark.asyncio
async def test_handle_transcript_deletion_file_operation_error_raises_prune_error(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_transcript_deletion raises PruneError on FileOperationError."""
    download_with_transcript = sample_downloaded_item.model_copy(
        update={"transcript_lang": "en", "transcript_ext": "vtt"}
    )
    file_error = FileOperationError("Permission denied")
    mock_file_manager.delete_transcript.side_effect = file_error

    with pytest.raises(PruneError) as exc_info:
        await pruner._handle_transcript_deletion(download_with_transcript, "test_feed")

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.download_id == sample_downloaded_item.id
    assert exc_info.value.__cause__ is file_error


# --- Tests for Pruner._handle_file_deletion ---


@pytest.mark.asyncio
async def test_handle_file_deletion_success(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_file_deletion successfully deletes file."""
    await pruner._handle_file_deletion(sample_downloaded_item, "test_feed")

    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )


@pytest.mark.asyncio
async def test_handle_file_deletion_file_operation_error_raises_prune_error(
    pruner: Pruner,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _handle_file_deletion raises PruneError on FileOperationError."""
    file_error = FileOperationError("Permission denied")
    mock_file_manager.delete_download_file.side_effect = file_error

    with pytest.raises(PruneError) as exc_info:
        await pruner._handle_file_deletion(sample_downloaded_item, "test_feed")

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.download_id == sample_downloaded_item.id
    assert exc_info.value.__cause__ is file_error


# --- Tests for Pruner._archive_download ---


@pytest.mark.asyncio
async def test_archive_download_success(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
):
    """Tests _archive_download successfully archives download."""
    await pruner._archive_download(
        sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        sample_downloaded_item.id,
        sample_downloaded_item.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_archive_download_db_error_raises_prune_error(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
):
    """Tests _archive_download raises PruneError on DatabaseOperationError."""
    db_error = DatabaseOperationError("Archive failed")
    mock_download_db.archive_download.side_effect = db_error

    with pytest.raises(PruneError) as exc_info:
        await pruner._archive_download(
            sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
        )

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.download_id == sample_downloaded_item.id
    assert exc_info.value.__cause__ is db_error


@pytest.mark.asyncio
async def test_archive_download_not_found_error_raises_prune_error(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
):
    """Tests _archive_download raises PruneError on DownloadNotFoundError."""
    not_found_error = DownloadNotFoundError("Download not found")
    mock_download_db.archive_download.side_effect = not_found_error

    with pytest.raises(PruneError) as exc_info:
        await pruner._archive_download(
            sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
        )

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.download_id == sample_downloaded_item.id
    assert exc_info.value.__cause__ is not_found_error


# --- Tests for Pruner._process_single_download_for_pruning ---


@pytest.mark.asyncio
async def test_process_single_download_downloaded_file_deleted_successfully(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _process_single_download_for_pruning returns True when file is deleted."""
    result = await pruner._process_single_download_for_pruning(
        sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is True
    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )
    mock_file_manager.delete_raw_transcript.assert_awaited_once_with(
        "test_feed", "test_dl_id_1"
    )
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        sample_downloaded_item.id,
        sample_downloaded_item.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "archive_error",
    [
        DownloadStatusChangedError(
            "Download is SKIPPED, not DOWNLOADED.",
            feed_id="test_feed",
            download_id="test_dl_id_1",
            expected=DownloadStatus.DOWNLOADED,
            actual=DownloadStatus.SKIPPED,
        ),
        DatabaseOperationError("disk I/O error"),
    ],
)
async def test_process_single_download_keeps_files_when_archive_does_not_apply(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
    archive_error: Exception,
):
    """A download whose archive is refused or fails keeps its media, image and transcript."""
    mock_download_db.archive_download.side_effect = archive_error

    with pytest.raises((DownloadStatusChangedError, PruneError)):
        await pruner._process_single_download_for_pruning(
            sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
        )

    mock_file_manager.delete_download_file.assert_not_called()
    mock_file_manager.delete_image.assert_not_called()
    mock_file_manager.delete_transcript.assert_not_called()


@pytest.mark.asyncio
async def test_process_single_download_downloaded_file_not_found_returns_false(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _process_single_download_for_pruning returns False when file not found."""
    mock_file_manager.delete_download_file.side_effect = FileNotFoundError(
        "File not found"
    )

    result = await pruner._process_single_download_for_pruning(
        sample_downloaded_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is False
    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        sample_downloaded_item.id,
        sample_downloaded_item.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_non_downloaded_no_file_deletion(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_queued_item: Download,
):
    """Tests _process_single_download_for_pruning skips file deletion for non-DOWNLOADED items."""
    result = await pruner._process_single_download_for_pruning(
        sample_queued_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is False
    mock_file_manager.delete_download_file.assert_not_called()
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        sample_queued_item.id,
        sample_queued_item.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_upcoming_no_file_deletion(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_upcoming_item: Download,
):
    """Tests _process_single_download_for_pruning skips file deletion for UPCOMING items but archives them."""
    result = await pruner._process_single_download_for_pruning(
        sample_upcoming_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is False
    mock_file_manager.delete_download_file.assert_not_called()
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        sample_upcoming_item.id,
        sample_upcoming_item.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_downloaded_with_image_deletes_both(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _process_single_download_for_pruning deletes both file and image for DOWNLOADED items with thumbnail."""
    download_with_image = sample_downloaded_item.model_copy(
        update={"thumbnail_ext": "jpg"}
    )

    result = await pruner._process_single_download_for_pruning(
        download_with_image, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is True
    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )
    mock_file_manager.delete_image.assert_called_once_with(
        "test_feed", "test_dl_id_1", "jpg"
    )
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        download_with_image.id,
        download_with_image.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_downloaded_with_transcript_deletes_all(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _process_single_download_for_pruning deletes file, image, and transcript for DOWNLOADED items."""
    download_with_all = sample_downloaded_item.model_copy(
        update={
            "thumbnail_ext": "jpg",
            "transcript_lang": "en",
            "transcript_ext": "vtt",
        }
    )

    result = await pruner._process_single_download_for_pruning(
        download_with_all, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    assert result is True
    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )
    mock_file_manager.delete_image.assert_called_once_with(
        "test_feed", "test_dl_id_1", "jpg"
    )
    mock_file_manager.delete_transcript.assert_called_once_with(
        "test_feed", "test_dl_id_1", "en", "vtt"
    )
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        download_with_all.id,
        download_with_all.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_transcript_deletion_error_continues(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
):
    """Tests _process_single_download_for_pruning continues archival when transcript deletion fails."""
    download_with_transcript = sample_downloaded_item.model_copy(
        update={"transcript_lang": "en", "transcript_ext": "vtt"}
    )
    mock_file_manager.delete_transcript.side_effect = FileOperationError(
        "Permission denied"
    )

    result = await pruner._process_single_download_for_pruning(
        download_with_transcript, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
    )

    # File deletion succeeded
    assert result is True
    mock_file_manager.delete_download_file.assert_called_once_with(
        "test_feed", "test_dl_id_1", "mp4"
    )
    # Transcript deletion was attempted
    mock_file_manager.delete_transcript.assert_called_once_with(
        "test_feed", "test_dl_id_1", "en", "vtt"
    )
    # Download should still be archived despite transcript deletion failure
    mock_download_db.archive_download.assert_awaited_once_with(
        "test_feed",
        download_with_transcript.id,
        download_with_transcript.status,
        ArchiveRule.KEEP_LAST,
        RUN_ID,
    )


@pytest.mark.asyncio
async def test_process_single_download_archive_error_raises_prune_error(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_queued_item: Download,
):
    """Tests _process_single_download_for_pruning raises PruneError on archive failure."""
    db_error = DatabaseOperationError("Archive failed")
    mock_download_db.archive_download.side_effect = db_error

    with pytest.raises(PruneError) as exc_info:
        await pruner._process_single_download_for_pruning(
            sample_queued_item, "test_feed", ArchiveRule.KEEP_LAST, RUN_ID
        )

    assert exc_info.value.__cause__ is db_error


# --- Tests for Pruner.prune_feed_downloads ---


@pytest.mark.asyncio
async def test_prune_feed_downloads_no_candidates_returns_zero_counts(
    pruner: Pruner,
    mock_download_db: MagicMock,
):
    """Tests prune_feed_downloads returns (0,0) when no candidates are found."""
    mock_download_db.get_downloads_to_prune_by_keep_last.return_value = []
    mock_download_db.get_downloads_to_prune_by_since.return_value = []

    archived_count, files_deleted_count = await pruner.prune_feed_downloads(
        "test_feed", keep_last=5, prune_before_date=None, run_id=RUN_ID
    )

    assert archived_count == 0
    assert files_deleted_count == 0


@pytest.mark.asyncio
async def test_prune_feed_downloads_processes_candidates_and_counts(
    pruner: Pruner,
    mock_download_db: MagicMock,
    mock_file_manager: AsyncMock,
    sample_downloaded_item: Download,
    sample_queued_item: Download,
):
    """Tests prune_feed_downloads processes candidates and returns correct counts."""
    candidates = [sample_downloaded_item, sample_queued_item]
    mock_download_db.get_downloads_to_prune_by_keep_last.return_value = candidates

    archived_count, files_deleted_count = await pruner.prune_feed_downloads(
        "test_feed", keep_last=1, prune_before_date=None, run_id=RUN_ID
    )

    assert archived_count == 2  # Both items archived
    assert files_deleted_count == 1  # Only DOWNLOADED item had file deleted
    assert mock_file_manager.delete_download_file.call_count == 1
    assert mock_download_db.archive_download.call_count == 2
    mock_download_db.archive_download.assert_has_calls(
        [
            call(
                "test_feed",
                sample_downloaded_item.id,
                DownloadStatus.DOWNLOADED,
                ArchiveRule.KEEP_LAST,
                RUN_ID,
            ),
            call(
                "test_feed",
                sample_queued_item.id,
                DownloadStatus.QUEUED,
                ArchiveRule.KEEP_LAST,
                RUN_ID,
            ),
        ],
        any_order=True,
    )


@pytest.mark.asyncio
async def test_prune_feed_downloads_candidate_identification_error_raises_prune_error(
    pruner: Pruner,
    mock_download_db: MagicMock,
):
    """Tests prune_feed_downloads raises PruneError on candidate identification failure."""
    db_error = DatabaseOperationError("DB fetch failed")
    mock_download_db.get_downloads_to_prune_by_keep_last.side_effect = db_error

    with pytest.raises(PruneError) as exc_info:
        await pruner.prune_feed_downloads(
            "test_feed", keep_last=5, prune_before_date=None, run_id=RUN_ID
        )

    assert exc_info.value.feed_id == "test_feed"
    assert exc_info.value.__cause__ is db_error


@pytest.mark.asyncio
async def test_prune_feed_downloads_individual_failure_continues_processing(
    pruner: Pruner,
    mock_download_db: MagicMock,
    sample_downloaded_item: Download,
    sample_queued_item: Download,
):
    """Tests prune_feed_downloads continues processing other items when one fails."""
    dl1 = sample_downloaded_item
    dl2 = sample_queued_item.model_copy(update={"id": "fail_item"})
    dl3 = sample_downloaded_item.model_copy(update={"id": "success_item"})

    candidates = [dl1, dl2, dl3]
    mock_download_db.get_downloads_to_prune_by_keep_last.return_value = candidates

    # Make dl2 fail during archival, others succeed
    def archive_side_effect(
        _feed_id: str,
        download_id: str,
        _from_status: DownloadStatus,
        _rule: ArchiveRule,
        _run_id: str | None,
    ) -> None:
        if download_id == "fail_item":
            raise DatabaseOperationError("Archive failed for fail_item")

    mock_download_db.archive_download.side_effect = archive_side_effect

    archived_count, files_deleted_count = await pruner.prune_feed_downloads(
        "test_feed", keep_last=1, prune_before_date=None, run_id=RUN_ID
    )

    # dl1 and dl3 succeed (2 archived, 2 files deleted), dl2 fails (logged but processing continues)
    assert archived_count == 2
    assert files_deleted_count == 2
    assert mock_download_db.archive_download.call_count == 3  # All attempts made
