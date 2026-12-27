# pyright: reportPrivateUsage=false
"""Unit tests for metadata utility functions."""

from datetime import UTC, datetime
from typing import Any

import pytest

from anypod.config import FeedConfig
from anypod.config.types import (
    CronExpression,
    FeedMetadataOverrides,
    PodcastCategories,
    PodcastType,
)
from anypod.db.types import (
    Download,
    DownloadStatus,
    EpisodeType,
    Feed,
    SourceType,
    TranscriptSource,
)
from anypod.metadata import merge_download_metadata, merge_feed_metadata


def test_merge_feed_metadata_no_overrides():
    """Test merging when no metadata overrides are provided."""
    # Create a fetched feed with some metadata
    fetched_feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://example.com/feed",
        resolved_url="https://example.com/feed/resolved",
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        title="Original Title",
        subtitle="Original Subtitle",
        description="Original Description",
        language="en",
        author="Original Author",
        author_email="original@example.com",
        remote_image_url="https://example.com/image.jpg",
        category=PodcastCategories("Technology"),
        podcast_type=PodcastType.EPISODIC,
        explicit=False,
        since=datetime(2020, 1, 1, tzinfo=UTC),
        keep_last=999,
    )

    # Create feed config without metadata overrides
    feed_config = FeedConfig(
        url="https://example.com/feed",
        schedule=CronExpression("0 * * * *"),
        since=datetime(2023, 1, 1, tzinfo=UTC),
        keep_last=100,
        metadata=None,
    )

    result = merge_feed_metadata(fetched_feed, feed_config)

    # Should use the fetched feed's metadata and nothing else of it
    assert result == {
        "title": "Original Title",
        "subtitle": "Original Subtitle",
        "description": "Original Description",
        "language": "en",
        "author": "Original Author",
        "author_email": "original@example.com",
        "remote_image_url": "https://example.com/image.jpg",
        "category": PodcastCategories("Technology"),
        "podcast_type": PodcastType.EPISODIC,
        "explicit": False,
    }


def test_merge_feed_metadata_with_overrides():
    """Test merging when metadata overrides are provided."""
    # Create a fetched feed with some metadata
    fetched_feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://example.com/feed",
        resolved_url="https://example.com/feed/resolved",
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        title="Original Title",
        subtitle="Original Subtitle",
        description="Original Description",
        language="en",
        author="Original Author",
        author_email="original@example.com",
        remote_image_url="https://example.com/image.jpg",
        category=PodcastCategories("Technology"),
        podcast_type=PodcastType.EPISODIC,
        explicit=False,
    )

    # Create metadata overrides
    metadata_overrides = FeedMetadataOverrides(
        title="Override Title",
        subtitle="Override Subtitle",
        description="Override Description",
        language="es",
        category=PodcastCategories("Business"),
        podcast_type=PodcastType.SERIAL,
        explicit=True,
        image_url="https://example.com/override.jpg",
        author="Override Author",
        author_email="override@example.com",
    )

    # Create feed config with overrides
    feed_config = FeedConfig(
        url="https://example.com/feed",
        schedule=CronExpression("0 * * * *"),
        since=datetime(2023, 1, 1, tzinfo=UTC),
        keep_last=50,
        metadata=metadata_overrides,
    )

    result = merge_feed_metadata(fetched_feed, feed_config)

    assert result["title"] == "Override Title"
    assert result["subtitle"] == "Override Subtitle"
    assert result["description"] == "Override Description"
    assert result["language"] == "es"
    assert result["author"] == "Override Author"
    assert result["author_email"] == "override@example.com"
    assert result["remote_image_url"] == "https://example.com/override.jpg"
    assert result["category"] == PodcastCategories("Business")
    assert result["podcast_type"] == PodcastType.SERIAL
    assert result["explicit"] is True


def test_merge_feed_metadata_explicit_false_overrides_true():
    """Test that explicit=False override correctly overrides explicit=True from feed.

    This tests a subtle bug where using `or` instead of `is not None` would cause
    `False or True` to evaluate to `True`, ignoring the user's explicit=False override.
    """
    # Create a fetched feed with explicit=True
    fetched_feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://example.com/feed",
        resolved_url="https://example.com/feed/resolved",
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        title="Original Title",
        category=PodcastCategories("Technology"),
        podcast_type=PodcastType.EPISODIC,
        explicit=True,  # Feed is marked as explicit
    )

    # User wants to override explicit to False
    metadata_overrides = FeedMetadataOverrides(  # type: ignore
        explicit=False,
    )

    feed_config = FeedConfig(
        url="https://example.com/feed",
        schedule=CronExpression("0 * * * *"),
        since=None,
        keep_last=None,
        metadata=metadata_overrides,
    )

    result = merge_feed_metadata(fetched_feed, feed_config)

    # explicit=False should override the feed's explicit=True
    assert result["explicit"] is False
    assert result["title"] == "Original Title"


def test_merge_feed_metadata_removes_none_values():
    """Test that None values are excluded from the result."""
    # Create a fetched feed with some None values
    fetched_feed = Feed(
        id="test_feed",
        is_enabled=True,
        source_type=SourceType.SINGLE_VIDEO,
        source_url="https://example.com/video",
        resolved_url="https://example.com/video/resolved",
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        title="Video Title",
        subtitle=None,  # None value
        description=None,  # None value
        language="en",
        author=None,  # None value
        # author_email defaults to an empty string
        remote_image_url="https://example.com/image.jpg",
        category=PodcastCategories("Technology"),
        podcast_type=PodcastType.EPISODIC,
        explicit=False,
    )

    # Create feed config without metadata overrides
    feed_config = FeedConfig(
        url="https://example.com/video",
        schedule=CronExpression("0 * * * *"),
        since=datetime(2023, 6, 1, tzinfo=UTC),
        keep_last=10,
        metadata=None,
    )

    result = merge_feed_metadata(fetched_feed, feed_config)

    # None values should be excluded from result
    assert "subtitle" not in result
    assert "description" not in result
    assert "author" not in result

    # Non-None values should be included
    assert result["title"] == "Video Title"
    assert result["language"] == "en"
    assert result["author_email"] == ""
    assert result["remote_image_url"] == "https://example.com/image.jpg"
    assert result["category"] == PodcastCategories("Technology")


# --- merge_download_metadata tests ---


def _download(**fields: Any) -> Download:
    """Build a download with ``fields`` in place of its defaults."""
    defaults: dict[str, Any] = {
        "feed_id": "test_feed",
        "id": "test_download",
        "source_url": "https://example.com/original",
        "title": "Original Title",
        "published": datetime(2024, 1, 1, tzinfo=UTC),
        "ext": "mp4",
        "mime_type": "video/mp4",
        "filesize": 1000,
        "duration": 120,
        "status": DownloadStatus.UPCOMING,
    }
    return Download(**{**defaults, **fields})


@pytest.mark.parametrize(
    ("field", "old", "new"),
    [
        ("source_url", "https://example.com/old", "https://example.com/new"),
        ("title", "Old", "New"),
        (
            "published",
            datetime(2024, 1, 1, tzinfo=UTC),
            datetime(2024, 2, 1, tzinfo=UTC),
        ),
        ("description", "Old", "New"),
        ("description", "Old", ""),
        ("uploader", "Old", "New"),
        ("quality_info", "720p", "1080p"),
        ("quality_info", "720p", ""),
        ("remote_thumbnail_url", "https://x.test/old.jpg", "https://x.test/new.jpg"),
        ("remote_thumbnail_url", "https://x.test/old.jpg", ""),
        ("transcript_ext", "vtt", "srt"),
        ("transcript_ext", "vtt", ""),
        ("transcript_lang", "en", "es"),
        ("transcript_lang", "en", ""),
        ("transcript_source", TranscriptSource.CREATOR, TranscriptSource.AUTO),
    ],
)
def test_merge_download_metadata_takes_the_fetched_value(
    field: str, old: Any, new: Any
):
    """A fetched value replaces the existing one in a copy, and is reported as changed."""
    existing = _download(**{field: old})

    result, changed = merge_download_metadata(existing, _download(**{field: new}))

    assert (getattr(result, field), changed) == (new, [field])
    assert getattr(existing, field) == old


@pytest.mark.parametrize(
    ("field", "old", "missing"),
    [
        ("source_url", "https://example.com/old", ""),
        ("title", "Old", ""),
        ("description", "Old", None),
        ("uploader", "Old", None),
        ("quality_info", "720p", None),
        ("remote_thumbnail_url", "https://x.test/old.jpg", None),
        ("transcript_ext", "vtt", None),
        ("transcript_lang", "en", None),
        ("transcript_source", TranscriptSource.CREATOR, None),
    ],
)
def test_merge_download_metadata_keeps_a_value_the_fetch_lacks(
    field: str, old: Any, missing: Any
):
    """A field the fetch leaves empty keeps its existing value."""
    result, changed = merge_download_metadata(
        _download(**{field: old}), _download(**{field: missing})
    )

    assert (getattr(result, field), changed) == (old, [])


@pytest.mark.parametrize(
    ("field", "old", "fetched"),
    [
        ("ext", "mp4", "webm"),
        ("mime_type", "video/mp4", "video/webm"),
        ("filesize", 1000, 2000),
        ("duration", 120, 240),
        ("thumbnail_ext", "jpg", "png"),
        ("status", DownloadStatus.ERROR, DownloadStatus.DOWNLOADED),
        ("retries", 3, 0),
        ("last_error", "Connection timeout", None),
        ("download_logs", "Error logs here", None),
        *(
            (
                field,
                datetime(2024, 1, 1, tzinfo=UTC),
                datetime(2024, 12, 1, tzinfo=UTC),
            )
            for field in ("discovered_at", "updated_at", "downloaded_at")
        ),
    ],
)
def test_merge_download_metadata_never_takes_file_or_state_fields(
    field: str, old: Any, fetched: Any
):
    """File, status, error and timestamp fields stay as anypod recorded them."""
    result, changed = merge_download_metadata(
        _download(**{field: old}), _download(**{field: fetched})
    )

    assert (getattr(result, field), changed) == (old, [])


def test_merge_download_metadata_reports_every_changed_field_in_order():
    """Several fetched values are all taken, and their names are listed sorted."""
    result, changed = merge_download_metadata(
        _download(), _download(title="New", quality_info="1080p", transcript_lang="es")
    )

    assert (result.title, result.transcript_lang) == ("New", "es")
    assert changed == ["quality_info", "title", "transcript_lang"]


def test_merge_download_metadata_takes_the_fetched_episode_numbering_even_when_absent():
    """An episode's type, season and number are the source's now; a number it no longer gives is cleared."""
    existing = Download(
        feed_id="test_feed",
        id="test_download",
        source_url="https://example.com/episode",
        title="Episode",
        published=datetime(2024, 1, 1, tzinfo=UTC),
        ext="mp3",
        mime_type="audio/mpeg",
        filesize=1000,
        duration=120,
        status=DownloadStatus.DOWNLOADED,
        episode_type=EpisodeType.BONUS,
        season=2,
        episode_number=5,
    )
    fetched = existing.model_copy(
        update={
            "status": DownloadStatus.QUEUED,
            "episode_type": EpisodeType.TRAILER,
            "season": 3,
            "episode_number": None,
        }
    )

    result, changed_fields = merge_download_metadata(existing, fetched)

    assert (result.episode_type, result.season, result.episode_number) == (
        EpisodeType.TRAILER,
        3,
        None,
    )
    assert changed_fields == []
