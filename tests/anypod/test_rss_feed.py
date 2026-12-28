# pyright: reportPrivateUsage=false

"""Tests for RSS feed generation functionality."""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import ANY, AsyncMock, MagicMock
from xml.etree import ElementTree as ET

from helpers.config_store import config_store_with_feeds
import pytest

from anypod.config.types import (
    PodcastCategories,
    PodcastType,
)
from anypod.db import DownloadDatabase
from anypod.db.types import (
    Chapter,
    Download,
    DownloadStatus,
    EpisodeType,
    Feed,
    SourceType,
)
from anypod.exceptions import DatabaseOperationError, RSSGenerationError
from anypod.path_manager import PathManager
from anypod.rss.rss_feed import RSSFeedGenerator

# Test constants
TEST_BASE_URL = "http://localhost:8024"
TEST_FEED_ID = "test_feed"
TEST_PODCAST_TITLE = "Test Podcast"
TEST_PODCAST_DESCRIPTION = "A test podcast description"
TEST_AUTHOR = "Test Author"
EXPECTED_GENERATOR = "AnyPod: https://github.com/thurstonsand/anypod"


def _publishing(
    downloads: list[Download],
) -> Callable[..., Awaitable[int]]:
    """Stand in for ``DownloadDatabase.release``: publish ``downloads`` as the feed's."""

    async def release(
        feed_id: str,
        editor_on: bool,
        publish: Callable[[list[Download]], Awaitable[int]],
    ) -> int:
        return await publish(downloads)

    return release


@pytest.fixture
def mock_download_db() -> MagicMock:
    """Fixture to provide a mocked DownloadDatabase."""
    mock = MagicMock(spec=DownloadDatabase)
    # Configure async methods with AsyncMock
    mock.release = AsyncMock()
    return mock


@pytest.fixture
def path_manager(tmp_path: Path) -> PathManager:
    """Fixture to provide a PathManager instance."""
    data_dir = tmp_path / "data"
    paths = PathManager(data_dir, TEST_BASE_URL)
    return paths


@pytest.fixture
def test_feed() -> Feed:
    """Fixture to provide a test Feed object."""
    return Feed(
        id=TEST_FEED_ID,
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://www.youtube.com/@testchannel",
        link="https://www.youtube.com/@testchannel",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
        title=TEST_PODCAST_TITLE,
        subtitle="A test podcast subtitle",
        description=TEST_PODCAST_DESCRIPTION,
        language="en",
        author=TEST_AUTHOR,
        author_email="test@example.com",
        remote_image_url="https://example.com/artwork.jpg",
        category=PodcastCategories("Technology"),
        podcast_type=PodcastType.EPISODIC,
        explicit=False,
    )


@pytest.fixture
def sample_downloads() -> list[Download]:
    """Fixture to provide sample download data."""
    return [
        Download(
            feed_id=TEST_FEED_ID,
            id="video1",
            source_url="https://youtube.com/watch?v=video1",
            title="Test Video 1",
            published=datetime(2023, 1, 15, 12, 0, 0, tzinfo=UTC),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1048576,
            duration=300,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=datetime(2023, 1, 16, 12, 0, 0, tzinfo=UTC),
            updated_at=datetime(2023, 1, 16, 12, 0, 0, tzinfo=UTC),
            remote_thumbnail_url="https://example.com/thumb1.jpg",
            description="Description for video 1",
        ),
        Download(
            feed_id=TEST_FEED_ID,
            id="video2",
            source_url="https://youtube.com/watch?v=video2",
            title="Test Video 2",
            published=datetime(2023, 1, 10, 10, 30, 0, tzinfo=UTC),
            ext="m4a",
            mime_type="audio/mp4",
            filesize=524288,
            duration=180,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=datetime(2023, 1, 11, 10, 30, 0, tzinfo=UTC),
            updated_at=datetime(2023, 1, 11, 10, 30, 0, tzinfo=UTC),
            remote_thumbnail_url="https://example.com/thumb2.jpg",
            description="Description for video 2",
        ),
    ]


@pytest.fixture
def rss_generator(
    mock_download_db: MagicMock, path_manager: PathManager
) -> RSSFeedGenerator:
    """Fixture to provide RSSFeedGenerator instance."""
    return RSSFeedGenerator(mock_download_db, config_store_with_feeds({}), path_manager)


@pytest.fixture
def feed_xml(path_manager: PathManager) -> Path:
    """Return where the generator publishes the feed's XML."""
    return path_manager.base_feeds_dir / f"{TEST_FEED_ID}.xml"


# --- Tests for RSSFeedGenerator.update_feed ---


async def test_update_feed_database_error(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
):
    """Test feed generation with database error; the attempt still logs its metric event."""
    feed_id = TEST_FEED_ID
    mock_download_db.release.side_effect = DatabaseOperationError(
        "Database connection failed"
    )

    with pytest.raises(RSSGenerationError) as exc_info:
        await rss_generator.update_feed(feed_id, test_feed)

    assert "Failed to retrieve downloads for feed" in str(exc_info.value)
    assert exc_info.value.feed_id == feed_id
    _, in_file = metric_events()
    assert [
        (e["feed_id"], e["outcome"]) for e in in_file if e["event"] == "rss_generation"
    ] == [(feed_id, "failed")]


# --- Tests for RSS XML content ---


async def test_generated_xml_structure(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """Test that generated XML has correct RSS structure and content."""
    feed_id = TEST_FEED_ID
    mock_download_db.release.side_effect = _publishing(sample_downloads)

    await rss_generator.update_feed(feed_id, test_feed)
    mock_download_db.release.assert_called_once_with(
        feed_id, editor_on=False, publish=ANY
    )
    xml_bytes = feed_xml.read_bytes()

    # Parse XML and verify structure
    root = ET.fromstring(xml_bytes)

    # Verify RSS root element
    assert root.tag == "rss"
    assert root.get("version") == "2.0"

    # Find channel element
    channel = root.find("channel")
    assert channel is not None

    # Verify basic channel elements
    title_elem = channel.find("title")
    assert title_elem is not None and title_elem.text == TEST_PODCAST_TITLE

    desc_elem = channel.find("description")
    assert desc_elem is not None and desc_elem.text == TEST_PODCAST_DESCRIPTION

    lang_elem = channel.find("language")
    assert lang_elem is not None and lang_elem.text == "en"

    gen_elem = channel.find("generator")
    assert gen_elem is not None and gen_elem.text == EXPECTED_GENERATOR

    ttl_elem = channel.find("ttl")
    assert ttl_elem is not None and ttl_elem.text == "60"

    # Verify iTunes podcast extensions
    itunes_ns = {"itunes": "http://www.itunes.com/dtds/podcast-1.0.dtd"}
    itunes_summary = channel.find("itunes:summary", itunes_ns)
    assert itunes_summary is not None
    assert itunes_summary.text == TEST_PODCAST_DESCRIPTION

    itunes_author = channel.find("itunes:author", itunes_ns)
    assert itunes_author is not None
    assert itunes_author.text == TEST_AUTHOR

    itunes_explicit = channel.find("itunes:explicit", itunes_ns)
    assert itunes_explicit is not None
    assert itunes_explicit.text == "false"

    # Apple honours only "Yes", capitalised.
    itunes_blocks = channel.findall("itunes:block", itunes_ns)
    assert [block.text for block in itunes_blocks] == ["Yes"]

    itunes_image = channel.find("itunes:image", itunes_ns)
    assert itunes_image is not None
    assert itunes_image.get("href") == "https://example.com/artwork.jpg"

    # Verify category
    itunes_category = channel.find("itunes:category", itunes_ns)
    assert itunes_category is not None
    assert itunes_category.get("text") == "Technology"

    itunes_subtitle = channel.find("itunes:subtitle", itunes_ns)
    assert itunes_subtitle is not None
    assert itunes_subtitle.text == test_feed.subtitle

    itunes_type = channel.find("itunes:type", itunes_ns)
    assert itunes_type is not None
    assert itunes_type.text == test_feed.podcast_type.rss_str()

    itunes_owner = channel.find("itunes:owner", itunes_ns)
    assert itunes_owner is not None
    itunes_owner_name = itunes_owner.find("itunes:name", itunes_ns)
    assert itunes_owner_name is not None
    assert itunes_owner_name.text == TEST_AUTHOR
    itunes_owner_email = itunes_owner.find("itunes:email", itunes_ns)
    assert itunes_owner_email is not None
    assert itunes_owner_email.text == test_feed.author_email

    # Verify RSS image element exists alongside iTunes image
    rss_image = channel.find("image")
    assert rss_image is not None
    rss_image_url = rss_image.find("url")
    assert rss_image_url is not None
    assert rss_image_url.text == test_feed.remote_image_url
    rss_image_title = rss_image.find("title")
    assert rss_image_title is not None
    assert rss_image_title.text == test_feed.title
    rss_image_link = rss_image.find("link")
    assert rss_image_link is not None
    assert rss_image_link.text == test_feed.link

    # Verify RSS category exists alongside iTunes category
    rss_category = channel.find("category")
    assert rss_category is not None
    test_feed_category = test_feed.category
    assert test_feed_category is not None
    assert rss_category.text == str(test_feed_category)

    # Verify channel publication date is set to newest episode date
    pubdate = channel.find("pubDate")
    assert pubdate is not None and pubdate.text is not None
    # Should be the publication date of the newest episode (video1)
    assert "15 Jan 2023" in pubdate.text

    # Verify items (episodes)
    items = channel.findall("item")
    assert len(items) == 2

    # Transcript elements should be absent when downloads have no transcript metadata
    podcast_ns = {"podcast": "https://podcastindex.org/namespace/1.0"}
    for item in items:
        assert item.find("podcast:transcript", podcast_ns) is None

    # Check first item (should be newest - video1)
    first_item = items[0]
    first_title = first_item.find("title")
    assert first_title is not None and first_title.text == "Test Video 1"

    first_desc = first_item.find("description")
    assert first_desc is not None and first_desc.text == "Description for video 1"

    # Verify enclosure for first item
    enclosure = first_item.find("enclosure")
    assert enclosure is not None
    assert enclosure.get("url") == f"{TEST_BASE_URL}/media/{TEST_FEED_ID}/video1.mp4"
    assert enclosure.get("type") == "video/mp4"
    assert enclosure.get("length") == "1048576"

    second = items[1].find("enclosure")
    assert second is not None
    assert second.get("url") == f"{TEST_BASE_URL}/media/{TEST_FEED_ID}/video2.m4a"
    assert second.get("type") == "audio/mp4"

    assert [
        image.get("href") for image in channel.findall("item/itunes:image", itunes_ns)
    ] == ["https://example.com/thumb1.jpg", "https://example.com/thumb2.jpg"]

    # Verify iTunes duration
    itunes_duration = first_item.find("itunes:duration", itunes_ns)
    assert itunes_duration is not None
    assert itunes_duration.text == "00:05:00"  # 300 seconds = 5 minutes

    # A yt-dlp source's episodes are full and unnumbered.
    for item in items:
        assert item.findtext("itunes:episodeType", namespaces=itunes_ns) == "full"
        assert item.find("itunes:season", itunes_ns) is None
        assert item.find("itunes:episode", itunes_ns) is None


async def test_a_category_listed_alone_and_with_a_subcategory_is_published(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    feed_xml: Path,
):
    """A main category beside its own subcategory does not stop the RSS write."""
    test_feed.category = PodcastCategories("Sports, Sports > Soccer")
    mock_download_db.release.side_effect = _publishing([])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)

    itunes = "{http://www.itunes.com/dtds/podcast-1.0.dtd}category"
    published = ET.fromstring(feed_xml.read_bytes()).iter(itunes)
    assert {c.get("text") for c in published} == {"Sports", "Soccer"}


async def test_characters_xml_cannot_hold_are_left_out(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """A control character in one title or description does not stop the RSS write."""
    test_feed.title = "Sh\x0bow"
    test_feed.description = "\x0b"
    episode = sample_downloads[0]
    episode.title = "Ep\x00isode \U0001f399"
    episode.description = "Line one\nline\x1b two\ufffe"
    mock_download_db.release.side_effect = _publishing([episode])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)

    root = ET.fromstring(feed_xml.read_bytes())
    assert root.findtext("channel/title") == "Show"
    assert root.findtext("channel/description") == "No description available"
    assert root.findtext("channel/item/title") == "Episode \U0001f399"
    assert root.findtext("channel/item/description") == "Line one\nline two"


async def test_channel_and_items_use_hosted_images_when_exts_present(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """When feed.image_ext and download.thumbnail_ext are set, hosted URLs are used."""
    feed_id = TEST_FEED_ID
    # Set feed image extension to use hosted channel artwork
    test_feed.image_ext = "jpg"
    # Set per-item thumbnail extensions to use hosted episode images
    for dl in sample_downloads:
        dl.thumbnail_ext = "jpg"

    mock_download_db.release.side_effect = _publishing(sample_downloads)

    await rss_generator.update_feed(feed_id, test_feed)
    xml_bytes = feed_xml.read_bytes()

    root = ET.fromstring(xml_bytes)
    channel = root.find("channel")
    assert channel is not None

    itunes_ns = {"itunes": "http://www.itunes.com/dtds/podcast-1.0.dtd"}

    # Channel image should point to hosted artwork
    itunes_image = channel.find("itunes:image", itunes_ns)
    assert itunes_image is not None
    assert itunes_image.get("href") == f"{TEST_BASE_URL}/images/{feed_id}.jpg"

    rss_image = channel.find("image")
    assert rss_image is not None
    rss_image_url = rss_image.find("url")
    assert rss_image_url is not None
    assert rss_image_url.text == f"{TEST_BASE_URL}/images/{feed_id}.jpg"

    # Item-level itunes:image should point to hosted per-download thumbnails
    items = channel.findall("item")
    assert len(items) == 2

    first_item = items[0]
    first_itunes_image = first_item.find("itunes:image", itunes_ns)
    assert first_itunes_image is not None
    assert (
        first_itunes_image.get("href") == f"{TEST_BASE_URL}/images/{feed_id}/video1.jpg"
    )

    second_item = items[1]
    second_itunes_image = second_item.find("itunes:image", itunes_ns)
    assert second_itunes_image is not None
    assert (
        second_itunes_image.get("href")
        == f"{TEST_BASE_URL}/images/{feed_id}/video2.jpg"
    )


# --- Tests for FeedgenCore feed metadata validation ---


def test_feed_config_without_metadata_fails():
    """Test that FeedgenCore raises error when feed has no required metadata."""
    from anypod.rss.feedgen_core import FeedgenCore

    # Create a feed without required metadata
    feed_without_metadata = Feed(
        id=TEST_FEED_ID,
        is_enabled=True,
        source_type=SourceType.CHANNEL,
        source_url="https://www.youtube.com/@testchannel",
        last_successful_sync=datetime.min.replace(tzinfo=UTC),
        title=None,  # Missing required title
        description=None,
    )

    paths = PathManager(Path("/tmp/data"), TEST_BASE_URL)
    with pytest.raises(ValueError) as exc_info:
        FeedgenCore(paths, TEST_FEED_ID, feed_without_metadata)

    assert "Feed title is required when creating an RSS feed" in str(exc_info.value)


async def test_channel_publication_date_absent_when_no_episodes(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    feed_xml: Path,
):
    """Test that channel pubDate is not set when there are no episodes."""
    feed_id = TEST_FEED_ID
    mock_download_db.release.side_effect = _publishing([])  # No episodes

    await rss_generator.update_feed(feed_id, test_feed)
    xml_bytes = feed_xml.read_bytes()

    root = ET.fromstring(xml_bytes)
    channel = root.find("channel")
    assert channel is not None
    assert channel.findall("item") == []

    # Check that pubDate is not set when there are no episodes
    pubdate = channel.find("pubDate")
    # When no episodes, feedgen does not set pubDate at all
    assert pubdate is None


async def test_manual_feed_uses_discovered_at_for_pubdate(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    feed_xml: Path,
):
    """Test that manual feeds use discovered_at instead of published for pubDate."""
    feed_id = TEST_FEED_ID
    test_feed.source_type = SourceType.MANUAL

    older_published = datetime(2022, 6, 15, 12, 0, 0, tzinfo=UTC)
    newer_discovered = datetime(2024, 1, 20, 10, 0, 0, tzinfo=UTC)

    downloads = [
        Download(
            feed_id=TEST_FEED_ID,
            id="old_video",
            source_url="https://youtube.com/watch?v=old_video",
            title="Old Video Added Recently",
            published=older_published,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1048576,
            duration=300,
            status=DownloadStatus.DOWNLOADED,
            discovered_at=newer_discovered,
            updated_at=newer_discovered,
        ),
    ]

    mock_download_db.release.side_effect = _publishing(downloads)

    await rss_generator.update_feed(feed_id, test_feed)
    xml_bytes = feed_xml.read_bytes()

    root = ET.fromstring(xml_bytes)
    channel = root.find("channel")
    assert channel is not None

    channel_pubdate = channel.find("pubDate")
    assert channel_pubdate is not None and channel_pubdate.text is not None
    assert "20 Jan 2024" in channel_pubdate.text

    items = channel.findall("item")
    assert len(items) == 1
    item_pubdate = items[0].find("pubDate")
    assert item_pubdate is not None and item_pubdate.text is not None
    assert "20 Jan 2024" in item_pubdate.text


async def test_a_youtube_episode_publishes_its_url_as_its_guid(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """An episode of a yt-dlp source keeps its source_url as a permalink GUID and its itunes:summary."""
    mock_download_db.release.side_effect = _publishing(sample_downloads[:1])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)

    item = ET.fromstring(feed_xml.read_bytes()).find("channel/item")
    assert item is not None
    guid = item.find("guid")
    assert guid is not None
    assert guid.text == "https://youtube.com/watch?v=video1"
    assert guid.get("isPermaLink") == "true"
    assert (
        item.findtext("{http://www.itunes.com/dtds/podcast-1.0.dtd}summary")
        == "Description for video 1"
    )


async def test_a_mirrored_episode_publishes_its_id_and_its_html_notes(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """A podcast feed's episode publishes its ID as a GUID and its notes as the show's HTML."""
    notes = (
        '<p>Show notes with <a href="https://x.example/?a=1&amp;b=2">a link</a>.</p>'
    )
    test_feed.source_type = SourceType.PODCAST
    episode = sample_downloads[0].model_copy(
        update={
            "id": "3f1c9a0b7d2e4f60",
            "source_url": "https://show.example.com/episodes/1",
            "description": notes,
        }
    )
    mock_download_db.release.side_effect = _publishing([episode])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)
    xml_bytes = feed_xml.read_bytes()

    item = ET.fromstring(xml_bytes).find("channel/item")
    assert item is not None
    guid = item.find("guid")
    assert guid is not None
    assert guid.text == "3f1c9a0b7d2e4f60"
    assert guid.get("isPermaLink") == "false"
    assert item.findtext("link") == "https://show.example.com/episodes/1"
    assert item.findtext("description") == notes
    assert f"<description><![CDATA[{notes}]]></description>".encode() in xml_bytes
    assert item.find("{http://www.itunes.com/dtds/podcast-1.0.dtd}summary") is None


async def test_a_mirrored_episode_publishes_its_type_season_and_number(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """Each item carries the type, season and number stored for it, and only the numbers it has."""
    test_feed.source_type = SourceType.PODCAST
    bonus = sample_downloads[0].model_copy(
        update={"episode_type": EpisodeType.BONUS, "season": 3, "episode_number": 12}
    )
    trailer = sample_downloads[1].model_copy(
        update={"episode_type": EpisodeType.TRAILER, "season": 1}
    )
    mock_download_db.release.side_effect = _publishing([bonus, trailer])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)

    itunes = "{http://www.itunes.com/dtds/podcast-1.0.dtd}"
    items = ET.fromstring(feed_xml.read_bytes()).findall("channel/item")
    assert [
        (
            item.findtext(f"{itunes}episodeType"),
            item.findtext(f"{itunes}season"),
            item.findtext(f"{itunes}episode"),
        )
        for item in items
    ] == [("bonus", "3", "12"), ("trailer", "1", None)]


async def test_mirrored_notes_that_cannot_be_cdata_are_published_escaped(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """Show notes holding "]]>" are escaped instead, and read back as written."""
    notes = "<pre>if a[b[0]]>1: pass</pre>"
    test_feed.source_type = SourceType.PODCAST
    episode = sample_downloads[0].model_copy(update={"description": notes})
    mock_download_db.release.side_effect = _publishing([episode])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)
    xml_bytes = feed_xml.read_bytes()

    item = ET.fromstring(xml_bytes).find("channel/item")
    assert item is not None
    assert item.findtext("description") == notes
    assert b"<![CDATA[" not in xml_bytes


# --- Tests for podcast:transcript elements ---


@pytest.mark.parametrize(
    ("ext", "mime_type"), [("vtt", "text/vtt"), ("srt", "application/x-subrip")]
)
async def test_transcript_element_included_when_metadata_present(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
    ext: str,
    mime_type: str,
):
    """A transcript is linked with its MIME type and its own language, not the feed's."""
    feed_id = TEST_FEED_ID
    sample_downloads[0].transcript_ext = ext
    sample_downloads[0].transcript_lang = "es"

    mock_download_db.release.side_effect = _publishing(sample_downloads)

    await rss_generator.update_feed(feed_id, test_feed)
    xml_bytes = feed_xml.read_bytes()

    root = ET.fromstring(xml_bytes)
    channel = root.find("channel")
    assert channel is not None

    podcast_ns = {"podcast": "https://podcastindex.org/namespace/1.0"}
    items = channel.findall("item")
    assert len(items) == 2

    # First item should have transcript element
    first_item = items[0]
    transcript_elem = first_item.find("podcast:transcript", podcast_ns)
    assert transcript_elem is not None

    # Verify attributes
    expected_url = f"{TEST_BASE_URL}/transcripts/{TEST_FEED_ID}/video1.es.{ext}"
    assert transcript_elem.get("url") == expected_url
    assert transcript_elem.get("type") == mime_type
    assert transcript_elem.get("language") == "es"
    assert transcript_elem.get("rel") == "captions"

    # Second item should not have transcript element
    second_item = items[1]
    second_transcript = second_item.find("podcast:transcript", podcast_ns)
    assert second_transcript is None


async def test_anypods_transcript_replaces_the_captions_in_the_feed(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """A transcribed episode links anypod's WebVTT, not the source's captions."""
    sample_downloads[0].transcript_ext = "vtt"
    sample_downloads[0].transcript_lang = "en"
    sample_downloads[0].transcribed_at = datetime(2026, 12, 1, tzinfo=UTC)
    mock_download_db.release.side_effect = _publishing(sample_downloads)

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)

    root = ET.fromstring(feed_xml.read_bytes())
    podcast_ns = {"podcast": "https://podcastindex.org/namespace/1.0"}
    transcripts = [
        item.findall("podcast:transcript", podcast_ns)
        for item in root.findall("channel/item")
    ]
    assert [[dict(t.attrib) for t in found] for found in transcripts] == [
        [
            {
                "url": f"{TEST_BASE_URL}/transcripts/{TEST_FEED_ID}/video1/anypod.vtt",
                "type": "text/vtt",
                "language": "en",
                "rel": "captions",
            }
        ],
        [],
    ]


async def test_chapters_link_names_their_version_and_changes_with_them(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    sample_downloads: list[Download],
    feed_xml: Path,
):
    """An episode with chapters links them under a digest that changes when they do; one without has no tag."""
    podcast_ns = {"podcast": "https://podcastindex.org/namespace/1.0"}

    async def links(titles: list[str] | None) -> list[list[dict[str, str]]]:
        sample_downloads[0].chapters = (
            None
            if titles is None
            else [
                Chapter(
                    start=i * 60.0,
                    title=t,
                    ad=False,
                    resumed=False,
                    creator_start=None,
                    creator_title=None,
                )
                for i, t in enumerate(titles)
            ]
        )
        mock_download_db.release.side_effect = _publishing(sample_downloads)
        await rss_generator.update_feed(TEST_FEED_ID, test_feed)
        root = ET.fromstring(feed_xml.read_bytes())
        return [
            [dict(c.attrib) for c in item.findall("podcast:chapters", podcast_ns)]
            for item in root.findall("channel/item")
        ]

    first = await links(["Intro", "Rockets"])
    second = await links(["Intro", "Rockets and more"])
    empty = await links([])

    prefix = f"{TEST_BASE_URL}/chapters/{TEST_FEED_ID}/video1/"
    assert [len(found) for found in first] == [1, 0]
    [tag] = first[0]
    assert tag["type"] == "application/json+chapters"
    assert tag["url"].startswith(prefix) and tag["url"].endswith(".json")
    [changed] = second[0]
    assert changed["url"].startswith(prefix) and changed["url"] != tag["url"]
    assert empty == [[], []]


async def test_feed_with_none_description_and_empty_author_email(
    rss_generator: RSSFeedGenerator,
    mock_download_db: MagicMock,
    test_feed: Feed,
    feed_xml: Path,
):
    """Manual/minimal feeds with description=None and no author_email generate valid RSS."""
    test_feed.description = None
    test_feed.author_email = ""
    mock_download_db.release.side_effect = _publishing([])

    await rss_generator.update_feed(TEST_FEED_ID, test_feed)
    xml_bytes = feed_xml.read_bytes()

    root = ET.fromstring(xml_bytes)
    channel = root.find("channel")
    assert channel is not None
    desc = channel.find("description")
    assert desc is not None and desc.text == "No description available"

    itunes_ns = {"itunes": "http://www.itunes.com/dtds/podcast-1.0.dtd"}
    assert channel.find("itunes:author", itunes_ns) is not None
    assert channel.find("itunes:owner", itunes_ns) is None
