"""Tests for the StateReconciler: what applying a feed's config leaves in the database and on disk."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.database import events_of, lose_table
from helpers.downloads import make_episode, seed_download
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import Downloader
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    CursorCause,
    Download,
    DownloadStatus,
    EventType,
    Feed,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    ImageDownloadError,
    SourceError,
    StateReconciliationError,
    YtdlpApiError,
)
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.image_downloader import ImageDownloader
from anypod.media_processor import MediaProcessor
from anypod.path_manager import PathManager
from anypod.podcast_feed import PodcastSource
from anypod.sources import SourceSelector
from anypod.state_reconciler import (
    MIN_SYNC_DATE,
    FeedReconcileOutcome,
    StateReconciler,
)
from anypod.ytdlp_wrapper import YtdlpSource

FEED_ID = "talk"
URL = "https://example.com/talk"
RUN_ID = "run-1"

CREATED, UPDATED, UNCHANGED, RETIRED = (
    FeedReconcileOutcome.CREATED,
    FeedReconcileOutcome.UPDATED,
    FeedReconcileOutcome.UNCHANGED,
    FeedReconcileOutcome.RETIRED,
)
QUEUED, DOWNLOADED, ARCHIVED = (
    DownloadStatus.QUEUED,
    DownloadStatus.DOWNLOADED,
    DownloadStatus.ARCHIVED,
)
CREATOR, AUTO = TranscriptSource.CREATOR, TranscriptSource.AUTO

MAY = datetime(2024, 5, 1, tzinfo=UTC)
JUNE = datetime(2024, 6, 1, tzinfo=UTC)
JULY = datetime(2024, 7, 1, tzinfo=UTC)
SYNCED = datetime(2024, 9, 1, tzinfo=UTC)
SINCE, KEEP_LAST = CursorCause.SINCE_CHANGED, CursorCause.KEEP_LAST_CHANGED

ART = "https://example.com/art.jpg"
OTHER_ART = "https://example.com/other.jpg"


class Source:
    """What is at the feed's URL, as yt-dlp reads it.

    Attributes:
        source_type: What discovery finds the URL to be.
        resolved_url: Where discovery finds the episodes listed.
        title: The title the source gives the feed.
        image: The artwork the source gives the feed, if any.
        captions: Which captions each episode has; one not named is gone.
        failure: Why episodes cannot be looked up, if they cannot.
        meanwhile: What happens elsewhere while the feed is fetched.
        asked: What the source was asked, in order.
    """

    def __init__(self, paths: PathManager) -> None:
        self._paths = paths
        self.source_type = SourceType.CHANNEL
        self.resolved_url: str | None = f"{URL}/videos"
        self.title = "Talk"
        self.image: str | None = None
        self.captions: dict[str, TranscriptSource] = {}
        self.failure: SourceError | None = None
        self.meanwhile: Callable[[], Awaitable[object]] | None = None
        self.asked: list[str] = []

    def has_own_handler(self, url: str) -> bool:
        """Leave the URL to discovery."""
        return False

    async def discover(self, feed_id: str, url: str) -> tuple[SourceType, str | None]:
        """Give what yt-dlp finds at the URL."""
        assert feed_id == FEED_ID and url.startswith("https://")
        return self.source_type, self.resolved_url

    async def fetch_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Give the metadata of a feed yt-dlp reads."""
        assert source_type != SourceType.PODCAST
        return await self.describe(feed_id, feed_config, source_type, resolved_url)

    async def describe(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Give the feed's own metadata, from where it was last discovered to be."""
        self.asked.append("fetch")
        if self.meanwhile is not None:
            await self.meanwhile()
        return Feed(
            id=feed_id,
            is_enabled=True,
            source_type=source_type,
            source_url=feed_config.url,
            resolved_url=resolved_url,
            link=feed_config.url,
            last_successful_sync=MIN_SYNC_DATE,
            title=self.title,
            remote_image_url=self.image,
        )

    async def refresh_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> Download | None:
        """Give an episode's metadata, naming the captions it has."""
        self.asked.append(f"look up {download.id}")
        if self.failure is not None:
            raise self.failure
        captions = self.captions.get(download.id)
        return captions and download.model_copy(update={"transcript_source": captions})

    async def download_transcript(
        self,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
    ) -> str:
        """Write an episode's captions into place."""
        file = await self._paths.transcript_path(
            download.feed_id, download.id, transcript_lang, "vtt"
        )
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(transcript_source.value)
        return "vtt"


class PodcastReader:
    """The source as read when it is a podcast feed, and only then."""

    def __init__(self, source: Source) -> None:
        self._source = source

    async def is_podcast_feed(self, feed_id: str, url: str) -> bool:
        """Discover whether the URL is a podcast feed."""
        self._source.asked.append("discover")
        return self._source.source_type == SourceType.PODCAST

    async def fetch_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Give the podcast feed's metadata."""
        assert source_type == SourceType.PODCAST
        return await self._source.describe(
            feed_id, feed_config, source_type, resolved_url
        )


class Talk:
    """The feed under test: its config, database, files and source, and the reconciler between them.

    Attributes:
        images: Gives every image as a JPEG unless told otherwise.
    """

    def __init__(self, core: SqlalchemyCore, data_dir: Path) -> None:
        self.core = core
        self.configs: dict[str, FeedConfig] = {}
        self.feeds = FeedDatabase(core)
        self.downloads = DownloadDatabase(core)
        self.paths = PathManager(data_dir, "http://anypod.test")
        self.source = Source(self.paths)
        self.images = MagicMock(spec=ImageDownloader)
        self.images.download_feed_image_direct = AsyncMock(return_value="jpg")
        self.images.download_feed_image_from_source = AsyncMock(return_value="jpg")
        files = FileManager(self.paths)
        sources = SourceSelector(
            cast(YtdlpSource, self.source),
            cast(PodcastSource, PodcastReader(self.source)),
        )
        self.reconciler = StateReconciler(
            files,
            self.images,
            self.feeds,
            self.downloads,
            sources,
            Downloader(
                self.downloads,
                files,
                sources,
                MagicMock(spec=FFProbe),
                MagicMock(spec=FFmpeg),
                MagicMock(spec=MediaProcessor),
            ),
            config_store_with_feeds(self.configs),
        )

    async def apply(self, **config: object) -> FeedReconcileOutcome:
        """Apply a config of the feed, scheduled at ``URL`` unless it says otherwise."""
        self.configs[FEED_ID] = FeedConfig.model_validate(
            {"url": URL, "schedule": "0 * * * *", **config}
        )
        return await self.reconciler.reconcile_feed(FEED_ID, RUN_ID)

    async def apply_manual(self, **metadata: object) -> FeedReconcileOutcome:
        """Apply a config that fills the feed by hand."""
        return await self.apply(schedule="manual", metadata=metadata)

    async def synced(self) -> None:
        """Move the feed's cursor on, as a sync does."""
        await self.feeds.mark_sync_success(FEED_ID, SYNCED, "sync")

    async def feed(self) -> Feed:
        """The feed as the database holds it."""
        return await self.feeds.get_feed_by_id(FEED_ID)

    async def store(
        self, id: str, status: DownloadStatus = DOWNLOADED, **values: Any
    ) -> None:
        """Put an audio episode in the database."""
        audio = {"ext": "m4a", "mime_type": "audio/mp4"}
        episode = make_episode(FEED_ID, id, status, **(audio | values))
        await seed_download(self.downloads, episode)

    async def store_with_captions(self, id: str) -> Path:
        """Store an episode with the creator's English captions; returns their file."""
        await self.store(
            id, transcript_ext="vtt", transcript_lang="en", transcript_source=CREATOR
        )
        file = await self.paths.transcript_path(FEED_ID, id, "en", "vtt")
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("old")
        return file

    async def captions(self, id: str) -> tuple[str | None, TranscriptSource | None]:
        """The language and origin of the captions an episode's row names."""
        download = await self.downloads.get_download_by_id(FEED_ID, id)
        assert (download.transcript_ext is None) == (download.transcript_lang is None)
        return download.transcript_lang, download.transcript_source

    async def cursor_moves(self) -> list[str]:
        """Why the applies moved the feed's cursor, oldest first."""
        events, _ = await EventDatabase(self.core).list_events(
            feed_id=FEED_ID,
            download_id=None,
            run_id=RUN_ID,
            query=None,
            types=[EventType.CURSOR_MOVED],
            since=None,
            until=None,
            limit=10,
        )
        return [event.detail["cause"] for event in events[::-1]]


@pytest_asyncio.fixture
async def talk(tmp_path: Path) -> AsyncGenerator[Talk]:
    """A config and a database with no feeds yet."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    yield Talk(core, tmp_path / "data")
    await core.close()


# --- A feed new to the config ---


async def test_a_new_feed_is_stored_as_discovered_and_configured(talk: Talk) -> None:
    """Its cursor starts at the beginning, so the first sync takes everything."""
    talk.source.image = ART

    outcome = await talk.apply(
        keep_last=5, transcribe=True, remember_spellings=False, transcript_lang="en"
    )

    assert outcome == CREATED
    feed = await talk.feed()
    assert (feed.title, feed.is_enabled) == ("Talk", True)
    assert (feed.source_type, feed.source_url, feed.resolved_url, feed.link) == (
        SourceType.CHANNEL,
        URL,
        f"{URL}/videos",
        URL,
    )
    assert (feed.last_successful_sync, feed.since) == (MIN_SYNC_DATE, None)
    assert (feed.keep_last, feed.transcribe, feed.remember_spellings) == (
        5,
        True,
        False,
    )
    assert feed.transcript_lang == "en"
    assert feed.transcript_source_priority == [CREATOR, AUTO]
    assert (feed.remote_image_url, feed.image_ext) == (ART, "jpg")


async def test_a_new_feeds_cursor_starts_at_since(talk: Talk) -> None:
    """The first sync looks no further back; a feed added paused is stored paused."""
    await talk.apply(since="2024-06-01", enabled=False)

    feed = await talk.feed()
    assert (feed.last_successful_sync, feed.since) == (JUNE, JUNE)
    assert feed.is_enabled is False


@pytest.mark.parametrize(
    ("direct", "from_source", "image_ext"),
    [
        ("png", "jpg", "png"),
        (ImageDownloadError("no"), "jpg", "jpg"),
        (ImageDownloadError("no"), ImageDownloadError("no"), None),
    ],
    ids=["override", "override_fails", "both_fail"],
)
async def test_a_new_feed_takes_the_configs_artwork_or_else_the_sources(
    talk: Talk,
    direct: str | Exception,
    from_source: str | Exception,
    image_ext: str | None,
) -> None:
    """The feed is added even when no artwork can be had."""
    talk.images.download_feed_image_direct.side_effect = [direct]
    talk.images.download_feed_image_from_source.side_effect = [from_source]

    assert await talk.apply(metadata={"title": "Mine", "image_url": ART}) == CREATED

    talk.images.download_feed_image_direct.assert_awaited_once_with(FEED_ID, ART)
    if isinstance(direct, Exception):
        [(source_feed, config)] = [
            call.args for call in talk.images.download_feed_image_from_source.mock_calls
        ]
        assert (source_feed.id, config) == (FEED_ID, talk.configs[FEED_ID])
    feed = await talk.feed()
    assert (feed.title, feed.image_ext) == ("Mine", image_ext)


async def test_a_manual_feed_is_described_by_its_config_alone(talk: Talk) -> None:
    """Nothing is asked of a source, on adding it or on changing it."""
    talk.images.download_feed_image_direct.side_effect = ["jpg", "png"]
    metadata = {
        "title": "By hand",
        "subtitle": "Picked",
        "description": "Episodes I liked",
        "language": "fr",
        "author": "Me",
        "author_email": "me@example.com",
        "category": "Technology",
        "podcast_type": "serial",
        "explicit": True,
        "image_url": ART,
    }

    outcomes = [
        await talk.apply_manual(**metadata),
        await talk.apply_manual(**metadata),
    ]
    feed = await talk.feed()
    outcomes.append(await talk.apply_manual(title="Renamed", image_url=OTHER_ART))
    changed = await talk.feed()

    assert outcomes == [CREATED, UNCHANGED, UPDATED]
    assert talk.source.asked == []
    assert (feed.source_type, feed.source_url, feed.link) == (
        SourceType.MANUAL,
        URL,
        URL,
    )
    stored = {name: getattr(feed, name) for name in metadata if name != "image_url"}
    assert {name: str(value).lower() for name, value in stored.items()} == {
        name: str(metadata[name]).lower() for name in stored
    }
    assert (feed.remote_image_url, feed.image_ext) == (ART, "jpg")
    assert (changed.title, changed.subtitle) == ("Renamed", None)
    assert (changed.remote_image_url, changed.image_ext) == (OTHER_ART, "png")


async def test_a_manual_feed_whose_artwork_cannot_be_had_is_still_added(
    talk: Talk,
) -> None:
    """It has no image until the next change of its artwork."""
    talk.images.download_feed_image_direct.side_effect = ImageDownloadError("no")

    assert await talk.apply_manual(title="By hand", image_url=ART) == CREATED

    assert (await talk.feed()).image_ext is None


async def test_a_podcast_feed_is_discovered_once(talk: Talk) -> None:
    """Its row never has a resolved URL, and is not discovered again for that."""
    talk.source.source_type = SourceType.PODCAST

    outcomes = [await talk.apply(), await talk.apply()]

    assert outcomes == [CREATED, UNCHANGED]
    assert (await talk.feed()).source_type == SourceType.PODCAST
    assert talk.source.asked == ["discover", "fetch", "fetch"]


async def test_a_podcast_feed_with_yt_args_is_refused(talk: Talk) -> None:
    """They would do nothing, whether the feed is new or already stored."""
    talk.source.source_type = SourceType.PODCAST

    with pytest.raises(StateReconciliationError):
        await talk.apply(yt_args="--no-playlist")
    await talk.apply()
    with pytest.raises(StateReconciliationError):
        await talk.apply(yt_args="--no-playlist")

    assert talk.source.asked == ["discover", "discover", "fetch"]


# --- A feed whose config changes ---


async def test_applying_the_same_config_again_changes_nothing(talk: Talk) -> None:
    """The source is not discovered, and neither artwork nor captions are fetched, again."""
    talk.source.image = ART
    await talk.apply(transcript_lang="en")
    await talk.store("ep")

    assert await talk.apply(transcript_lang="en") == UNCHANGED

    assert talk.source.asked == ["discover", "fetch", "fetch"]
    talk.images.download_feed_image_from_source.assert_awaited_once()


@pytest.mark.parametrize(
    ("since", "cursor"), [(None, MIN_SYNC_DATE), ("2024-06-01", JUNE)]
)
async def test_enabling_a_feed_again_starts_it_over(
    talk: Talk, since: str | None, cursor: datetime
) -> None:
    """Pausing keeps its cursor and failures; resuming clears them and finds the source again."""
    await talk.apply(since=since)
    await talk.synced()
    await talk.feeds.mark_sync_failure(FEED_ID)

    assert await talk.apply(since=since, enabled=False) == UPDATED
    paused = await talk.feed()
    assert await talk.apply(since=since) == UPDATED
    resumed = await talk.feed()

    assert (paused.is_enabled, paused.last_successful_sync) == (False, SYNCED)
    assert paused.consecutive_failures == 1
    assert (resumed.is_enabled, resumed.last_successful_sync) == (True, cursor)
    assert (resumed.consecutive_failures, resumed.last_failed_sync) == (0, None)
    assert await talk.cursor_moves() == ["enabled"]
    assert talk.source.asked.count("discover") == 2


async def test_a_new_url_starts_the_feed_over(talk: Talk) -> None:
    """The cursor and failures belonged to the old source."""
    await talk.apply()
    await talk.synced()
    await talk.feeds.mark_sync_failure(FEED_ID)
    talk.source.resolved_url = "https://example.com/new/videos"

    assert await talk.apply(url="https://example.com/new") == UPDATED

    feed = await talk.feed()
    assert (feed.source_url, feed.resolved_url, feed.link) == (
        "https://example.com/new",
        "https://example.com/new/videos",
        "https://example.com/new",
    )
    assert (feed.last_successful_sync, feed.consecutive_failures) == (MIN_SYNC_DATE, 0)
    assert await talk.cursor_moves() == ["url_changed"]


async def test_a_manual_feed_given_a_schedule_is_discovered(talk: Talk) -> None:
    """It may have had the URL all along, but was never read from it."""
    await talk.apply_manual(title="By hand")

    assert await talk.apply() == UPDATED

    feed = await talk.feed()
    assert (feed.source_type, feed.title) == (SourceType.CHANNEL, "Talk")


async def test_a_feed_stored_without_a_resolved_url_is_discovered_once(
    talk: Talk,
) -> None:
    """Finding where its episodes are listed does not move its cursor."""
    talk.source.resolved_url = None
    await talk.apply()
    await talk.synced()
    talk.source.resolved_url = f"{URL}/videos"

    outcomes = [await talk.apply(), await talk.apply()]

    assert outcomes == [UPDATED, UNCHANGED]
    feed = await talk.feed()
    assert (feed.resolved_url, feed.last_successful_sync) == (f"{URL}/videos", SYNCED)
    assert talk.source.asked.count("discover") == 2


async def test_removed_overrides_give_way_to_the_source(talk: Talk) -> None:
    """What the source has no value for is cleared, artwork included."""
    await talk.apply(metadata={"title": "Mine", "language": "fr", "image_url": ART})

    assert await talk.apply() == UPDATED

    feed = await talk.feed()
    assert (feed.title, feed.language) == ("Talk", None)
    assert (feed.remote_image_url, feed.image_ext) == (None, None)


@pytest.mark.parametrize(
    ("override", "source_image", "outcome", "asked", "image_ext"),
    [
        (OTHER_ART, ART, "png", "direct", "png"),
        (OTHER_ART, ART, ImageDownloadError("no"), "direct", "jpg"),
        (None, OTHER_ART, "png", "source", "png"),
        (None, OTHER_ART, ImageDownloadError("no"), "source", "jpg"),
        (None, OTHER_ART, None, "source", "jpg"),
        (ART, OTHER_ART, "png", None, "jpg"),
        (None, ART, "png", None, "jpg"),
    ],
    ids=[
        "changed",
        "changed_fails",
        "removed",
        "removed_fails",
        "removed_source_has_none",
        "kept",
        "removed_same_image",
    ],
)
async def test_changed_artwork_is_fetched_from_where_it_now_comes(
    talk: Talk,
    override: str | None,
    source_image: str,
    outcome: str | Exception | None,
    asked: str | None,
    image_ext: str,
) -> None:
    """A changed override is fetched directly, a removed one from the source, and a failure keeps the old file."""
    await talk.apply(metadata={"image_url": ART})
    talk.source.image = source_image
    direct = talk.images.download_feed_image_direct = AsyncMock(side_effect=[outcome])
    from_source = talk.images.download_feed_image_from_source = AsyncMock(
        side_effect=[outcome]
    )

    await talk.apply(metadata={"image_url": override} if override else None)

    assert direct.await_args_list == (
        [((FEED_ID, override),)] if asked == "direct" else []
    )
    assert from_source.await_count == (1 if asked == "source" else 0)
    assert (await talk.feed()).image_ext == image_ext


async def test_turning_transcription_off_empties_the_queue(talk: Talk) -> None:
    """Turning it on queues nothing: that is for episodes yet to come."""
    await talk.apply()
    await talk.store("ep")
    await talk.apply(transcribe=True)
    queued_by_turning_on = await talk.downloads.count_queued_transcriptions([])
    await talk.downloads.queue_transcriptions(FEED_ID, ["ep"])
    still_on = await talk.apply(transcribe=True)
    queued = await talk.downloads.get_download_by_id(FEED_ID, "ep")

    assert await talk.apply(transcribe=False) == UPDATED

    dequeued = await talk.downloads.get_download_by_id(FEED_ID, "ep")
    assert (queued_by_turning_on, still_on) == (0, UNCHANGED)
    assert queued.transcription_queued_at is not None
    assert dequeued.transcription_queued_at is None
    assert (await talk.feed()).transcribe is False


# --- Changes of since and keep_last ---


@pytest.mark.parametrize(
    ("before", "after", "downloaded", "cursor", "restored"),
    [
        pytest.param((JUNE, 10), (JUNE, 10), 1, None, "", id="unchanged"),
        pytest.param(
            (JUNE, None),
            (MAY, None),
            1,
            (MAY, SINCE),
            "may jun jul",
            id="since-earlier",
        ),
        pytest.param(
            (JUNE, None),
            (None, None),
            1,
            (MIN_SYNC_DATE, SINCE),
            "apr may jun jul",
            id="since-removed",
        ),
        pytest.param((MAY, None), (JULY, None), 1, None, "", id="since-later"),
        pytest.param((None, None), (JUNE, None), 1, None, "", id="since-added"),
        pytest.param(
            (None, 10), (JULY, 10), 3, (JULY, SINCE), "jul", id="since-added-room"
        ),
        pytest.param(
            (None, 5),
            (None, 7),
            5,
            (MIN_SYNC_DATE, KEEP_LAST),
            "jun jul",
            id="keep-last-raised",
        ),
        pytest.param(
            (JUNE, 3), (JUNE, 4), 3, (JUNE, KEEP_LAST), "jul", id="raised-with-since"
        ),
        pytest.param((None, 10), (None, 5), 8, None, "", id="keep-last-lowered"),
        pytest.param(
            (None, 5),
            (None, None),
            3,
            (MIN_SYNC_DATE, KEEP_LAST),
            "apr may jun jul",
            id="keep-last-removed",
        ),
        pytest.param(
            (JUNE, 5),
            (JUNE, None),
            3,
            (JUNE, KEEP_LAST),
            "jun jul",
            id="keep-last-removed-with-since",
        ),
        pytest.param(
            (JUNE, 8),
            (None, 8),
            5,
            (MIN_SYNC_DATE, SINCE),
            "may jun jul",
            id="since-removed-under-keep-last",
        ),
        pytest.param((JUNE, 5), (MAY, 5), 5, (MAY, SINCE), "", id="keep-last-full"),
        pytest.param(
            (JUNE, 5), (MAY, 6), 4, (MAY, SINCE), "jun jul", id="both-loosened"
        ),
        pytest.param(
            (JUNE, None), (MAY, 3), 2, (MAY, SINCE), "jul", id="keep-last-added"
        ),
    ],
)
async def test_a_looser_policy_restores_the_archived_episodes_it_lets_in(
    talk: Talk,
    before: tuple[datetime | None, int | None],
    after: tuple[datetime | None, int | None],
    downloaded: int,
    cursor: tuple[datetime, CursorCause] | None,
    restored: str,
) -> None:
    """The newest come back first, as many as fit, and the cursor moves to where the next sync must look.

    ``before`` and ``after`` are ``(since, keep_last)``. An episode of each
    month from April to July is archived.
    """
    await talk.apply(since=before[0], keep_last=before[1])
    for n in range(downloaded):
        await talk.store(f"kept{n}")
    for month, name in enumerate(("apr", "may", "jun", "jul"), start=4):
        published = datetime(2024, month, 15, tzinfo=UTC)
        await talk.store(name, ARCHIVED, published=published)
    await talk.synced()

    outcome = await talk.apply(since=after[0], keep_last=after[1])

    assert outcome == (UNCHANGED if before == after else UPDATED)
    queued = await talk.downloads.get_downloads_by_status(QUEUED, FEED_ID)
    assert " ".join(d.id for d in reversed(queued)) == restored
    feed = await talk.feed()
    assert (feed.since, feed.keep_last) == after
    assert feed.last_successful_sync == (cursor[0] if cursor else SYNCED)
    assert await talk.cursor_moves() == ([cursor[1].value] if cursor else [])
    if queued:
        [event] = await events_of(talk.core, FEED_ID, queued[0].id, RUN_ID)
        assert event.detail["cause"] == "restored"


async def test_a_looser_policy_moves_the_cursor_with_nothing_to_restore(
    talk: Talk,
) -> None:
    """The next sync still has to look further back."""
    await talk.apply(since=JUNE)
    await talk.synced()

    assert await talk.apply(since=MAY) == UPDATED

    assert (await talk.feed()).last_successful_sync == MAY


# --- Changes of the captions a feed takes ---


async def test_turning_captions_on_fetches_them_for_the_episodes_there_are(
    talk: Talk,
) -> None:
    """An episode without captions, or gone from the source, is passed over, and one not downloaded is not asked for."""
    await talk.apply()
    for id in ("made", "generated", "silent", "gone"):
        await talk.store(id)
    await talk.store("queued", QUEUED)
    had_some = await talk.store_with_captions("had")
    talk.source.captions = {
        "made": CREATOR,
        "generated": AUTO,
        "silent": TranscriptSource.NOT_AVAILABLE,
        "queued": CREATOR,
        "had": AUTO,
    }

    assert await talk.apply(transcript_lang="en") == UPDATED

    assert await talk.captions("made") == ("en", CREATOR)
    assert await talk.captions("generated") == ("en", AUTO)
    for id in ("silent", "gone", "queued"):
        assert (await talk.captions(id))[0] is None
    assert "look up queued" not in talk.source.asked
    assert had_some.read_text() == "old"


async def test_turning_captions_on_fails_when_an_episode_cannot_be_looked_up(
    talk: Talk,
) -> None:
    """The apply is not recorded as done, so the next one tries again."""
    await talk.apply()
    await talk.store("ep")
    talk.source.failure = YtdlpApiError("HTTP 500")

    with pytest.raises(StateReconciliationError) as raised:
        await talk.apply(transcript_lang="en")

    assert raised.value.feed_id == FEED_ID
    assert (await talk.feed()).transcript_lang is None


@pytest.mark.parametrize("file", ["there", "missing", "stuck"])
async def test_turning_captions_off_forgets_them(talk: Talk, file: str) -> None:
    """The files are deleted, and the rows name none even when a file could not be."""
    await talk.apply(transcript_lang="en")
    captions = await talk.store_with_captions("ep")
    await talk.store("without")
    if file == "missing":
        captions.unlink()
    stuck = AsyncMock(side_effect=PermissionError)

    with patch("aiofiles.os.remove", new=stuck) if file == "stuck" else patch.dict({}):
        assert await talk.apply() == UPDATED

    assert await talk.captions("ep") == (None, None)
    assert captions.exists() is (file == "stuck")


@pytest.mark.parametrize(
    ("change", "lang", "source"),
    [
        ({"transcript_lang": "es"}, "es", CREATOR),
        ({"transcript_source_priority": ["auto"]}, "en", AUTO),
    ],
    ids=["language", "priority"],
)
async def test_other_captions_replace_the_ones_an_episode_has(
    talk: Talk, change: dict[str, object], lang: str, source: TranscriptSource
) -> None:
    """The old file is deleted, and the new one takes its place in the row."""
    await talk.apply(transcript_lang="en")
    old = await talk.store_with_captions("ep")
    talk.source.captions = {"ep": source}

    assert await talk.apply(**({"transcript_lang": "en"} | change)) == UPDATED

    assert await talk.captions("ep") == (lang, source)
    new = await talk.paths.transcript_path(FEED_ID, "ep", lang, "vtt")
    assert new.read_text() == source.value
    assert old.exists() is (old == new)


# --- A feed gone from the config, and startup ---


async def test_a_feed_removed_from_the_config_is_retired_once(talk: Talk) -> None:
    """It stops syncing and keeps its episodes; a feed anypod never had is nothing to retire."""
    await talk.apply()
    await talk.store("ep")
    del talk.configs[FEED_ID]

    outcomes = [
        await talk.reconciler.reconcile_feed(id, RUN_ID)
        for id in (FEED_ID, FEED_ID, "never")
    ]

    assert outcomes == [RETIRED, UNCHANGED, UNCHANGED]
    assert (await talk.feed()).is_enabled is False
    assert len(await talk.downloads.get_downloads_by_status(DOWNLOADED, FEED_ID)) == 1


async def test_an_apply_leaves_another_feeds_episodes_alone(talk: Talk) -> None:
    """Neither its archive nor its captions follow this feed's config."""
    await talk.apply(since=JUNE, transcript_lang="en")
    other = (await talk.feed()).model_copy(update={"id": "other"})
    await talk.feeds.upsert_feed(other)
    captions = {"transcript_ext": "vtt", "transcript_lang": "en"}
    for id, status in (("archived", ARCHIVED), ("made", DOWNLOADED)):
        await seed_download(
            talk.downloads,
            make_episode("other", id, status, transcript_source=CREATOR, **captions),
        )

    assert await talk.apply() == UPDATED

    archived = await talk.downloads.get_download_by_id("other", "archived")
    made = await talk.downloads.get_download_by_id("other", "made")
    assert (archived.status, made.transcript_lang) == (ARCHIVED, "en")


async def test_startup_retires_and_pauses_feeds_without_the_network(talk: Talk) -> None:
    """Removed and paused feeds stop at once; the rest waits for the full apply."""
    await talk.apply()
    feed = await talk.feed()
    for id in ("paused", "removed"):
        await talk.feeds.upsert_feed(
            feed.model_copy(update={"id": id, "image_ext": "png"})
        )
    talk.configs["paused"] = FeedConfig.model_validate(
        {"url": URL, "schedule": "0 * * * *", "enabled": False}
    )
    talk.configs["added"] = talk.configs[FEED_ID]
    talk.source.asked.clear()

    await talk.reconciler.reconcile_local_state()

    feeds = {f.id: (f.is_enabled, f.image_ext) for f in await talk.feeds.get_feeds()}
    assert feeds == {
        FEED_ID: (True, "jpg"),
        "paused": (False, "png"),
        "removed": (False, "png"),
    }
    assert talk.source.asked == []


# --- A database that fails ---


@pytest.mark.parametrize("stored", [False, True], ids=["new", "known"])
async def test_an_apply_that_cannot_be_stored_fails(talk: Talk, stored: bool) -> None:
    """The error names the feed."""
    if stored:
        await talk.apply()
    talk.source.title = "Renamed"
    talk.source.meanwhile = lambda: lose_table(talk.core, "feed")

    with pytest.raises(StateReconciliationError) as raised:
        await talk.apply()

    assert raised.value.feed_id == FEED_ID


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ({"since": JUNE}, {}),
        ({"transcript_lang": "en"}, {}),
        ({"transcribe": True}, {}),
    ],
    ids=["archived", "captions", "transcription_queue"],
)
async def test_an_apply_that_cannot_read_the_episodes_fails(
    talk: Talk, before: dict[str, object], after: dict[str, object]
) -> None:
    """The error names the feed, and its row keeps the old config for the next apply."""
    await talk.apply(**before)
    talk.source.meanwhile = lambda: lose_table(talk.core, "download")

    with pytest.raises(StateReconciliationError) as raised:
        await talk.apply(**after)

    assert raised.value.feed_id == FEED_ID


async def test_reconciling_fails_when_the_feeds_cannot_be_read(talk: Talk) -> None:
    """Neither one feed's apply nor startup goes on without them."""
    await lose_table(talk.core, "feed")

    with pytest.raises(StateReconciliationError):
        await talk.apply()
    with pytest.raises(StateReconciliationError):
        await talk.reconciler.reconcile_local_state()
