"""Tests for the Enqueuer: what a sync or a refresh leaves in the database for what the source gave."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from helpers.alembic import run_migrations
from helpers.database import events_of, lose_table
from helpers.downloads import make_episode, seed_download
from helpers.sources import no_podcast_source
import pytest
import pytest_asyncio
from sqlalchemy import update

from anypod.config import FeedConfig
from anypod.data_coordinator.enqueuer import Enqueuer
from anypod.data_coordinator.types import EnqueueResult
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    Event,
    Feed,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    DatabaseOperationError,
    DownloadStatusChangedError,
    EnqueueError,
    SourceError,
    YtdlpApiError,
    YtdlpFieldMissingError,
)
from anypod.sources import SourceFetch, SourceSelector
from anypod.ytdlp_wrapper import YtdlpSource

FEED_ID = "talk"
RUN_ID = "run-1"
NOW = datetime.now(UTC)
CURSOR = NOW - timedelta(days=1)

CONFIG = FeedConfig.model_validate(
    {"url": "https://example.com/talk", "schedule": "0 * * * *", "max_errors": 3}
)

QUEUED, UPCOMING, DOWNLOADED, ERROR, SKIPPED, ARCHIVED = (
    DownloadStatus.QUEUED,
    DownloadStatus.UPCOMING,
    DownloadStatus.DOWNLOADED,
    DownloadStatus.ERROR,
    DownloadStatus.SKIPPED,
    DownloadStatus.ARCHIVED,
)


def episode(id: str, status: DownloadStatus, **values: Any) -> Download:
    """An episode published an hour ago, as the source gives it or the database holds it."""
    published = {"published": NOW - timedelta(hours=1)}
    return make_episode(FEED_ID, id, status, **(published | values))


class Source:
    """A feed source holding what a test puts in it.

    Attributes:
        listed: The episodes the feed lists, each published at its own time.
        rejected: The IDs of entries it lists that no sync takes.
        failing: The IDs of entries it lists that failed in a way that can pass.
        truncated: Whether it stops answering partway through the listing.
        failure: Why the feed cannot be listed, if it cannot.
        pages: What each episode's own URL gives now; nothing is there unless set.
        meanwhile: What happens elsewhere while an episode's URL is fetched.
        fetched: The IDs of the episodes whose URL was fetched.
        listed_at: When the feed was listed.
    """

    def __init__(self) -> None:
        self.listed: list[Download] = []
        self.rejected: list[str] = []
        self.failing: set[str] = set()
        self.truncated = False
        self.failure: SourceError | None = None
        self.pages: dict[str, Download | SourceError] = {}
        self.meanwhile: Callable[[], Awaitable[object]] | None = None
        self.fetched: list[str] = []
        self.listed_at: datetime | None = None

    async def list_episodes(
        self, feed: Feed, feed_config: FeedConfig, cursor: datetime
    ) -> SourceFetch:
        """List what was published since the cursor."""
        assert feed.source_url == feed_config.url == CONFIG.url
        self.listed_at = datetime.now(UTC)
        if self.failure is not None:
            raise self.failure
        taken = [d for d in self.listed if d.published >= cursor]
        return SourceFetch(
            downloads=taken,
            sightings=[Sighting(d.id, d.title, d.source_url, None, None) for d in taken]
            + [
                Sighting(id, None, None, None, Rejection(RejectionRule.FILTER, {}))
                for id in self.rejected
            ]
            + [
                Sighting(
                    id,
                    None,
                    None,
                    None,
                    Rejection(
                        RejectionRule.UNAVAILABLE,
                        {"error": "HTTP 503", "temporary": True},
                    ),
                )
                for id in self.failing
            ],
            truncated=self.truncated,
        )

    async def refresh_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> Download | None:
        """Give what the episode's own URL gives now."""
        assert feed_config == CONFIG
        self.fetched.append(download.id)
        if self.meanwhile is not None:
            await self.meanwhile()
        page = self.pages.get(download.id)
        if isinstance(page, SourceError):
            raise page
        return page


class Talk:
    """The feed under test: its database, its source and the enqueuer between them."""

    def __init__(self, core: SqlalchemyCore) -> None:
        self.core = core
        self.downloads = DownloadDatabase(core)
        self.source = Source()
        self.enqueuer = self.enqueuer_over(self.downloads)

    def enqueuer_over(self, downloads: DownloadDatabase) -> Enqueuer:
        """An enqueuer of this feed reading downloads through ``downloads``."""
        return Enqueuer(
            FeedDatabase(self.core),
            downloads,
            EventDatabase(self.core),
            SourceSelector(cast(YtdlpSource, self.source), no_podcast_source()),
        )

    async def sync(
        self, cursor: datetime = CURSOR, since: datetime | None = None
    ) -> EnqueueResult:
        """Run the sync's enqueue phase."""
        config = CONFIG.model_copy(update={"since": since})
        return await self.enqueuer.enqueue_new_downloads(
            FEED_ID, config, cursor, RUN_ID
        )

    async def age_history(self, age: timedelta) -> None:
        """Make everything recorded so far have happened ``age`` ago."""
        async with self.core.session() as session:
            await session.execute(update(Event).values(at=datetime.now(UTC) - age))
            await session.commit()

    async def refresh(
        self, download: Download
    ) -> tuple[Download, list[str], bool, bool]:
        """Refresh a stored episode's metadata."""
        feed = await FeedDatabase(self.core).get_feed_by_id(FEED_ID)
        return await self.enqueuer.refresh_metadata(feed, CONFIG, download, RUN_ID)

    async def store(self, id: str, status: DownloadStatus, **values: Any) -> Download:
        """Put an episode in the database, and return it as read back."""
        await seed_download(self.downloads, episode(id, status, **values))
        return await self.stored(id)

    async def stored(self, id: str) -> Download:
        """The episode as the database holds it."""
        return await self.downloads.get_download_by_id(FEED_ID, id)

    async def skip(self, id: str) -> None:
        """Remove an episode from the feed, as an admin would."""
        await self.downloads.skip_download(FEED_ID, id, "removed")

    async def events(self, id: str) -> list[Event]:
        """What the run recorded about an entry, oldest first."""
        return await events_of(self.core, FEED_ID, id, RUN_ID)

    async def history(self, id: str) -> list[str]:
        """The sentences the run recorded about an entry, oldest first."""
        return [event.summary for event in await self.events(id)]


@pytest_asyncio.fixture
async def talk(tmp_path: Path) -> AsyncGenerator[Talk]:
    """A feed with no episodes yet, which anypod transcribes."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url=CONFIG.url,
            last_successful_sync=CURSOR,
            transcribe=True,
        )
    )
    yield Talk(core)
    await core.close()


# --- Syncing: what the feed lists ---


async def test_sync_stores_what_it_has_not_seen_and_records_what_it_rejects(
    talk: Talk,
) -> None:
    """A video is queued, an announced one waits, and an entry nobody wants is only recorded."""
    talk.source.listed = [
        episode("video", QUEUED),
        episode("premiere", UPCOMING, published=NOW + timedelta(days=1)),
        episode("old", QUEUED, published=CURSOR - timedelta(days=1)),
    ]
    talk.source.rejected = ["short"]

    result = await talk.sync()

    assert (result.seen, result.queued) == (3, 1)
    assert (await talk.stored("video")).status == QUEUED
    assert (await talk.stored("premiere")).status == UPCOMING
    assert await talk.history("video") == [
        "Seen in the source for the first time.",
        "Queued: a sync found it in the source.",
    ]
    assert [e.type.value for e in await talk.events("premiere")] == ["seen", "upcoming"]
    assert [e.type.value for e in await talk.events("short")] == ["seen", "rejected"]
    assert await talk.history("old") == []


@pytest.mark.parametrize(
    ("before", "listed", "after", "queued", "history"),
    [
        (UPCOMING, QUEUED, QUEUED, 1, ["it was announced and can now be downloaded."]),
        (ERROR, QUEUED, QUEUED, 1, ["the source still lists it after it failed."]),
        (ARCHIVED, QUEUED, QUEUED, 1, ["the source lists it and it was archived."]),
        (ERROR, UPCOMING, UPCOMING, 0, ["not downloadable yet."]),
        (DOWNLOADED, QUEUED, DOWNLOADED, 0, []),
        (SKIPPED, QUEUED, SKIPPED, 0, []),
        (QUEUED, QUEUED, QUEUED, 0, []),
    ],
)
async def test_sync_moves_an_episode_it_has_to_what_the_source_now_shows(
    talk: Talk,
    before: DownloadStatus,
    listed: DownloadStatus,
    after: DownloadStatus,
    queued: int,
    history: list[str],
) -> None:
    """An episode that can be downloaded now is queued, but one anypod has or was told to drop is not."""
    await talk.store("ep", before)
    talk.source.listed = [episode("ep", listed)]
    talk.source.pages = {"ep": episode("ep", UPCOMING)}

    result = await talk.sync()

    assert ((await talk.stored("ep")).status, result.queued) == (after, queued)
    recorded = await talk.history("ep")
    assert len(recorded) == len(history)
    assert all(end in line for end, line in zip(history, recorded, strict=True))


async def test_sync_gives_a_failed_episode_all_its_attempts_again(talk: Talk) -> None:
    """An episode in ERROR that the source still lists starts over, with its new title."""
    await talk.store("ep", ERROR, retries=3, last_error="HTTP 500")
    talk.source.listed = [episode("ep", QUEUED, title="Renamed")]

    await talk.sync()

    stored = await talk.stored("ep")
    assert (stored.retries, stored.last_error, stored.title) == (0, None, "Renamed")
    assert (await talk.events("ep"))[-1].detail == {"changed": ["title"]}


@pytest.mark.parametrize("status", [DOWNLOADED, SKIPPED])
async def test_sync_leaves_a_finished_episodes_metadata(
    talk: Talk, status: DownloadStatus
) -> None:
    """A listing does not rename an episode that is in the feed, or was removed from it."""
    await talk.store("ep", status)
    talk.source.listed = [episode("ep", QUEUED, title="Renamed")]

    await talk.sync()

    assert (await talk.stored("ep")).title == "Episode ep"


async def test_sync_renames_an_episode_still_announced(talk: Talk) -> None:
    """An announced episode takes the source's new title and goes on waiting."""
    await talk.store("ep", UPCOMING, published=NOW + timedelta(days=1))
    talk.source.listed = [
        episode("ep", UPCOMING, title="Renamed", published=NOW + timedelta(days=1))
    ]

    result = await talk.sync()

    stored = await talk.stored("ep")
    assert (stored.title, stored.status, result.queued) == ("Renamed", UPCOMING, 0)


async def test_sync_leaves_an_episode_removed_after_it_was_read(talk: Talk) -> None:
    """An admin's removal between the sync's read and its write stands, and the sync goes on."""

    class RemovedOnceRead(DownloadDatabase):
        async def get_download_by_id(self, feed_id: str, download_id: str) -> Download:
            read = await super().get_download_by_id(feed_id, download_id)
            await self.skip_download(feed_id, download_id, "removed")
            return read

    await talk.store("ep", ERROR)
    talk.source.listed = [episode("ep", QUEUED), episode("next", QUEUED)]
    talk.enqueuer = talk.enqueuer_over(RemovedOnceRead(talk.core))

    result = await talk.sync()

    assert result.queued == 1
    assert (await talk.stored("ep")).status == SKIPPED
    assert (await talk.stored("next")).status == QUEUED


async def test_sync_leaves_the_cursor_a_day_back(talk: Talk) -> None:
    """An episode dated before midnight and listed after it is not older than the cursor."""
    started = datetime.now(UTC)

    sync_time = (await talk.sync(NOW - timedelta(days=30))).sync_time

    assert talk.source.listed_at is not None
    day = timedelta(days=1)
    assert started - day <= sync_time <= talk.source.listed_at - day


@pytest.mark.parametrize("failing", [set[str](), {"ep"}])
async def test_sync_never_moves_the_cursor_back(talk: Talk, failing: set[str]) -> None:
    """A sync takes nothing older than the one before it, nor than the feed's since."""
    talk.source.failing = failing
    hour_ago = NOW - timedelta(hours=1)

    assert (await talk.sync(hour_ago)).sync_time == hour_ago
    assert (await talk.sync(CURSOR, since=hour_ago)).sync_time == hour_ago


async def test_sync_does_not_move_the_cursor_for_a_day_after_an_entry_fails(
    talk: Talk,
) -> None:
    """However old the entry, the next sync lists it; one that keeps failing is listed while it is a week old."""
    cursor = NOW - timedelta(days=30)
    week = timedelta(days=7)
    talk.source.failing = {"ep"}

    first = await talk.sync(cursor)
    await talk.age_history(timedelta(hours=23))
    second = await talk.sync(cursor)
    await talk.age_history(timedelta(hours=25))
    started = datetime.now(UTC)
    third = await talk.sync(cursor)

    assert (first.sync_time, second.sync_time) == (cursor, cursor)
    assert talk.source.listed_at is not None
    assert started - week <= third.sync_time <= talk.source.listed_at - week


async def test_sync_takes_what_a_truncated_listing_showed_and_lists_it_again(
    talk: Talk,
) -> None:
    """Older episodes were never listed, so the cursor stays."""
    cursor = NOW - timedelta(days=30)
    talk.source.listed = [episode("ep", QUEUED)]
    talk.source.truncated = True

    result = await talk.sync(cursor)

    assert (result.queued, result.sync_time) == (1, cursor)


async def test_sync_does_not_wait_for_a_failing_entry_the_feed_has(talk: Talk) -> None:
    """It is not missing, so the cursor moves on."""
    await talk.store("ep", DOWNLOADED)
    talk.source.failing = {"ep"}

    sync_time = (await talk.sync(NOW - timedelta(days=30))).sync_time

    assert sync_time > NOW - timedelta(days=2)


async def test_sync_fails_when_it_cannot_tell_whether_it_has_an_episode(
    talk: Talk,
) -> None:
    """The cursor does not move past an episode that may be new."""

    class Unreadable(DownloadDatabase):
        async def get_download_by_id(self, feed_id: str, download_id: str) -> Download:
            raise DatabaseOperationError("disk I/O error")

    talk.source.listed = [episode("ep", QUEUED)]
    talk.enqueuer = talk.enqueuer_over(Unreadable(talk.core))

    with pytest.raises(EnqueueError) as raised:
        await talk.sync()

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")


@pytest.mark.parametrize(
    "failure",
    [YtdlpApiError("HTTP 429"), YtdlpFieldMissingError("upload_date")],
    ids=["blocked", "unreadable"],
)
async def test_sync_fails_when_the_feed_cannot_be_listed(
    talk: Talk, failure: SourceError
) -> None:
    """No result comes back, so nothing moves the cursor past what was not listed."""
    talk.source.failure = failure

    with pytest.raises(EnqueueError) as raised:
        await talk.sync()

    assert (raised.value.feed_id, raised.value.feed_url) == (FEED_ID, CONFIG.url)


# --- Syncing: announced episodes the feed does not list ---


async def test_sync_queues_an_announced_episode_once_it_can_be_downloaded(
    talk: Talk,
) -> None:
    """Each episode whose time has come is looked up at its own URL; one still to come, or of another feed, is not."""
    await FeedDatabase(talk.core).upsert_feed(
        Feed(
            id="other",
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/other",
            last_successful_sync=CURSOR,
        )
    )
    await seed_download(talk.downloads, make_episode("other", "others", UPCOMING))
    await talk.store("aired", UPCOMING)
    await talk.store("late", UPCOMING)
    await talk.store("tomorrow", UPCOMING, published=NOW + timedelta(days=1))
    talk.source.pages = {
        "aired": episode("aired", QUEUED),
        "late": episode("late", UPCOMING),
    }
    talk.source.listed = [episode("video", QUEUED), episode("video2", QUEUED)]

    result = await talk.sync()

    assert (result.seen, result.queued) == (2, 3)
    assert sorted(talk.source.fetched) == ["aired", "late"]
    assert (await talk.stored("aired")).status == QUEUED
    assert (await talk.stored("late")).status == UPCOMING
    assert await talk.history("aired") == [
        "Queued: it was announced and can now be downloaded."
    ]


@pytest.mark.parametrize(
    ("page", "output"),
    [
        (YtdlpApiError("HTTP 500", logs="ERROR: HTTP 500"), "ERROR: HTTP 500"),
        (YtdlpFieldMissingError("ext"), None),
        (None, None),
    ],
    ids=["failed", "unreadable", "gone"],
)
async def test_an_announced_episode_that_cannot_be_looked_up_costs_an_attempt(
    talk: Talk, page: SourceError | None, output: str | None
) -> None:
    """One bad episode loses an attempt, gives up at max_errors, and does not stop the others."""
    await talk.store("first", UPCOMING, retries=1)
    await talk.store("last", UPCOMING, retries=2)
    await talk.store("aired", UPCOMING)
    talk.source.pages = {"aired": episode("aired", QUEUED)}
    if page is not None:
        talk.source.pages |= {"first": page, "last": page}

    result = await talk.sync()

    assert result.queued == 1
    first, last = await talk.stored("first"), await talk.stored("last")
    assert (first.status, first.retries) == (UPCOMING, 2)
    assert (last.status, last.retries) == (ERROR, 3)
    assert first.last_error
    [failed] = await talk.events("first")
    assert (failed.type.value, failed.detail["output"]) == ("failed", output)


@pytest.mark.parametrize("available", [True, False])
async def test_an_announced_episode_removed_while_looked_up_stays_removed(
    talk: Talk, available: bool
) -> None:
    """Neither the video nor the failure brings back an episode an admin removed."""
    await talk.store("ep", UPCOMING)
    talk.source.meanwhile = lambda: talk.skip("ep")
    if available:
        talk.source.pages = {"ep": episode("ep", QUEUED)}

    result = await talk.sync()

    stored = await talk.stored("ep")
    assert (stored.status, stored.retries, result.queued) == (SKIPPED, 0, 0)


# --- Syncing: feeds with nothing to list, and a database that fails ---


async def test_sync_of_a_manual_feed_asks_the_source_nothing(talk: Talk) -> None:
    """A feed filled by hand has no listing, and its cursor moves to now."""
    talk.source.listed = [episode("video", QUEUED)]
    manual = FeedConfig.model_validate(
        {"schedule": "manual", "metadata": {"title": "By hand"}}
    )
    started = datetime.now(UTC)

    result = await talk.enqueuer.enqueue_new_downloads(FEED_ID, manual, CURSOR, RUN_ID)

    assert (result.seen, result.queued, talk.source.listed_at) == (0, 0, None)
    assert started <= result.sync_time <= datetime.now(UTC)


async def test_sync_of_a_feed_not_in_the_database_fails(talk: Talk) -> None:
    """The error names the feed."""
    with pytest.raises(EnqueueError) as raised:
        await talk.enqueuer.enqueue_new_downloads("other", CONFIG, CURSOR, RUN_ID)

    assert (raised.value.feed_id, raised.value.feed_url) == ("other", CONFIG.url)


@pytest.mark.parametrize(
    ("table", "stored", "rejected"),
    [
        ("feed", None, []),
        ("event", None, ["short"]),
        ("download", None, []),
        ("event", UPCOMING, []),
    ],
    ids=["feed", "sightings", "announced", "queueing"],
)
async def test_sync_fails_when_the_database_does(
    talk: Talk,
    table: str,
    stored: DownloadStatus | None,
    rejected: list[str],
) -> None:
    """A database failure fails the sync with the error the run records."""
    if stored is not None:
        await talk.store("ep", stored)
        talk.source.pages = {"ep": episode("ep", QUEUED)}
    talk.source.rejected = rejected
    await lose_table(talk.core, table)

    with pytest.raises(EnqueueError) as raised:
        await talk.sync()

    assert raised.value.feed_id == FEED_ID


@pytest.mark.parametrize("stored", [None, ERROR], ids=["new", "known"])
async def test_sync_fails_when_a_listed_episode_cannot_be_stored(
    talk: Talk, stored: DownloadStatus | None
) -> None:
    """The error names the episode, and the sync does not report the entry as taken."""

    class LostOnceRead(DownloadDatabase):
        async def get_download_by_id(self, feed_id: str, download_id: str) -> Download:
            try:
                return await super().get_download_by_id(feed_id, download_id)
            finally:
                await lose_table(talk.core, "event")

    if stored is not None:
        await talk.store("ep", stored)
    talk.source.listed = [episode("ep", QUEUED)]
    talk.enqueuer = talk.enqueuer_over(LostOnceRead(talk.core))

    with pytest.raises(EnqueueError) as raised:
        await talk.sync()

    assert raised.value.download_id == "ep"


# --- Refreshing one episode ---


async def test_refresh_stores_what_the_source_gives_now(talk: Talk) -> None:
    """The new title is stored and recorded; the episode's status and media stay as they are."""
    before = await talk.store("ep", DOWNLOADED)
    talk.source.pages = {"ep": episode("ep", QUEUED, title="Renamed", duration=900)}

    returned, changed, thumbnail_changed, transcript_changed = await talk.refresh(
        before
    )

    stored = await talk.stored("ep")
    assert (stored.title, stored.status, stored.duration) == (
        "Renamed",
        DOWNLOADED,
        600,
    )
    assert returned.title == "Renamed"
    assert (changed, thumbnail_changed, transcript_changed) == (
        ["title"],
        False,
        False,
    )
    assert await talk.history("ep") == ["Metadata re-fetched; changed: title."]


async def test_refresh_is_recorded_when_nothing_changed(talk: Talk) -> None:
    """The history shows the metadata was fetched again."""
    before = await talk.store("ep", DOWNLOADED)
    talk.source.pages = {"ep": episode("ep", QUEUED)}

    _, changed, _, _ = await talk.refresh(before)

    assert changed == []
    assert await talk.history("ep") == ["Metadata re-fetched; nothing changed."]


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"remote_thumbnail_url": "https://example.com/new.jpg"}, (True, False)),
        ({"transcript_ext": "srt"}, (False, True)),
        ({"transcript_lang": "de"}, (False, True)),
        ({"transcript_source": TranscriptSource.AUTO}, (False, True)),
    ],
    ids=["thumbnail", "ext", "lang", "source"],
)
async def test_refresh_tells_which_files_are_out_of_date(
    talk: Talk, change: dict[str, object], expected: tuple[bool, bool]
) -> None:
    """The caller learns whether to fetch the thumbnail or the transcript again."""
    files: dict[str, object] = {
        "remote_thumbnail_url": "https://example.com/old.jpg",
        "transcript_ext": "vtt",
        "transcript_lang": "en",
        "transcript_source": TranscriptSource.CREATOR,
    }
    before = await talk.store("ep", DOWNLOADED, **files)
    talk.source.pages = {"ep": episode("ep", QUEUED, **(files | change))}

    _, _, thumbnail_changed, transcript_changed = await talk.refresh(before)

    assert (thumbnail_changed, transcript_changed) == expected


async def test_refresh_queues_chapters_again_when_the_creator_lists_new_ones(
    talk: Talk,
) -> None:
    """A new chapter list in the description is reported with the fields that changed."""
    asked_before = NOW - timedelta(hours=1)
    before = await talk.store("ep", DOWNLOADED, chapters_queued_at=asked_before)
    talk.source.pages = {
        "ep": episode("ep", QUEUED, description="0:00 Intro\n1:00 News\n5:00 Sport")
    }

    _, changed, _, _ = await talk.refresh(before)

    assert changed == ["description", "chapters"]
    asked = (await talk.stored("ep")).chapters_queued_at
    assert asked is not None
    assert asked > asked_before


@pytest.mark.parametrize(
    "page", [YtdlpApiError("HTTP 500"), None], ids=["failed", "gone"]
)
async def test_refresh_fails_when_the_source_does_not_have_the_episode(
    talk: Talk, page: SourceError | None
) -> None:
    """The error names the episode, and nothing is recorded."""
    before = await talk.store("ep", DOWNLOADED)
    if page is not None:
        talk.source.pages = {"ep": page}

    with pytest.raises(EnqueueError) as raised:
        await talk.refresh(before)

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")
    assert await talk.history("ep") == []


@pytest.mark.parametrize("fault", ["purged", "database"])
async def test_refresh_fails_when_it_cannot_be_stored(talk: Talk, fault: str) -> None:
    """The error names the episode, whether its row is gone or the database failed."""
    before = await talk.store("ep", DOWNLOADED)
    talk.source.pages = {"ep": episode("ep", QUEUED)}
    talk.source.meanwhile = lambda: (
        FeedDatabase(talk.core).purge_feed(FEED_ID, 0, RUN_ID)
        if fault == "purged"
        else lose_table(talk.core, "event")
    )

    with pytest.raises(EnqueueError) as raised:
        await talk.refresh(before)

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")


async def test_refresh_leaves_an_episode_removed_while_it_was_fetched(
    talk: Talk,
) -> None:
    """The caller learns the status changed, and the new title is not stored."""
    before = await talk.store("ep", DOWNLOADED)
    talk.source.pages = {"ep": episode("ep", QUEUED, title="Renamed")}
    talk.source.meanwhile = lambda: talk.skip("ep")

    with pytest.raises(DownloadStatusChangedError):
        await talk.refresh(before)

    stored = await talk.stored("ep")
    assert (stored.status, stored.title) == (SKIPPED, "Episode ep")
