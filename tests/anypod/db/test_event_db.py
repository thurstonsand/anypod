"""Tests for EventDatabase: what a sync records, and reading history back."""

from collections.abc import AsyncGenerator, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from helpers.alembic import run_migrations
from helpers.downloads import seed_download
from helpers.snapshot_sources import (
    SNAPSHOT_DIR,
    serve_snapshots,
    snapshot_ytdlp_wrapper,
)
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase
from anypod.db.events import new_event
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    Event,
    EventType,
    Feed,
    QueueCause,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
)
from anypod.path_manager import PathManager
from anypod.sources import SourceFetch

FEED_ID = "the-vergecast"

_FILTER = Rejection(RejectionRule.FILTER, {})
_BEFORE_CURSOR = Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-23"})


@pytest_asyncio.fixture
async def db_core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a migrated database with one feed."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://youtube.com/playlist?list=PL1",
            last_successful_sync=datetime(2026, 11, 23, tzinfo=UTC),
        )
    )
    yield core
    await core.close()


@pytest_asyncio.fixture
async def event_db(db_core: SqlalchemyCore) -> EventDatabase:
    """Provides an EventDatabase over the test database."""
    return EventDatabase(db_core)


def _sighting(download_id: str, rejection: Rejection | None) -> Sighting:
    return Sighting(
        download_id=download_id,
        title=f"Episode {download_id}",
        source_url=f"https://www.youtube.com/watch?v={download_id}",
        upload_date=date(2026, 11, 20),
        rejection=rejection,
    )


def _download(download_id: str, status: DownloadStatus) -> Download:
    return Download(
        feed_id=FEED_ID,
        id=download_id,
        source_url=f"https://www.youtube.com/watch?v={download_id}",
        title=f"Episode {download_id}",
        published=datetime(2026, 11, 20, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        duration=60,
        filesize=0,
        status=status,
    )


async def _list(
    event_db: EventDatabase,
    *,
    download_id: str | None = None,
    run_id: str | None = None,
    query: str | None = None,
    types: Sequence[EventType] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = 200,
) -> tuple[list[Event], int]:
    return await event_db.list_events(
        feed_id=FEED_ID,
        download_id=download_id,
        run_id=run_id,
        query=query,
        types=types,
        since=since,
        until=until,
        limit=limit,
    )


async def _oldest_first(event_db: EventDatabase) -> list[Event]:
    events, _ = await _list(event_db)
    return list(reversed(events))


# --- record_sightings ---


async def test_record_sightings_writes_seen_once_and_a_rejection_once_per_rule(
    event_db: EventDatabase,
) -> None:
    """Re-seeing an entry adds nothing until the rule that rejects it changes."""
    await event_db.record_sightings(FEED_ID, "run_1", [_sighting("a", _FILTER)])
    await event_db.record_sightings(FEED_ID, "run_2", [_sighting("a", _FILTER)])
    await event_db.record_sightings(FEED_ID, "run_3", [_sighting("a", _BEFORE_CURSOR)])

    assert [
        (e.type, e.run_id, e.detail.get("rule")) for e in await _oldest_first(event_db)
    ] == [
        (EventType.SEEN, "run_1", None),
        (EventType.REJECTED, "run_1", "filter"),
        (EventType.REJECTED, "run_3", "before_cursor"),
    ]


async def test_record_sightings_tells_when_the_newest_temporary_failure_began(
    db_core: SqlalchemyCore, event_db: EventDatabase
) -> None:
    """A private video that now gives a server error starts failing anew; an entry the feed has does not count."""
    private = Rejection(RejectionRule.UNAVAILABLE, {"error": "Private video"})
    down = Rejection(RejectionRule.UNAVAILABLE, {"error": "503", "temporary": True})
    await seed_download(
        DownloadDatabase(db_core), _download("had", DownloadStatus.DOWNLOADED)
    )
    old = _sighting("old", private)

    before = await event_db.record_sightings(
        FEED_ID, "run_1", [old, _sighting("had", down)]
    )
    began = await event_db.record_sightings(FEED_ID, "run_2", [_sighting("old", down)])
    still = await event_db.record_sightings(FEED_ID, "run_3", [_sighting("old", down)])

    [first, second] = (
        await _list(event_db, download_id="old", types=[EventType.REJECTED])
    )[0][::-1]
    assert (first.run_id, second.run_id) == ("run_1", "run_2")
    assert (before, began, still) == (None, second.at, second.at)


async def test_record_sightings_rejects_again_after_the_entry_was_queued(
    event_db: EventDatabase, db_core: SqlalchemyCore
) -> None:
    """A rejection after a queue is news even when the last rejection had the same rule."""
    await event_db.record_sightings(FEED_ID, "run_1", [_sighting("a", _FILTER)])
    await DownloadDatabase(db_core).insert_download_if_absent(
        _download("a", DownloadStatus.QUEUED), QueueCause.IMPORT, "run_2"
    )

    await event_db.record_sightings(FEED_ID, "run_3", [_sighting("a", _FILTER)])

    assert [(e.type, e.run_id) for e in await _oldest_first(event_db)] == [
        (EventType.SEEN, "run_1"),
        (EventType.REJECTED, "run_1"),
        (EventType.QUEUED, "run_2"),
        (EventType.REJECTED, "run_3"),
    ]


async def test_record_sightings_of_a_stored_download_skips_seen_and_the_cursor_break(
    event_db: EventDatabase, db_core: SqlalchemyCore
) -> None:
    """An episode the feed already has is not new, and breaking the listing on it is not news."""
    await seed_download(
        DownloadDatabase(db_core), _download("old", DownloadStatus.DOWNLOADED)
    )

    await event_db.record_sightings(
        FEED_ID,
        "run_1",
        [_sighting("new", None), _sighting("old", _BEFORE_CURSOR)],
    )

    assert [(e.type, e.download_id) for e in await _oldest_first(event_db)] == [
        (EventType.SEEN, "new"),
    ]


async def test_record_sightings_of_a_cursor_break_on_a_posts_attachment_names_its_download(
    event_db: EventDatabase,
    db_core: SqlalchemyCore,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A Patreon listing that breaks on an attachment the feed did not keep breaks on the post the feed has."""
    serve_snapshots(monkeypatch, SNAPSHOT_DIR)
    wrapper = snapshot_ytdlp_wrapper(
        PathManager(tmp_path / "data", "http://anypod.test")
    )
    url = "https://www.patreon.com/anypod-snapshot/patreon_newest"
    config = FeedConfig.model_validate(
        {
            "url": url,
            "schedule": "0 * * * *",
            "yt_args": "--match-filters \"vcodec & vcodec != 'none'\"",
        }
    )

    async def sync(cursor: datetime | None) -> SourceFetch:
        return await wrapper.fetch_source(
            FEED_ID,
            SourceType.PLAYLIST,
            url,
            None,
            config.yt_args,
            cursor,
            None,
            None,
            None,
            None,
            None,
        )

    for download in (await sync(None)).downloads:
        await seed_download(DownloadDatabase(db_core), download)

    synced = await sync(datetime(2026, 11, 28, tzinfo=UTC))
    await event_db.record_sightings(FEED_ID, "run_1", synced.sightings)
    rewound = await sync(datetime(2026, 11, 26, tzinfo=UTC))

    assert [(s.download_id, s.rejection) for s in synced.sightings] == [
        (
            "176337435-1",
            Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": "2026-11-28"}),
        )
    ]
    assert await _oldest_first(event_db) == []
    assert [d.id for d in rewound.downloads if d.id.startswith("176337435")] == [
        "176337435"
    ]


async def test_record_sightings_of_a_listing_past_sqlites_variable_limit(
    event_db: EventDatabase, db_core: SqlalchemyCore
) -> None:
    """A first sync of a huge source records it, and knows a download stored anywhere in it."""
    await seed_download(
        DownloadDatabase(db_core), _download("stored", DownloadStatus.DOWNLOADED)
    )
    sightings = [_sighting(f"e{i}", None) for i in range(33_000)]
    sightings.append(_sighting("stored", None))

    await event_db.record_sightings(FEED_ID, "run_1", sightings)
    await event_db.record_sightings(FEED_ID, "run_2", sightings)

    newest, total = await _list(event_db, limit=1)
    stored, _ = await _list(event_db, download_id="stored")
    assert total == 33_000
    assert {e.run_id for e in newest} == {"run_1"}
    assert stored == []


# --- list_events ---


async def test_list_events_filters_newest_first_and_counts_what_it_cut(
    event_db: EventDatabase,
) -> None:
    """Every filter narrows the match, and the total counts matches beyond the limit."""
    await event_db.record_sightings(
        FEED_ID,
        "run_1",
        [_sighting("aOHO7o9ZjlM", _FILTER), _sighting("QqtW2q9ftu0", None)],
    )
    await event_db.append(
        new_event(
            EventType.REQUEST_REJECTED,
            FEED_ID,
            "Refused add_download: yt-dlp could not read it.",
            source_url="https://example.com/QqtW2q9ftu0-mirror",
            detail={"operation": "add_download", "error": "yt-dlp could not read it."},
        )
    )

    by_url, by_url_total = await _list(event_db, query="qqtw2q9ftu0")
    seen_only, _ = await _list(event_db, types=[EventType.SEEN])
    of_run, _ = await _list(event_db, run_id="run_1", limit=1)
    _, of_run_total = await _list(event_db, run_id="run_1", limit=1)

    assert [(e.type, e.download_id) for e in by_url] == [
        (EventType.REQUEST_REJECTED, None),
        (EventType.SEEN, "QqtW2q9ftu0"),
    ]
    assert by_url_total == 2
    assert [e.download_id for e in seen_only] == ["QqtW2q9ftu0", "aOHO7o9ZjlM"]
    assert [e.download_id for e in of_run] == ["QqtW2q9ftu0"]
    assert of_run_total == 3


async def test_list_events_since_and_until_are_inclusive(
    event_db: EventDatabase,
) -> None:
    """Both ends of the since-until window are inclusive."""
    await event_db.append(new_event(EventType.CURSOR_MOVED, FEED_ID, "Moved."))
    (event,), _ = await _list(event_db)

    at_both_ends, _ = await _list(event_db, since=event.at, until=event.at)
    after, _ = await _list(event_db, since=event.at + timedelta(microseconds=1))

    assert [e.id for e in at_both_ends] == [event.id]
    assert after == []


# --- events_of_runs and delete_before ---


async def test_events_of_runs_returns_each_runs_newest_events_up_to_the_limit(
    event_db: EventDatabase,
) -> None:
    """Each run gets its own newest events, and a run without events gets none."""
    await event_db.record_sightings(
        FEED_ID, "run_1", [_sighting("a", None), _sighting("b", None)]
    )
    await event_db.record_sightings(FEED_ID, "run_2", [_sighting("c", None)])

    by_run = await event_db.events_of_runs(["run_1", "run_2", "run_3"], 1)

    assert {run: [e.download_id for e in evs] for run, evs in by_run.items()} == {
        "run_1": ["b"],
        "run_2": ["c"],
        "run_3": [],
    }


async def test_events_of_runs_picks_by_time_not_insertion_order(
    event_db: EventDatabase,
) -> None:
    """A run's newest event is the latest to happen, even when it was stored first."""
    for summary, at in (
        ("Later.", datetime(2026, 11, 29, 9, 1, tzinfo=UTC)),
        ("Earlier.", datetime(2026, 11, 29, 9, 0, tzinfo=UTC)),
    ):
        await event_db.append(
            Event(
                at=at,
                type=EventType.RUN_STARTED,
                feed_id=FEED_ID,
                run_id="run_1",
                summary=summary,
            )
        )

    by_run = await event_db.events_of_runs(["run_1"], 1)

    assert [e.summary for e in by_run["run_1"]] == ["Later."]


async def test_delete_before_removes_only_older_events(
    event_db: EventDatabase,
) -> None:
    """Retention deletes events before the cutoff and keeps the rest."""
    await event_db.append(new_event(EventType.CURSOR_MOVED, FEED_ID, "First."))
    (first,), _ = await _list(event_db)
    await event_db.append(new_event(EventType.CURSOR_MOVED, FEED_ID, "Second."))

    deleted = await event_db.delete_before(first.at + timedelta(microseconds=1))

    remaining, _ = await _list(event_db)
    assert deleted == 1
    assert [e.summary for e in remaining] == ["Second."]
