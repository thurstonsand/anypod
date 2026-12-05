"""Tests for the migration that added chapters: which episodes it queues, and that the queue can finish them."""

from datetime import UTC, datetime
from pathlib import Path

from helpers.admin_seed import make_download
from helpers.alembic import downgrade_migrations, run_migrations
from helpers.downloads import seed_download
import pytest

from anypod.db import DownloadDatabase, FeedDatabase, events
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import DownloadStatus, Feed, SourceType

FEED = "decoder"
BEFORE_CHAPTERS = "ad4348f73c4f"


@pytest.mark.asyncio
async def test_upgrading_queues_the_chapters_of_held_transcribed_episodes_alone(
    tmp_path: Path,
) -> None:
    """A held episode with a transcript goes on through its chapters; the rest wait to be asked, and the queue can finish it."""
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/decoder",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
            transcribe=True,
        )
    )
    download_db = DownloadDatabase(core)
    transcribed = datetime(2026, 12, 4, tzinfo=UTC)
    for download_id, values in (
        ("held", {"transcribed_at": transcribed}),
        ("waiting", {"transcription_queued_at": transcribed}),
        ("released", {"transcribed_at": transcribed, "released_at": transcribed}),
    ):
        await seed_download(
            download_db,
            make_download(
                download_id,
                DownloadStatus.DOWNLOADED,
                download_id,
                datetime(2026, 12, 1, tzinfo=UTC),
                FEED,
            ).model_copy(update=values),
        )
    await core.close()

    downgrade_migrations(db_path, BEFORE_CHAPTERS)
    run_migrations(db_path)

    core = SqlalchemyCore(db_dir=tmp_path)
    download_db = DownloadDatabase(core)
    stored = {
        d.id: d
        for d in await download_db.get_downloads_by_status(
            DownloadStatus.DOWNLOADED, FEED
        )
    }
    taken = await download_db.next_for_chapters(editor_on=False)
    assert taken is not None
    written = await download_db.write_chapters(
        taken,
        [],
        failed=False,
        event=events.chapters_written(
            taken,
            model=None,
            requests=0,
            stopped=None,
            chapters=0,
            creators=0,
            moved=0,
            added=0,
            sponsors=(),
            note=None,
        ),
    )
    after = await download_db.next_for_chapters(editor_on=False)
    await core.close()

    assert [i for i, d in stored.items() if d.chapters_queued_at is not None] == [
        "held"
    ]
    assert taken.id == "held"
    assert written
    assert after is None
