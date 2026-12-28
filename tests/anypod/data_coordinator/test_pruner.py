"""Tests for the Pruner: which episodes a retention rule archives, and which files go with them."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
import os
from pathlib import Path
from unittest.mock import patch

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.database import events_of, lose_table
from helpers.downloads import seed_download
import pytest
import pytest_asyncio

from anypod.data_coordinator.pruner import Pruner
from anypod.db import DownloadDatabase, FeedDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Download, DownloadStatus, Feed, SourceType
from anypod.exceptions import PruneError
from anypod.file_manager import FileManager
from anypod.path_manager import PathManager

FEED_ID = "talk"
RUN_ID = "run-1"

DOWNLOADED, ARCHIVED, SKIPPED = (
    DownloadStatus.DOWNLOADED,
    DownloadStatus.ARCHIVED,
    DownloadStatus.SKIPPED,
)

BY_KEEP_LAST = [
    "Archived: it is older than the newest keep_last downloads; its media is deleted."
]
BY_SINCE = ["Archived: it was published before since; its media is deleted."]


class Talk:
    """A feed with files on disk, and the pruner over it."""

    def __init__(self, core: SqlalchemyCore, data_dir: Path) -> None:
        self.core = core
        self.downloads = DownloadDatabase(core)
        self.paths = PathManager(data_dir, "http://anypod.test")
        self.pruner = Pruner(self.downloads, FileManager(self.paths))

    async def store(
        self, id: str, day: int, status: DownloadStatus = DOWNLOADED
    ) -> dict[str, Path]:
        """Store an episode published on a day of November, and write its files if it has any.

        Returns:
            Each of its files, by what it holds.
        """
        download = make_download(
            id, status, id, datetime(2026, 11, day, tzinfo=UTC), FEED_ID
        )
        if status != DOWNLOADED:
            await seed_download(self.downloads, download)
            return {}
        download.thumbnail_ext = "jpg"
        download.transcript_lang, download.transcript_ext = "en", "vtt"
        await seed_download(self.downloads, download)
        files = {
            "media": await self.paths.media_file_path(FEED_ID, id, "mp4"),
            "image": await self.paths.image_path(FEED_ID, id, "jpg"),
            "captions": await self.paths.transcript_path(FEED_ID, id, "en", "vtt"),
            "transcript": self.paths.raw_transcript_path(FEED_ID, id),
        }
        for file in files.values():
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(id)
        return files

    async def prune(
        self, keep_last: int | None = None, since_day: int | None = None
    ) -> tuple[int, int]:
        """Prune the feed; returns how many episodes were archived and media files deleted."""
        since = since_day and datetime(2026, 11, since_day, tzinfo=UTC)
        return await self.pruner.prune_feed_downloads(
            FEED_ID, keep_last, since or None, RUN_ID
        )

    async def status(self, id: str) -> DownloadStatus:
        """An episode's status now."""
        return (await self.downloads.get_download_by_id(FEED_ID, id)).status

    async def history(self, id: str) -> list[str]:
        """What the run recorded about an episode."""
        return [e.summary for e in await events_of(self.core, FEED_ID, id, RUN_ID)]


def left(files: dict[str, Path]) -> set[str]:
    """Which of an episode's files are still on disk."""
    return {name for name, file in files.items() if file.exists()}


ALL_FILES = {"media", "image", "captions", "transcript"}


@pytest_asyncio.fixture
async def talk(tmp_path: Path) -> AsyncGenerator[Talk]:
    """A feed with no episodes yet."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/talk",
            last_successful_sync=datetime(2026, 11, 1, tzinfo=UTC),
        )
    )
    yield Talk(core, tmp_path / "data")
    await core.close()


async def test_keep_last_archives_older_episodes_and_deletes_all_their_files(
    talk: Talk,
) -> None:
    """The newest episodes stay with their files; the media of the rest is counted."""
    files = {
        id: await talk.store(id, day) for id, day in [("a", 1), ("b", 2), ("c", 3)]
    }

    assert await talk.prune(keep_last=1) == (2, 2)

    assert [await talk.status(id) for id in "abc"] == [ARCHIVED, ARCHIVED, DOWNLOADED]
    assert [left(files[id]) for id in "abc"] == [set(), set(), ALL_FILES]
    assert await talk.history("a") == BY_KEEP_LAST
    assert await talk.history("c") == []


async def test_since_names_the_reason_when_both_rules_archive_an_episode(
    talk: Talk,
) -> None:
    """Each episode either rule selects is archived once; ``since`` would hold whatever keep_last became."""
    for id, day in [("a", 1), ("b", 2), ("c", 3)]:
        await talk.store(id, day)

    assert await talk.prune(keep_last=1, since_day=2) == (2, 2)

    assert await talk.history("a") == BY_SINCE
    assert await talk.history("b") == BY_KEEP_LAST
    assert await talk.status("c") == DOWNLOADED


async def test_since_alone_archives_what_was_published_before_it(talk: Talk) -> None:
    """Episodes from the day itself stay."""
    await talk.store("a", 1)
    await talk.store("b", 2)

    assert await talk.prune(since_day=2) == (1, 1)

    assert [await talk.status(id) for id in "ab"] == [ARCHIVED, DOWNLOADED]


async def test_a_feed_with_no_retention_rule_keeps_everything(talk: Talk) -> None:
    """Without keep_last and since nothing is archived."""
    files = await talk.store("a", 1)

    assert await talk.prune() == (0, 0)

    assert await talk.status("a") == DOWNLOADED
    assert left(files) == ALL_FILES


@pytest.mark.parametrize(
    "status", [DownloadStatus.QUEUED, DownloadStatus.UPCOMING, DownloadStatus.ERROR]
)
async def test_an_episode_never_downloaded_is_archived_without_a_file(
    talk: Talk, status: DownloadStatus
) -> None:
    """It counts as archived, and no file is counted."""
    await talk.store("a", 1, status)

    assert await talk.prune(since_day=2) == (1, 0)

    assert await talk.status("a") == ARCHIVED


@pytest.mark.parametrize("missing", sorted(ALL_FILES))
async def test_a_file_already_gone_does_not_keep_the_others(
    talk: Talk, missing: str
) -> None:
    """The episode is archived and its other files deleted; media not found is not counted."""
    files = await talk.store("a", 1)
    files[missing].unlink()

    assert await talk.prune(since_day=2) == (1, 0 if missing == "media" else 1)

    assert await talk.status("a") == ARCHIVED
    assert left(files) == set()


@pytest.mark.parametrize("stuck", sorted(ALL_FILES))
async def test_a_file_that_cannot_be_deleted_does_not_stop_the_next_episode(
    talk: Talk, stuck: str
) -> None:
    """The next episode is archived with all its files; a stuck image or transcript leaves the episode's other files deleted."""
    first = await talk.store("a", 2)
    second = await talk.store("b", 1)
    unlink = os.remove

    async def remove(path: Path) -> None:
        if path == first[stuck]:
            raise PermissionError(path)
        unlink(path)

    with patch("aiofiles.os.remove", new=remove):
        _, deleted = await talk.prune(since_day=3)

    assert [await talk.status(id) for id in "ab"] == [ARCHIVED, ARCHIVED]
    assert left(second) == set()
    if stuck == "media":
        assert deleted == 1
        assert stuck in left(first)
    else:
        assert deleted == 2
        assert left(first) == {stuck}


async def test_an_episode_removed_after_it_was_chosen_is_left_alone(
    talk: Talk,
) -> None:
    """An admin's removal between the choice and the archive stands, and pruning goes on."""

    class RemovedOnceChosen(DownloadDatabase):
        async def get_downloads_to_prune_by_since(
            self, feed_id: str, since: datetime
        ) -> list[Download]:
            chosen = await super().get_downloads_to_prune_by_since(feed_id, since)
            await self.skip_download(feed_id, "a", "removed")
            return chosen

    files = await talk.store("a", 2)
    await talk.store("b", 1)
    talk.pruner = Pruner(RemovedOnceChosen(talk.core), FileManager(talk.paths))

    assert await talk.prune(since_day=3) == (1, 1)

    assert [await talk.status(id) for id in "ab"] == [SKIPPED, ARCHIVED]
    assert left(files) == ALL_FILES


async def test_an_episode_that_cannot_be_archived_keeps_its_files(talk: Talk) -> None:
    """Files go only once the archive is stored, so a database failure loses nothing."""
    files = await talk.store("a", 1)
    await lose_table(talk.core, "event")

    assert await talk.prune(since_day=2) == (0, 0)

    assert await talk.status("a") == DOWNLOADED
    assert left(files) == ALL_FILES


@pytest.mark.parametrize(("keep_last", "since_day"), [(1, None), (None, 2)])
async def test_pruning_fails_when_the_episodes_cannot_be_read(
    talk: Talk, keep_last: int | None, since_day: int | None
) -> None:
    """The error names the feed."""
    await lose_table(talk.core, "download")

    with pytest.raises(PruneError) as raised:
        await talk.prune(keep_last, since_day)

    assert raised.value.feed_id == FEED_ID
