# pyright: reportPrivateUsage=false

"""Tests for the transcript search index over transcripts that name their speakers."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.downloads import seed_download
import pytest
import pytest_asyncio

from anypod.db import DownloadDatabase, FeedDatabase, LayerDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Download, DownloadStatus, Feed, SourceType
from anypod.path_manager import PathManager
from anypod.transcripts import (
    Sentence,
    Transcript,
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    parse_query,
)

FEED = "talk"


class _Transcribed(TranscriptStore):
    """A second producer behind the seam: transcripts held in memory, with speakers."""

    def __init__(self, paths: PathManager, transcripts: dict[str, Transcript]) -> None:
        super().__init__(paths, Mock(spec=LayerDatabase))
        self.transcripts = transcripts

    async def load_with_fingerprint(self, download: Download) -> tuple[Transcript, str]:
        return self.transcripts[download.id], "v1"

    async def fingerprints(
        self, downloads: list[Download]
    ) -> dict[tuple[str, str], str]:
        return {(d.feed_id, d.id): "v1" for d in downloads}


@pytest_asyncio.fixture
async def download_db(tmp_path: Path) -> AsyncGenerator[DownloadDatabase]:
    """A migrated database with one feed and three episodes that have transcripts."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/talk",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
        )
    )
    download_db = DownloadDatabase(core)
    for i, download_id in enumerate(["split", "alice", "bob"]):
        download = make_download(
            download_id,
            DownloadStatus.DOWNLOADED,
            download_id,
            datetime(2026, 11, 1 + i, tzinfo=UTC),
            FEED,
        )
        await seed_download(
            download_db,
            download.model_copy(
                update={"transcript_lang": "en", "transcript_ext": "vtt"}
            ),
        )
    yield download_db
    await core.close()


def _transcript(*sentences: tuple[float, str, str]) -> Transcript:
    """Build an anypod transcript from each sentence's start, speaker and text."""
    return Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=tuple(
            Sentence(start, start + 4, speaker, text, None)
            for start, speaker, text in sentences
        ),
    )


@pytest.fixture
def index(tmp_path: Path, download_db: DownloadDatabase) -> TranscriptIndex:
    """An index over three episodes where Alice and Bob talk about dairy quotas.

    In ``split`` Alice says dairy and Bob says quota; in ``alice`` Alice says
    both; in ``bob`` Bob says both while Alice says something else.
    """
    paths = PathManager(tmp_path / "data", "http://anypod.test")
    store = _Transcribed(
        paths,
        {
            "split": _transcript(
                (0, "Alice", "Let us talk about dairy."),
                (5, "Bob", "The quota is the problem."),
            ),
            "alice": _transcript(
                (0, "Alice", "The dairy quota is the problem."),
                (5, "Bob", "I agree."),
            ),
            "bob": _transcript(
                (0, "Alice", "What went wrong?"),
                (5, "Bob", "The dairy quota did."),
            ),
        },
    )
    return TranscriptIndex(tmp_path / "index.db", store, download_db)


async def _search(
    index: TranscriptIndex, query: str, speaker: str | None
) -> tuple[dict[str, list[tuple[str | None, str]]], int]:
    """Search every episode and return each match's ID and its passages."""
    result = await index.search(parse_query(query), None, speaker, None, None, 10)
    return {
        match.download.id: [(p.speaker, p.text) for p in match.passages]
        for match in result.episodes
    }, result.total


@pytest.mark.asyncio
async def test_a_speaker_matches_only_where_they_say_every_word(
    index: TranscriptIndex,
) -> None:
    """Words split between two speakers match the episode, but neither speaker."""
    everyone, everyone_total = await _search(index, "dairy quota", None)
    alice, alice_total = await _search(index, "dairy quota", "ALI")
    bob, bob_total = await _search(index, "dairy quota", "bob")

    assert (set(everyone), everyone_total) == ({"split", "alice", "bob"}, 3)
    assert (alice, alice_total) == (
        {"alice": [("Alice", "The dairy quota is the problem.")]},
        1,
    )
    assert bob_total == 1
    assert list(bob) == ["bob"]
    assert {speaker for speaker, _ in bob["bob"]} == {"Bob"}


@pytest.mark.asyncio
async def test_indexing_an_episode_already_indexed_replaces_it(
    index: TranscriptIndex,
) -> None:
    """A search cancelled mid-write leaves the next one to index the episode again.

    The cancelled search's worker thread commits the episode after the next
    search read the index, so that search writes the same episode a second
    time; it must replace it, not fail.
    """
    await index.sync()
    store = index._store
    assert isinstance(store, _Transcribed)

    index._add((FEED, "alice"), "v1", store.transcripts["alice"])
    found, total = await _search(index, "dairy quota", "alice")

    assert (list(found), total) == (["alice"], 1)
