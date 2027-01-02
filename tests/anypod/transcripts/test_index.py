# pyright: reportPrivateUsage=false

"""Tests for the transcript search index over transcripts that name their speakers."""

import asyncio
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
from anypod.db.types import (
    AS_TRANSCRIBED,
    Download,
    DownloadStatus,
    Feed,
    Layers,
    SourceType,
)
from anypod.path_manager import PathManager
from anypod.transcripts import (
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    parse_query,
)
from anypod.transcripts.layers import SpokenWord
from anypod.transcripts.store import HeardTranscript

FEED = "talk"


type _Said = list[tuple[float, str, str]]
"""An anypod transcript as each sentence's start, speaker and text."""


class _Transcribed(TranscriptStore):
    """A second producer behind the seam: transcripts held in memory, with speakers.

    Each transcript's version is its object's identity, so replacing one
    changes it. A load sets ``loading``, then waits for ``loads`` to be set,
    so a test can hold a sync in the middle and know it is there.
    """

    def __init__(self, paths: PathManager, transcripts: dict[str, _Said]) -> None:
        super().__init__(paths, Mock(spec=LayerDatabase))
        self.transcripts = transcripts
        self.loading = asyncio.Event()
        self.loads = asyncio.Event()
        self.loads.set()
        self.syncs = 0

    async def load_heard(self, download: Download) -> HeardTranscript:
        self.loading.set()
        await self.loads.wait()
        said = self.transcripts[download.id]
        return _heard(said, str(id(said)))

    async def heard_versions(
        self, downloads: list[Download]
    ) -> dict[tuple[str, str], str]:
        self.syncs += 1
        return {(d.feed_id, d.id): str(id(self.transcripts[d.id])) for d in downloads}


def _heard(said: _Said, version: str) -> HeardTranscript:
    """Build what the index reads, its words a tenth of a second apart and its labels their speakers' names."""
    words: list[SpokenWord] = []
    for start, speaker, text in said:
        for i, word in enumerate(text.split()):
            at = start + i / 10
            place = (len(words), len(words))
            words.append(SpokenWord(at, at + 0.1, word, speaker, False, place))
    speakers = {speaker: speaker for _, speaker, _ in said}
    return HeardTranscript(TranscriptKind.ANYPOD, version, words, speakers, ())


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


def _transcript(*sentences: tuple[float, str, str]) -> _Said:
    """Build an anypod transcript from each sentence's start, speaker and text."""
    return list(sentences)


def _as_transcribed(keys: list[tuple[str, str]]) -> dict[tuple[str, str], Layers]:
    """Episodes without corrections."""
    return dict.fromkeys(keys, AS_TRANSCRIBED)


def _index(
    tmp_path: Path, store: TranscriptStore, download_db: DownloadDatabase
) -> TranscriptIndex:
    """An index whose episodes have no spellings and no names."""
    layer_db = Mock(spec=LayerDatabase)
    layer_db.spellings_with.return_value = []
    layer_db.voice_names.return_value = {}
    layer_db.layers.side_effect = _as_transcribed
    return TranscriptIndex(tmp_path / "index.db", store, download_db, layer_db)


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
    return _index(tmp_path, store, download_db)


async def _search(
    index: TranscriptIndex, query: str, speaker: str | None
) -> tuple[dict[str, list[tuple[str | None, str]]], int]:
    """Search every episode and return each match's ID and its passages."""
    result = await index.search(parse_query(query), None, speaker, None, None, 10)
    return {
        match.download.id: [(p.speaker, p.text) for p in match.passages]
        for match in result.episodes
    }, result.total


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


@pytest.mark.parametrize(
    "said,query",
    [
        ("Это мой последний выпуск", "последний"),
        ("ёлка и ещё одна", "ещё"),
        ("Це моя країна", "країна"),
        ("오늘은 한국어로 말합니다", "한국어로"),
        ("Αυτή είναι η Ελλάδα", "Ελλάδα"),
        ("यह हिन्दी है", "हिन्दी"),
        ("The café is open", "cafe"),
    ],
)
async def test_a_word_is_found_in_any_script(
    tmp_path: Path, download_db: DownloadDatabase, said: str, query: str
) -> None:
    """The index splits text as a search does, whatever letters it holds."""
    paths = PathManager(tmp_path / "data", "http://anypod.test")
    other = _transcript((0, "Alice", "Nothing else."))
    store = _Transcribed(
        paths,
        {"split": other, "alice": _transcript((0, "Alice", said)), "bob": other},
    )
    index = _index(tmp_path, store, download_db)

    found, total = await _search(index, query, None)

    assert (found, total) == ({"alice": [("Alice", said)]}, 1)


async def test_indexing_an_episode_already_indexed_replaces_it(
    index: TranscriptIndex,
) -> None:
    """A sync cancelled mid-write leaves the next one to index the episode again.

    The cancelled sync's worker thread commits the episode after the next
    sync read the index, so that sync writes the episode a second time; it
    must replace what is there, not fail or add to it.
    """
    await index.sync(None)

    index._add(
        (FEED, "alice"),
        _heard(_transcript((0, "Alice", "The cheese quota.")), "v2"),
    )
    dairy, dairy_total = await _search(index, "dairy quota", "alice")
    cheese, cheese_total = await _search(index, "cheese quota", "alice")

    assert (dairy, dairy_total) == ({}, 0)
    assert (list(cheese), cheese_total) == (["alice"], 1)


async def test_the_first_search_waits_for_the_first_sync(
    index: TranscriptIndex,
) -> None:
    """A search asked while the start's sync holds its first load answers from all of it."""
    store = index._store
    assert isinstance(store, _Transcribed)
    store.loads.clear()
    index.request_sync(None)
    await store.loading.wait()

    search = asyncio.create_task(_search(index, "dairy quota", None))
    store.loads.set()
    found, total = await search

    assert (set(found), total) == ({"split", "alice", "bob"}, 3)
    assert store.syncs == 1


async def test_a_later_search_answers_from_the_index_while_a_sync_runs(
    index: TranscriptIndex,
) -> None:
    """During a sync an episode being read again is found as it was, at once; after it, as it is."""
    await index.sync(None)
    store = index._store
    assert isinstance(store, _Transcribed)
    store.loading.clear()
    store.loads.clear()
    store.transcripts["alice"] = _transcript((0, "Alice", "The cheese quota."))
    index.request_sync(None)
    await store.loading.wait()

    async with asyncio.timeout(1):
        during, _ = await _search(index, "dairy quota", "alice")
    store.loads.set()
    assert index._worker is not None
    await index._worker
    after, _ = await _search(index, "cheese quota", "alice")

    assert list(during) == ["alice"]
    assert list(after) == ["alice"]


async def test_requests_during_a_sync_make_one_more_sync_that_reads_what_they_changed(
    index: TranscriptIndex,
) -> None:
    """A change asked for while a sync runs is indexed by one sync after it, however often it is asked."""
    store = index._store
    assert isinstance(store, _Transcribed)
    store.loads.clear()
    index.request_sync(None)
    await store.loading.wait()

    store.transcripts["bob"] = _transcript((0, "Bob", "The butter quota."))
    index.request_sync(None)
    index.request_sync(None)
    store.loads.set()
    assert index._worker is not None
    await index._worker
    found, _ = await _search(index, "butter", None)

    assert list(found) == ["bob"]
    assert store.syncs == 2
