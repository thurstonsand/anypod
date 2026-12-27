"""Tests for the transcript store's two producers: the source's captions and anypod's own."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.transcripts import captions, store_captions
from helpers.voices import recognised_as
import pytest
import pytest_asyncio

from anypod.db import DownloadDatabase, FeedDatabase, LayerDatabase
from anypod.db.events import transcript_edited
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Download, DownloadStatus, Event, Feed, SourceType, Spelling
from anypod.exceptions import TranscriptReadError
from anypod.path_manager import PathManager
from anypod.transcripts import (
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    parse_query,
    transcript_kind,
)
from anypod.transcripts.raw import RawTranscript, RawTurn, RawWord
from anypod.transcripts.transcript import Word

FEED = "talk"


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with one feed."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/talk",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
            transcribe=True,
        )
    )
    yield core
    await core.close()


@pytest.fixture
def download_db(core: SqlalchemyCore) -> DownloadDatabase:
    """The downloads of the test database."""
    return DownloadDatabase(core)


@pytest.fixture
def layer_db(core: SqlalchemyCore) -> LayerDatabase:
    """The speakers and spellings of the test database."""
    return LayerDatabase(core)


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Paths under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


def _edited(download: Download) -> Event:
    """The event a committed edit records."""
    return transcript_edited(download, "openai:test", 1, None, 1, 0, 0, 0, 0, None)


async def _captioned(download_db: DownloadDatabase, paths: PathManager) -> Download:
    """Store an episode that has the source's captions and nothing else."""
    download = make_download(
        "ep", DownloadStatus.DOWNLOADED, "Ep", datetime(2026, 11, 1, tzinfo=UTC), FEED
    )
    return await store_captions(
        download_db,
        paths,
        download,
        captions((0, 4, "the dairy quota from youtube.")),
    )


async def _transcribe(
    download_db: DownloadDatabase, paths: PathManager, download: Download
) -> Download:
    """Write a raw transcript for the episode and record it as transcribed."""
    raw = RawTranscript(
        version=1,
        duration=60.0,
        models={"transcriber": "test"},
        words=[
            RawWord(start=0.52, end=0.9, text="The"),
            RawWord(start=0.9, end=1.3, text="dairy"),
            RawWord(start=1.3, end=1.84, text="quota."),
            RawWord(start=2.0, end=2.4, text="Agreed."),
        ],
        turns=[
            RawTurn(start=0.4, end=1.9, label="v2"),
            RawTurn(start=1.95, end=2.5, label="v1"),
        ],
        voices=[],
    )
    path = paths.raw_transcript_path(download.feed_id, download.id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    await download_db.queue_transcriptions(download.feed_id, [download.id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=4,
        speakers=2,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(download.feed_id, download.id)


@pytest.mark.asyncio
async def test_anypods_transcript_replaces_the_captions_once_it_exists(
    download_db: DownloadDatabase, paths: PathManager, layer_db: LayerDatabase
) -> None:
    """A transcribed episode loads anypod's sentences, with speakers and word times."""
    store = TranscriptStore(paths, layer_db)
    captioned = await _captioned(download_db, paths)
    before = await store.fingerprints([captioned])

    transcribed = await _transcribe(download_db, paths, captioned)
    transcript = await store.load(transcribed)
    after = await store.fingerprints([transcribed])

    assert transcript_kind(captioned) == TranscriptKind.SOURCE
    assert transcript_kind(transcribed) == TranscriptKind.ANYPOD
    assert transcript.kind == TranscriptKind.ANYPOD
    assert [(s.start, s.end, s.speaker, s.text) for s in transcript.sentences] == [
        (0.5, 1.8, "Speaker 1", "The dairy quota."),
        (2.0, 2.4, "Speaker 2", "Agreed."),
    ]
    assert transcript.sentences[1].words == (Word(2.0, 2.4, "Agreed."),)
    assert before.keys() == after.keys()
    assert before != after


@pytest.mark.asyncio
async def test_the_index_reads_an_episode_again_once_anypod_transcribes_it(
    tmp_path: Path,
    download_db: DownloadDatabase,
    paths: PathManager,
    layer_db: LayerDatabase,
) -> None:
    """Search finds the numbered speaker after transcription, through the fingerprint."""
    store = TranscriptStore(paths, layer_db)
    index = TranscriptIndex(tmp_path / "index.db", store, download_db)
    captioned = await _captioned(download_db, paths)
    before = await index.search(parse_query("dairy"), None, None, None, None, 10)

    await _transcribe(download_db, paths, captioned)
    await index.sync()
    after = await index.search(parse_query("dairy"), None, "speaker 1", None, None, 10)

    assert [p.speaker for m in before.episodes for p in m.passages] == [None]
    assert [(p.speaker, p.text) for m in after.episodes for p in m.passages] == [
        ("Speaker 1", "The dairy quota.")
    ]


@pytest.mark.asyncio
async def test_the_index_stores_a_rendering_under_its_own_fingerprint(
    tmp_path: Path,
    download_db: DownloadDatabase,
    paths: PathManager,
    layer_db: LayerDatabase,
) -> None:
    """An edit between a sync's fingerprints and its load cannot leave search on the wrong text.

    The sync fingerprints the transcript as heard, an edit then fixes it,
    and the sync loads the fixed text; a later edit fixes it back.
    """
    store = TranscriptStore(paths, layer_db)
    index = TranscriptIndex(tmp_path / "index.db", store, download_db)
    ep = await _transcribe(download_db, paths, await _captioned(download_db, paths))
    transcribed_at = ep.transcribed_at
    assert transcribed_at is not None
    fingerprints = store.fingerprints

    async def edit_after_fingerprints(
        downloads: list[Download],
    ) -> dict[tuple[str, str], str]:
        found = await fingerprints(downloads)
        await layer_db.commit_edit(
            FEED,
            "ep",
            transcribed_at,
            opened=(await layer_db.layers([(FEED, "ep")]))[FEED, "ep"].digest(),
            speakers={},
            fixes=[[Spelling("dairy", "cheese", by_owner=False)]],
            remembered=[],
            moves=[],
            changes=[],
            event=_edited(ep),
        )
        return found

    with patch.object(store, "fingerprints", edit_after_fingerprints):
        await index.sync()
    await layer_db.commit_edit(
        FEED,
        "ep",
        transcribed_at,
        opened=(await layer_db.layers([(FEED, "ep")]))[FEED, "ep"].digest(),
        speakers={},
        fixes=[[Spelling("cheese", "dairy", by_owner=False)]],
        remembered=[],
        moves=[],
        changes=[],
        event=_edited(ep),
    )
    await index.sync()
    cheese = await index.search(parse_query("cheese"), None, None, None, None, 10)
    dairy = await index.search(parse_query("dairy"), None, None, None, None, 10)

    assert cheese.total == 0
    assert [p.text for m in dairy.episodes for p in m.passages] == ["The dairy quota."]


@pytest.mark.asyncio
async def test_an_unreadable_transcript_is_left_out_of_search_but_fails_a_direct_read(
    tmp_path: Path,
    download_db: DownloadDatabase,
    paths: PathManager,
    layer_db: LayerDatabase,
) -> None:
    """One raw transcript cut short does not stop search; reading it names the episode."""
    store = TranscriptStore(paths, layer_db)
    index = TranscriptIndex(tmp_path / "index.db", store, download_db)
    good = await _transcribe(download_db, paths, await _captioned(download_db, paths))
    other = make_download(
        "cut", DownloadStatus.DOWNLOADED, "Cut", datetime(2026, 11, 2, tzinfo=UTC), FEED
    )
    cut = await store_captions(
        download_db, paths, other, captions((0, 4, "the dairy quota again."))
    )
    cut = await _transcribe(download_db, paths, cut)
    raw = paths.raw_transcript_path(FEED, cut.id)
    raw.write_text(raw.read_text()[:40])

    found = await index.search(parse_query("dairy"), None, None, None, None, 10)

    assert [m.download.id for m in found.episodes] == [good.id]
    with pytest.raises(TranscriptReadError) as raised:
        await store.load(cut)
    assert (raised.value.feed_id, raised.value.download_id) == (FEED, "cut")
