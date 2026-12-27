# pyright: reportPrivateUsage=false

"""Tests for editing an episode's transcript: spellings, names, and what readers see after."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
import math
from pathlib import Path
from unittest.mock import AsyncMock

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.downloads import seed_download
from helpers.voices import recognised_as, voiceprint
import pytest
import pytest_asyncio
from sqlalchemy import delete
from sqlmodel import col, select

from anypod.db import DownloadDatabase, FeedDatabase, LayerDatabase, events
from anypod.db.layer_db import EpisodeVoice
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    Event,
    Feed,
    RememberedSpelling,
    SourceType,
    Spelling,
)
from anypod.exceptions import TranscriptChangedError
from anypod.path_manager import PathManager
from anypod.transcripts import (
    TranscriptIndex,
    TranscriptStore,
    edit as edit_module,
    parse_query,
)
from anypod.transcripts.edit import (
    FixResult,
    LabelView,
    MoveOutcome,
    MoveResult,
    NameOutcome,
    NameResult,
    Passage,
    SpellingFix,
    TranscriptEdits,
)
from anypod.transcripts.raw import RawTranscript, RawTurn, RawVoice, RawWord
from anypod.transcripts.voices import encode

TALK = "talk"
OTHER = "other"

# Each episode: v1 says 60 words, v2 38, v3 2, each label in one stretch.
_V1 = [
    "Welcome",
    "back",
    "I",
    "am",
    "Nilay",
    "and",
    "Peace",
    "go",
    "is",
    "here",
    "with",
    "Hassan",
    "today",
]
_V2 = [
    "Thanks",
    "Nilay",
    "it",
    "is",
    "good",
    "to",
    "be",
    "here",
    "with",
    "Hassan",
    "again",
]
_V3 = ["Producer", "note."]


# A question, its answer under the asker's label, and the rest of the talk.
_WHOLE = (-math.inf, math.inf)
"""The whole episode, read as one part."""

_DIALOGUE = [
    ("v1", "Did you see the game last night? Yeah I think it was great."),
    ("v1", "What did you think?"),
    ("v2", "It was close until the end."),
    ("v3", "Producer note."),
]


def _raw() -> RawTranscript:
    texts = (_V1 * 6)[:60] + (_V2 * 4)[:38] + _V3
    labels = ["v1"] * 60 + ["v2"] * 38 + ["v3"] * 2
    return _raw_of(texts, labels)


def _dialogue() -> RawTranscript:
    texts = [word for _, line in _DIALOGUE for word in line.split()]
    labels = [label for label, line in _DIALOGUE for _ in line.split()]
    return _raw_of(texts, labels)


def _raw_of(texts: list[str], labels: list[str]) -> RawTranscript:
    """A raw transcript of a word every half second, v1 and v2 with prints and v3 without."""
    words = [
        RawWord(start=i * 0.5, end=i * 0.5 + 0.4, text=text)
        for i, text in enumerate(texts)
    ]
    turns: list[RawTurn] = []
    for i, label in enumerate(labels):
        if turns and turns[-1].label == label:
            turns[-1] = RawTurn(start=turns[-1].start, end=i * 0.5 + 0.45, label=label)
        else:
            turns.append(RawTurn(start=i * 0.5, end=i * 0.5 + 0.45, label=label))
    return RawTranscript(
        version=1,
        duration=60.0,
        models={"transcriber": "test"},
        words=words,
        turns=turns,
        voices=[
            RawVoice(
                label="v1", words=labels.count("v1"), voiceprint=voiceprint(1.0, 0.0)
            ),
            RawVoice(
                label="v2", words=labels.count("v2"), voiceprint=voiceprint(0.0, 1.0)
            ),
        ],
    )


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with two feeds."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    for feed_id in (TALK, OTHER):
        await FeedDatabase(core).upsert_feed(
            Feed(
                id=feed_id,
                is_enabled=True,
                source_type=SourceType.PLAYLIST,
                source_url=f"https://example.com/{feed_id}",
                last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
                transcribe=True,
            )
        )
    yield core
    await core.close()


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Paths under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


@pytest.fixture
def layer_db(core: SqlalchemyCore) -> LayerDatabase:
    """The speakers and spellings of the test database."""
    return LayerDatabase(core)


@pytest.fixture
def store(paths: PathManager, layer_db: LayerDatabase) -> TranscriptStore:
    """Renders episodes with their layers."""
    return TranscriptStore(paths, layer_db)


@pytest_asyncio.fixture
async def index(
    tmp_path: Path, core: SqlalchemyCore, store: TranscriptStore
) -> AsyncGenerator[TranscriptIndex]:
    """The search index over the test database's transcripts, stopped after the test."""
    index = TranscriptIndex(tmp_path / "index.db", store, DownloadDatabase(core))
    yield index
    await index.shutdown()


@pytest.fixture
def edits(
    paths: PathManager, layer_db: LayerDatabase, index: TranscriptIndex
) -> TranscriptEdits:
    """Opens edits."""
    return TranscriptEdits(layer_db, index, paths)


async def _transcribed(
    core: SqlalchemyCore,
    paths: PathManager,
    feed_id: str,
    download_id: str,
    speakers: tuple[int | None, int | None],
    raw: RawTranscript | None = None,
) -> Download:
    """Store a transcribed episode whose v1 and v2 are the given known speakers, or new ones.

    Its transcript is ``_raw()`` unless ``raw`` is given.
    """
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        make_download(
            download_id,
            DownloadStatus.DOWNLOADED,
            download_id,
            datetime(2026, 11, 1, tzinfo=UTC),
            feed_id,
        ),
    )
    raw = raw or _raw()
    path = paths.raw_transcript_path(feed_id, download_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    await download_db.queue_transcriptions(feed_id, [download_id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=len(raw.words),
        speakers=3,
        recognise=recognised_as(
            [
                EpisodeVoice(v.label, encode(v.voiceprint), speaker, None)
                for v, speaker in zip(raw.voices, speakers, strict=True)
            ]
        ),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(feed_id, download_id)


def _edited(download: Download) -> Event:
    """The event a committed edit records."""
    return events.transcript_edited(
        download, "openai:test", 1, None, 0, 0, 0, 0, 0, None
    )


async def _speaker_of(core: SqlalchemyCore, download: Download, label: str) -> int:
    speakers = await LayerDatabase(core).episode_speakers(download.feed_id, download.id)
    return speakers.printed[label][0]


async def _speakers(store: TranscriptStore, download: Download) -> list[str | None]:
    """Each sentence's speaker, collapsed where one runs on."""
    out: list[str | None] = []
    for s in (await store.load(download)).sentences:
        if not out or out[-1] != s.speaker:
            out.append(s.speaker)
    return out


async def _text(store: TranscriptStore, download: Download) -> str:
    return " ".join(s.text for s in (await store.load(download)).sentences)


@pytest.mark.asyncio
async def test_an_edit_leaves_no_trace_until_it_is_committed(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Fixes and names show in the edit at once and reach readers only on commit."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    original = await _text(store, ep)
    before = await store.fingerprints([ep])
    edit = await edits.open(ep)

    edit.fix_spelling([SpellingFix("Peace go", "Pisco", remember=False)])
    edit.name_speaker("Speaker 1", "Nilay Patel")
    uncommitted = (await _text(store, ep), await store.fingerprints([ep]))
    await edit.commit(_edited(ep))

    assert "Pisco" in " ".join(s.text for s in edit.view().transcript.sentences)
    assert uncommitted == (original, before)
    assert "Pisco" in await _text(store, ep)
    assert await _speakers(store, ep) == ["Nilay Patel", "Speaker 2", "Speaker 3"]
    assert await store.fingerprints([ep]) != before


@pytest.mark.asyncio
async def test_a_committed_edit_reaches_search_in_every_episode_it_changed(
    core: SqlalchemyCore,
    paths: PathManager,
    index: TranscriptIndex,
    edits: TranscriptEdits,
) -> None:
    """A spelling remembered on one episode is found in another, with no sync asked for by the caller."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    await _transcribed(core, paths, TALK, "older", (None, None))
    before = await index.search(parse_query("Pisco"), None, None, None, None, 10)
    edit = await edits.open(ep)
    edit.fix_spelling([SpellingFix("Peace go", "Pisco", remember=True)])

    await edit.commit(_edited(ep))
    assert index._worker is not None
    await index._worker
    after = await index.search(parse_query("Pisco"), None, None, None, None, 10)

    assert before.total == 0
    assert sorted(m.download.id for m in after.episodes) == ["ep", "older"]


@pytest.mark.asyncio
async def test_fix_spelling_says_how_many_places_changed_and_where_the_first_is(
    core: SqlalchemyCore, paths: PathManager, edits: TranscriptEdits
) -> None:
    """Each fix of a batch reports its places and the first one in context, or nothing."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)

    results = edit.fix_spelling(
        [
            SpellingFix("Hassan", "Hasan", remember=False),
            SpellingFix("Buddijic", "Budzik", remember=True),
        ]
    )

    assert results == [
        FixResult(
            SpellingFix("Hassan", "Hasan", remember=False),
            places=7,
            first="go is here with Hasan today Welcome back I",
            owner_corrected=False,
        ),
        FixResult(
            SpellingFix("Buddijic", "Budzik", remember=True),
            places=0,
            first=None,
            owner_corrected=False,
        ),
    ]


@pytest.mark.asyncio
async def test_a_later_batch_reads_the_text_the_earlier_one_left(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A second call matches what the first wrote, and so does the published transcript."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)

    edit.fix_spelling([SpellingFix("Peace go", "Pisco", remember=False)])
    (second,) = edit.fix_spelling([SpellingFix("Pisco is", "Pisco's", remember=False)])
    await edit.commit(_edited(ep))

    assert second.places == 4
    assert "Pisco's here" in await _text(store, ep)
    assert "Peace" not in await _text(store, ep)


@pytest.mark.asyncio
async def test_a_remembered_spelling_reaches_every_episode_of_its_podcast_alone(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Remembering a spelling changes the podcast's older episodes, and removing its row undoes it."""
    older = await _transcribed(core, paths, TALK, "older", (None, None))
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    elsewhere = await _transcribed(core, paths, OTHER, "elsewhere", (None, None))
    before = await store.fingerprints([older, ep, elsewhere])

    edit = await edits.open(ep)
    edit.fix_spelling(
        [
            SpellingFix("Hassan", "Hasan", remember=True),
            SpellingFix("Peace go", "Pisco", remember=False),
        ]
    )
    await edit.commit(_edited(ep))
    after = await store.fingerprints([older, ep, elsewhere])
    remembered_text = await _text(store, older)
    async with core.session() as session:
        await session.execute(
            delete(RememberedSpelling).where(col(RememberedSpelling.feed_id) == TALK)
        )
        await session.commit()

    assert "Hasan " in remembered_text and "Hassan" not in remembered_text
    assert "Peace go" in remembered_text
    assert "Hassan" in await _text(store, elsewhere)
    assert [k for k in before if before[k] != after[k]] == [
        (TALK, "older"),
        (TALK, "ep"),
    ]
    assert "Hassan" in await _text(store, older)
    assert await store.fingerprints([older]) == {(TALK, "older"): before[TALK, "older"]}


@pytest.mark.asyncio
async def test_a_remembered_fix_reads_what_the_edits_earlier_fixes_wrote(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Remembering a fix of an earlier fix's words keeps it in this episode, once."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    older = await _transcribed(core, paths, TALK, "older", (None, None))
    edit = await edits.open(ep)

    edit.fix_spelling([SpellingFix("Hassan", "Hasan", remember=False)])
    (result,) = edit.fix_spelling([SpellingFix("Hasan", "Hasan Piker", remember=True)])
    seen = " ".join(s.text for s in edit.view().transcript.sentences)
    await edit.commit(_edited(ep))
    text = await _text(store, ep)

    assert result.places == 7
    assert seen == text
    assert text.count("Hasan Piker") == 7 and "Piker Piker" not in text
    assert "Hassan" in await _text(store, older)


@pytest.mark.asyncio
async def test_naming_a_voice_names_its_speaker_in_every_episode_with_that_voice(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A speaker heard in two episodes of a podcast is named in both, and nowhere else changes."""
    first = await _transcribed(core, paths, TALK, "first", (None, None))
    host = await _speaker_of(core, first, "v1")
    unrelated = await _transcribed(core, paths, TALK, "unrelated", (None, None))
    guesting = await _transcribed(core, paths, TALK, "guesting", (None, host))
    before = await store.fingerprints([first, unrelated, guesting])

    edit = await edits.open(first)
    result = edit.name_speaker("Speaker 1", "Nilay Patel")
    await edit.commit(_edited(first))
    after = await store.fingerprints([first, unrelated, guesting])

    assert result == NameResult(
        NameOutcome.NAMED, "Speaker 1", "Nilay Patel", False, ()
    )
    assert await _speakers(store, guesting) == ["Speaker 1", "Nilay Patel", "Speaker 3"]
    assert await _speakers(store, unrelated) == ["Speaker 1", "Speaker 2", "Speaker 3"]
    assert [k for k in before if before[k] != after[k]] == [
        (TALK, "first"),
        (TALK, "guesting"),
    ]


@pytest.mark.asyncio
async def test_a_name_already_taken_joins_the_label_to_that_speaker(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Naming an unrecognised voice with a known name makes it that person everywhere it is."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)
    edit.name_speaker("Speaker 1", "Destiny")
    await edit.commit(_edited(ep))
    split = await _transcribed(core, paths, TALK, "split", (None, None))
    split_v2 = await _speaker_of(core, split, "v2")
    later = await _transcribed(core, paths, TALK, "later", (split_v2, None))

    edit = await edits.open(split)
    joined_first = edit.name_speaker("speaker 2", "destiny")
    joined_second = edit.name_speaker("Speaker 1", "Destiny")
    await edit.commit(_edited(split))

    assert joined_first == NameResult(
        NameOutcome.NAMED, "speaker 2", "Destiny", True, ()
    )
    assert joined_second == NameResult(
        NameOutcome.NAMED, "Speaker 1", "Destiny", True, ("Speaker 2",)
    )
    assert await _speakers(store, split) == ["Destiny", "Speaker 3"]
    assert await _speakers(store, later) == ["Destiny", "Speaker 2", "Speaker 3"]


@pytest.mark.asyncio
async def test_a_name_another_podcast_uses_starts_a_speaker_of_this_one(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Two podcasts may each have a Ben; naming one leaves the other's alone."""
    theirs = await _transcribed(core, paths, OTHER, "theirs", (None, None))
    naming = await edits.open(theirs)
    naming.name_speaker("Speaker 2", "Ben")
    await naming.commit(_edited(theirs))
    ours = await _transcribed(core, paths, TALK, "ours", (None, None))

    edit = await edits.open(ours)
    view = edit.view()
    result = edit.name_speaker("Speaker 1", "ben")
    await edit.commit(_edited(ours))

    assert "Ben" not in view.names_used
    assert result == NameResult(NameOutcome.NAMED, "Speaker 1", "ben", False, ())
    assert await _speaker_of(core, ours, "v1") != await _speaker_of(core, theirs, "v2")
    assert await _speakers(store, ours) == ["ben", "Speaker 2", "Speaker 3"]
    assert await _speakers(store, theirs) == ["Speaker 1", "Ben", "Speaker 3"]


@pytest.mark.asyncio
async def test_naming_a_split_voice_after_the_speaker_its_other_label_took_joins_them(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """One label recognised as a known person and the other on a new speaker end as one speaker once the editor names it alike."""
    known = await _transcribed(core, paths, TALK, "known", (None, None))
    naming = await edits.open(known)
    naming.name_speaker("Speaker 1", "Destiny")
    await naming.commit(_edited(known))
    destiny = await _speaker_of(core, known, "v1")
    split = await _transcribed(core, paths, TALK, "split", (destiny, None))

    edit = await edits.open(split)
    result = edit.name_speaker("Speaker 2", "Destiny")
    await edit.commit(_edited(split))

    assert result == NameResult(
        NameOutcome.NAMED, "Speaker 2", "Destiny", True, ("Speaker 1",)
    )
    assert await _speaker_of(core, split, "v2") == destiny
    assert await _speakers(store, split) == ["Destiny", "Speaker 3"]


@pytest.mark.asyncio
async def test_name_speaker_refuses_a_recognised_voice_an_owners_name_a_label_as_a_name_and_an_unknown_label(
    core: SqlalchemyCore,
    paths: PathManager,
    layer_db: LayerDatabase,
    edits: TranscriptEdits,
) -> None:
    """A voice recognised under a name, and a label the owner named, keep their names; nothing is named by a label."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)
    edit.name_speaker("Speaker 2", "Destiny")
    await edit.commit(_edited(ep))
    assert ep.transcribed_at is not None
    await layer_db.name_speaker(
        TALK,
        "ep",
        ep.transcribed_at,
        lambda _: {"v1": "Speaker 1", "v2": "Speaker 2", "v3": "Speaker 3"},
        "Speaker 3",
        "Dan",
        dry_run=False,
    )
    edit = await edits.open(ep)

    recognised = edit.name_speaker("Speaker 2", "Pisco")
    owners = edit.name_speaker("Speaker 3", "Mia")
    same = edit.name_speaker("Speaker 2", "DESTINY")
    label = edit.name_speaker("Speaker 1", "Speaker 6")
    unknown = edit.name_speaker("Speaker 9", "Pisco")

    assert recognised == NameResult(
        NameOutcome.RECOGNISED, "Speaker 2", "Destiny", False, ()
    )
    assert owners == NameResult(NameOutcome.OWNER_NAMED, "Speaker 3", "Dan", False, ())
    assert same.outcome == NameOutcome.NAMED
    assert same.name == "Destiny"
    assert label.outcome == NameOutcome.NOT_A_NAME
    assert unknown.outcome == NameOutcome.UNKNOWN_LABEL


@pytest.mark.asyncio
async def test_a_label_named_again_leaves_nothing_of_its_earlier_name(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """The label another one joined under the first name keeps it, and the first name reaches no speaker of the podcast."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)

    edit.name_speaker("Speaker 1", "Pisco")
    joined = edit.name_speaker("Speaker 3", "pisco")
    renamed = edit.name_speaker("Speaker 1", "Avi")
    await edit.commit(_edited(ep))
    again = (await edits.open(ep)).view()

    assert joined.same_as == ("Speaker 1",)
    assert renamed == NameResult(
        NameOutcome.RENAMED, "Speaker 1", "Avi", False, (), "Pisco"
    )
    assert await _speakers(store, ep) == ["Avi", "Speaker 2", "Pisco"]
    assert sorted(again.names_used) == ["Avi", "Pisco"]


@pytest.mark.asyncio
async def test_labels_the_owner_joined_into_one_speaker_take_the_last_name_given(
    core: SqlalchemyCore,
    paths: PathManager,
    layer_db: LayerDatabase,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """The owner combined two voices of one episode and unnamed them; naming either names both."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    assert ep.transcribed_at is not None
    numbers = {"v1": "Speaker 1", "v2": "Speaker 2", "v3": "Speaker 3"}
    for speaker, name in (
        ("Speaker 1", "Dan"),
        ("Speaker 2", "Dan"),
        ("Dan", None),
    ):
        await layer_db.name_speaker(
            TALK, "ep", ep.transcribed_at, lambda _: numbers, speaker, name, False
        )
    edit = await edits.open(ep)

    edit.name_speaker("Speaker 1", "Dan")
    renamed = edit.name_speaker("Speaker 2", "Avi")
    await edit.commit(_edited(ep))

    assert renamed.outcome == NameOutcome.RENAMED
    assert renamed.previous == "Dan"
    assert await _speakers(store, ep) == ["Avi", "Speaker 3"]


@pytest.mark.asyncio
async def test_a_label_without_a_print_is_named_in_its_episode_alone(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A voice under 5 % has no print to recognise, so its name stays in its episode."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    other = await _transcribed(core, paths, TALK, "other-ep", (None, None))
    before = await store.fingerprints([other])

    edit = await edits.open(ep)
    edit.name_speaker("Speaker 3", "Dan")
    await edit.commit(_edited(ep))
    again = await edits.open(ep)
    again_view = again.view()

    assert await _speakers(store, ep) == ["Speaker 1", "Speaker 2", "Dan"]
    assert await store.fingerprints([other]) == before
    assert again_view.labels[2] == LabelView("Speaker 3", 0.02, "Dan")
    assert "Dan" in again_view.names_used


async def _said(
    store: TranscriptStore, download: Download
) -> list[tuple[str | None, str]]:
    """Each sentence readers see, with its speaker."""
    return [(s.speaker, s.text) for s in (await store.load(download)).sentences]


@pytest.mark.asyncio
async def test_a_move_finds_its_words_as_fixed_and_keeps_them_when_spellings_change_after(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A move matches the fixed text, gives its words to the label, and stays on them after a later fix shifts the words before it."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)
    edit.fix_spelling(
        [
            SpellingFix("last night", "yesterday", remember=False),
            SpellingFix("great", "fantastic", remember=False),
        ]
    )

    moved = edit.move_passage(Passage("yeah i think", "Fantastic", "speaker 2"), _WHOLE)
    labels = edit.view().labels
    await edit.commit(_edited(ep))
    assert ep.transcribed_at is not None
    layer_db = LayerDatabase(core)
    read = (await layer_db.layers([(TALK, "ep")]))[TALK, "ep"].digest()
    await layer_db.add_episode_fix(
        TALK,
        "ep",
        ep.transcribed_at,
        read,
        Spelling("the game", "the big match", by_owner=True),
    )

    assert moved == MoveResult(
        MoveOutcome.MOVED,
        Passage("yeah i think", "Fantastic", "speaker 2"),
        "Speaker 2",
        words=6,
        start=3.5,
        end=6.4,
    )
    assert labels == (
        LabelView("Speaker 1", 0.68, None),
        LabelView("Speaker 2", 0.24, None),
        LabelView("Speaker 3", 0.08, None),
    )
    assert await _said(store, ep) == [
        ("Speaker 1", "Did you see the big match yesterday?"),
        ("Speaker 2", "Yeah I think it was fantastic."),
        ("Speaker 1", "What did you think?"),
        ("Speaker 2", "It was close until the end."),
        ("Speaker 3", "Producer note."),
    ]


@pytest.mark.asyncio
async def test_a_move_takes_whole_the_words_a_spelling_wrote_and_may_end_inside_a_word(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Words written in place of the same transcribed words move together and are counted; last words may end a hyphenated word."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)
    edit.fix_spelling(
        [
            SpellingFix("the game", "the big game", remember=False),
            SpellingFix("great", "great-ish", remember=False),
        ]
    )

    results = [
        edit.move_passage(Passage("game last night", "night", "Speaker 2"), _WHOLE),
        edit.move_passage(Passage("Yeah I think", "ish", "Speaker 2"), _WHOLE),
    ]
    await edit.commit(_edited(ep))

    assert [(r.outcome, r.words, r.start, r.end) for r in results] == [
        (MoveOutcome.MOVED, 5, 1.5, 3.4),
        (MoveOutcome.MOVED, 6, 3.5, 6.4),
    ]
    assert (await _said(store, ep))[:4] == [
        ("Speaker 1", "Did you see"),
        ("Speaker 2", "the big game last night?"),
        ("Speaker 2", "Yeah I think it was great-ish."),
        ("Speaker 1", "What did you think?"),
    ]


@pytest.mark.asyncio
async def test_first_words_may_run_past_the_passage_to_occur_only_once(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Last words found inside the first words end the passage there."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)

    moved = edit.move_passage(
        Passage("Yeah I think it was great. What", "great.", "Speaker 2"), _WHOLE
    )
    await edit.commit(_edited(ep))

    assert (moved.outcome, moved.words) == (MoveOutcome.MOVED, 6)
    assert (await _said(store, ep))[1:3] == [
        ("Speaker 2", "Yeah I think it was great."),
        ("Speaker 1", "What did you think?"),
    ]


@pytest.mark.asyncio
async def test_a_move_cut_from_a_sentence_splits_it_where_the_move_starts(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Only the words given move; the rest of the sentence stays with its label."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)

    edit.move_passage(Passage("it was great", "great", "Speaker 2"), _WHOLE)
    await edit.commit(_edited(ep))

    assert (await _said(store, ep))[:3] == [
        ("Speaker 1", "Did you see the game last night?"),
        ("Speaker 1", "Yeah I think"),
        ("Speaker 2", "it was great."),
    ]


@pytest.mark.asyncio
async def test_move_passage_refuses_an_unknown_label_missing_repeated_or_too_distant_words(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A passage must start once, end after its start, and be at most ``MOVE_LIMIT`` words; only the one that is moves."""
    monkeypatch.setattr(edit_module, "MOVE_LIMIT", 6)
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)

    results = [
        edit.move_passage(passage, _WHOLE)
        for passage in (
            Passage("Yeah I think", "great", "Speaker 9"),
            Passage("the tariff schedule", "end", "Speaker 2"),
            Passage("did you", "think", "Speaker 2"),
            Passage("What did", "night", "Speaker 2"),
            Passage("night? Yeah", "great.", "Speaker 2"),
            Passage("Yeah I", "great.", "Speaker 2"),
        )
    ]
    await edit.commit(_edited(ep))

    assert [(r.outcome, r.label, r.words) for r in results] == [
        (MoveOutcome.UNKNOWN_LABEL, "Speaker 9", 0),
        (MoveOutcome.NOT_FOUND, "Speaker 2", 0),
        (MoveOutcome.REPEATED, "Speaker 2", 2),
        (MoveOutcome.TOO_FAR, "Speaker 2", 0),
        (MoveOutcome.TOO_FAR, "Speaker 2", 0),
        (MoveOutcome.MOVED, "Speaker 2", 6),
    ]
    assert (await _said(store, ep))[:3] == [
        ("Speaker 1", "Did you see the game last night?"),
        ("Speaker 2", "Yeah I think it was great."),
        ("Speaker 1", "What did you think?"),
    ]


@pytest.mark.asyncio
async def test_a_redo_gives_moved_words_back_to_the_diarizers_label(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A new transcript of the episode drops the moves of the edit of the old one."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None), _dialogue())
    edit = await edits.open(ep)
    edit.move_passage(Passage("Yeah I think", "great", "Speaker 2"), _WHOLE)
    await edit.commit(_edited(ep))
    moved = await _said(store, ep)
    download_db = DownloadDatabase(core)
    await download_db.queue_transcriptions(TALK, ["ep"])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None

    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=25,
        speakers=3,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )

    assert moved[1] == ("Speaker 2", "Yeah I think it was great.")
    assert (await _said(store, await download_db.get_download_by_id(TALK, "ep")))[
        :2
    ] == [
        ("Speaker 1", "Did you see the game last night?"),
        ("Speaker 1", "Yeah I think it was great."),
    ]


@pytest.mark.asyncio
async def test_a_new_edit_starts_from_the_episode_as_readers_see_it(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """Editing an episode again reads its earlier fixes and adds to them."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)
    edit.fix_spelling(
        [
            SpellingFix("Peace go", "Pisco", remember=False),
            SpellingFix("Hassan", "Hasan", remember=True),
        ]
    )
    await edit.commit(_edited(ep))

    again = await edits.open(ep)
    seen = " ".join(s.text for s in again.view().transcript.sentences)
    results = again.fix_spelling([SpellingFix("Pisco is here", "Pisco is there")])
    await again.commit(_edited(ep))

    assert "Peace go" not in seen and "Pisco is here" in seen
    assert results[0].places == 4
    text = await _text(store, ep)
    assert "Pisco is there with Hasan" in text
    assert "Peace go" not in text and "Hassan" not in text


@pytest.mark.asyncio
async def test_a_correction_while_an_edit_is_open_refuses_the_edit_and_stays(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """An edit opened on the transcript before a correction writes nothing; the correction is kept."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)
    edit.fix_spelling([SpellingFix("Peace go", "Pisco", remember=False)])
    edit.name_speaker("Speaker 1", "Nilay Patel")
    assert ep.transcribed_at is not None
    layer_db = LayerDatabase(core)
    read = (await layer_db.layers([(TALK, "ep")]))[TALK, "ep"].digest()
    await layer_db.add_episode_fix(
        TALK,
        "ep",
        ep.transcribed_at,
        read,
        Spelling("Hassan", "Hasan Piker", by_owner=False),
    )

    with pytest.raises(TranscriptChangedError):
        await edit.commit(_edited(ep))

    text = await _text(store, ep)
    assert "Peace go" in text and "Hasan Piker" in text
    assert await _speakers(store, ep) == ["Speaker 1", "Speaker 2", "Speaker 3"]
    reopened = (await edits.open(ep)).view().transcript.sentences
    assert "Hasan Piker" in " ".join(s.text for s in reopened)


@pytest.mark.asyncio
async def test_an_edit_opened_before_its_episode_is_transcribed_again_is_refused_whole(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
) -> None:
    """A redo between open and commit makes the commit write nothing of the edit."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    edit = await edits.open(ep)
    edit.fix_spelling(
        [
            SpellingFix("Peace go", "Pisco", remember=False),
            SpellingFix("Hassan", "Hasan", remember=True),
        ]
    )
    edit.name_speaker("Speaker 1", "Nilay Patel")
    download_db = DownloadDatabase(core)
    await download_db.queue_transcriptions(TALK, ["ep"])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=100,
        speakers=3,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )

    with pytest.raises(TranscriptChangedError):
        await edit.commit(_edited(ep))

    text = await _text(store, ep)
    assert "Peace go" in text and "Hassan" in text
    assert await _speakers(store, ep) == ["Speaker 1", "Speaker 2", "Speaker 3"]
    async with core.session() as session:
        assert (await session.execute(select(RememberedSpelling))).all() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("label", ["Speaker 2", "Speaker 3"], ids=["print", "no print"])
async def test_an_edit_joining_a_label_to_a_speaker_another_redo_removed_is_refused(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
    label: str,
) -> None:
    """A redo of another episode that deletes the named speaker an open edit joins a label to, and gives its ID to a new voice, refuses the edit."""
    ep = await _transcribed(core, paths, TALK, "ep", (None, None))
    guest = await _transcribed(core, paths, TALK, "guest", (None, None))
    naming = await edits.open(guest)
    naming.name_speaker("Speaker 2", "Doug")
    await naming.commit(_edited(guest))
    edit = await edits.open(ep)
    edit.name_speaker(label, "Doug")
    download_db = DownloadDatabase(core)
    await download_db.queue_transcriptions(TALK, ["guest"])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=100,
        speakers=3,
        recognise=recognised_as(
            [
                EpisodeVoice(v.label, encode(v.voiceprint), None, None)
                for v in _raw().voices
            ]
        ),
        publish=AsyncMock(),
    )

    with pytest.raises(TranscriptChangedError):
        await edit.commit(_edited(ep))

    assert await _speakers(store, ep) == ["Speaker 1", "Speaker 2", "Speaker 3"]
    assert await _speakers(store, guest) == ["Speaker 1", "Speaker 2", "Speaker 3"]


@pytest.mark.asyncio
async def test_the_view_shows_labels_their_names_and_the_names_the_podcast_used(
    core: SqlalchemyCore, paths: PathManager, edits: TranscriptEdits
) -> None:
    """Labels come with their share and recognised name; used names, most used first."""
    first = await _transcribed(core, paths, TALK, "first", (None, None))
    edit = await edits.open(first)
    edit.name_speaker("Speaker 1", "Nilay Patel")
    edit.fix_spelling(
        [
            SpellingFix("Hassan", "Hasan Piker", remember=True),
            SpellingFix("Peace go", "Hasan Piker", remember=True),
        ]
    )
    await edit.commit(_edited(first))
    host = await _speaker_of(core, first, "v1")
    await _transcribed(core, paths, TALK, "second", (host, None))
    ep = await _transcribed(core, paths, TALK, "ep", (host, None))

    view = (await edits.open(ep)).view()

    assert view.labels == (
        LabelView("Speaker 1", 0.6, "Nilay Patel"),
        LabelView("Speaker 2", 0.38, None),
        LabelView("Speaker 3", 0.02, None),
    )
    assert view.names_used == ("Nilay Patel", "Hasan Piker")
    assert {s.speaker for s in view.transcript.sentences} == {
        "Speaker 1",
        "Speaker 2",
        "Speaker 3",
    }
    assert "Hasan Piker" in " ".join(s.text for s in view.transcript.sentences)
