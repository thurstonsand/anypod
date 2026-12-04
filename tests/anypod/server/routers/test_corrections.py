# pyright: reportPrivateUsage=false

"""Tests for the correction endpoints: naming speakers, fixing spellings, and a podcast's remembered spellings."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
import math
from typing import Any

from fastapi import FastAPI
from helpers.admin_seed import MANUAL, SCHEDULED, make_download
from helpers.downloads import seed_download
from helpers.transcripts import captions, store_captions
from helpers.voices import recognised_as, voiceprint
import httpx
import pytest
import pytest_asyncio
from sqlalchemy import update
from sqlmodel import col

from anypod.db import DownloadDatabase, LayerDatabase, events
from anypod.db.layer_db import EpisodeVoice, FeedLayers
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Download, DownloadStatus, Event, Feed, Spelling
from anypod.exceptions import FeedNotFoundError, TranscriptChangedError
from anypod.path_manager import PathManager
from anypod.transcripts import (
    RawTranscript,
    RawTurn,
    RawVoice,
    RawWord,
    TranscriptIndex,
)
from anypod.transcripts.edit import Passage, SpellingFix, TranscriptEdits
from anypod.transcripts.voices import encode

# Each episode: v1 says 60 words, v2 38 and v3 2, each in one stretch.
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
_WHOLE = (-math.inf, math.inf)
"""The whole episode, read as one part."""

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


def _raw() -> RawTranscript:
    texts = (_V1 * 5)[:60] + (_V2 * 4)[:38] + _V3
    labels = ["v1"] * 60 + ["v2"] * 38 + ["v3"] * 2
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
        words=[
            RawWord(start=i * 0.5, end=i * 0.5 + 0.4, text=text)
            for i, text in enumerate(texts)
        ],
        turns=turns,
        voices=[
            RawVoice(label="v1", words=60, voiceprint=voiceprint(1.0, 0.0)),
            RawVoice(label="v2", words=38, voiceprint=voiceprint(0.0, 1.0)),
        ],
    )


@pytest_asyncio.fixture
async def client(admin_app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the admin API, running in the test's event loop."""
    transport = httpx.ASGITransport(app=admin_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://anypod.test/admin"
    ) as http:
        yield http


async def _episode(
    core: SqlalchemyCore,
    path_manager: PathManager,
    feed_id: str,
    download_id: str,
    speakers: tuple[int | None, int | None] = (None, None),
    day: int = 1,
) -> Download:
    """Store an episode anypod transcribed, whose v1 and v2 are the given speakers or new ones."""
    download_db = DownloadDatabase(core)
    raw = _raw()
    path = path_manager.raw_transcript_path(feed_id, download_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    download = make_download(
        download_id,
        DownloadStatus.DOWNLOADED,
        download_id,
        datetime(2026, 11, day, tzinfo=UTC),
        feed_id,
    ).model_copy(update={"transcribed_at": datetime(2026, 11, day, 1, tzinfo=UTC)})
    await seed_download(download_db, download)
    await LayerDatabase(core).record_voices(
        feed_id,
        download_id,
        recognised_as(
            [
                EpisodeVoice(v.label, encode(v.voiceprint), speaker, None)
                for v, speaker in zip(raw.voices, speakers, strict=True)
            ]
        ),
    )
    return download


async def _speaker_of(core: SqlalchemyCore, download: Download, label: str) -> int:
    printed = (
        await LayerDatabase(core).episode_speakers(download.feed_id, download.id)
    ).printed
    return printed[label][0]


async def _read(client: httpx.AsyncClient, feed_id: str, download_id: str) -> Any:
    response = await client.get(f"/feeds/{feed_id}/downloads/{download_id}/transcript")
    assert response.status_code == 200
    return response.json()


async def _speakers(
    client: httpx.AsyncClient, feed_id: str, download_id: str
) -> list[str]:
    return [
        s["speaker"] for s in (await _read(client, feed_id, download_id))["speakers"]
    ]


async def _text(client: httpx.AsyncClient, feed_id: str, download_id: str) -> str:
    sentences = (await _read(client, feed_id, download_id))["sentences"]
    return " ".join(s["text"] for s in sentences)


async def _name(
    client: httpx.AsyncClient,
    download: Download,
    speaker: str,
    name: str | None,
    dry_run: bool = False,
) -> httpx.Response:
    return await client.post(
        f"/feeds/{download.feed_id}/downloads/{download.id}/speakers",
        json={"speaker": speaker, "name": name, "dry_run": dry_run},
    )


async def _fix(client: httpx.AsyncClient, feed_id: str, **body: Any) -> httpx.Response:
    return await client.post(f"/feeds/{feed_id}/spellings", json=body)


async def _remember(core: SqlalchemyCore, remember: bool) -> None:
    """Set the scheduled feed's remember_spellings, as applying its config does."""
    async with core.session() as session:
        await session.execute(
            update(Feed)
            .where(col(Feed.id) == SCHEDULED)
            .values(remember_spellings=remember)
        )
        await session.commit()


def _edited(download: Download) -> Event:
    """The event a committed edit records."""
    return events.transcript_edited(
        download, "openai:test", 1, None, 0, 0, 0, 0, 0, None
    )


@pytest.mark.asyncio
async def test_a_name_reaches_every_episode_of_its_podcast_and_no_other(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A dry run reports what the rename then does; a podcast with its own Nilay Patel keeps him apart."""
    first = await _episode(core, path_manager, SCHEDULED, "first")
    host = await _speaker_of(core, first, "v1")
    later = await _episode(core, path_manager, SCHEDULED, "later", (host, None), 2)
    elsewhere = await _episode(core, path_manager, MANUAL, "elsewhere")
    await _name(client, elsewhere, "Speaker 1", "Nilay Patel")

    dry = await _name(client, first, "speaker 1", "Nilay Patel", dry_run=True)
    unchanged = await _speakers(client, SCHEDULED, "later")
    real = await _name(client, first, "speaker 1", "Nilay Patel")
    other_rename = await _name(client, elsewhere, "Nilay Patel", "Nilay")

    assert (
        dry.json()
        == real.json()
        == {
            "speaker": "Nilay Patel",
            "episodes": 2,
            "note": None,
        }
    )
    assert unchanged == ["Speaker 1", "Speaker 2", "Speaker 3"]
    assert other_rename.json()["episodes"] == 1
    assert await _speakers(client, SCHEDULED, later.id) == [
        "Nilay Patel",
        "Speaker 2",
        "Speaker 3",
    ]
    assert await _speakers(client, MANUAL, "elsewhere") == [
        "Nilay",
        "Speaker 2",
        "Speaker 3",
    ]


@pytest.mark.asyncio
async def test_a_name_in_use_on_the_podcast_combines_the_two_speakers(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """The second voice joins the speaker who has the name, and a later rename moves both."""
    first = await _episode(core, path_manager, SCHEDULED, "first")
    second = await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _name(client, first, "Speaker 2", "Ben")

    dry = await _name(client, second, "Speaker 2", "ben", dry_run=True)
    real = await _name(client, second, "Speaker 2", "ben")
    renamed = await _name(client, first, "Ben", "Benjamin")

    assert dry.json() == {
        "speaker": "Ben",
        "episodes": 1,
        "note": "Would combine with the speaker already named Ben, who is in 1 "
        "other episode.",
    }
    assert real.json() == {
        "speaker": "Ben",
        "episodes": 1,
        "note": "Combined with the speaker already named Ben, who is in 1 other "
        "episode.",
    }
    assert renamed.json() == {"speaker": "Benjamin", "episodes": 2, "note": None}
    assert await _speakers(client, SCHEDULED, "second") == [
        "Speaker 1",
        "Benjamin",
        "Speaker 3",
    ]


@pytest.mark.asyncio
async def test_null_removes_a_name_and_a_small_voice_is_named_in_its_episode_alone(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A label without a voice print keeps its name to its episode; null unnames either kind."""
    first = await _episode(core, path_manager, SCHEDULED, "first")
    host = await _speaker_of(core, first, "v1")
    await _episode(core, path_manager, SCHEDULED, "later", (host, None), 2)

    producer = await _name(client, first, "Speaker 3", "Dan")
    await _name(client, first, "Speaker 1", "Nilay")
    named = await _speakers(client, SCHEDULED, "later")
    unnamed_host = await _name(client, first, "Nilay", None)
    unnamed_producer = await _name(client, first, "Dan", None)

    assert producer.json() == {"speaker": "Dan", "episodes": 1, "note": None}
    assert named == ["Nilay", "Speaker 2", "Speaker 3"]
    assert unnamed_host.json() == {"speaker": "Speaker 1", "episodes": 2, "note": None}
    assert unnamed_producer.json() == {
        "speaker": "Speaker 3",
        "episodes": 1,
        "note": None,
    }
    assert await _speakers(client, SCHEDULED, "first") == [
        "Speaker 1",
        "Speaker 2",
        "Speaker 3",
    ]


@pytest.mark.asyncio
async def test_a_small_voice_unnamed_with_its_speaker_can_be_named_again(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """Unnaming a speaker frees the small labels it named, so the editor can name them."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    await _name(client, first, "Speaker 1", "Nilay")
    await _name(client, first, "Speaker 3", "Nilay")
    await _name(client, first, "Nilay", None)

    edit = await edits.open(first)
    edit.name_speaker("Speaker 3", "Dan")
    await edit.commit(_edited(first))

    assert await _speakers(client, SCHEDULED, "first") == [
        "Speaker 1",
        "Speaker 2",
        "Dan",
    ]


@pytest.mark.asyncio
async def test_an_edit_naming_a_speaker_a_correction_combined_away_is_refused(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """Combined into another and that one unnamed, the label reads as it did; the edit is refused, not lost."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    second = await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _name(client, first, "Speaker 1", "Nilay")
    edit = await edits.open(second)
    edit.name_speaker("Speaker 2", "Dan")
    await _name(client, second, "Speaker 2", "Nilay")
    await _name(client, second, "Nilay", None)

    with pytest.raises(TranscriptChangedError):
        await edit.commit(_edited(second))

    assert await _speakers(client, SCHEDULED, "second") == [
        "Speaker 1",
        "Speaker 2",
        "Speaker 3",
    ]


@pytest.mark.asyncio
async def test_the_owners_corrections_reach_a_passage_the_editor_moved(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """A moved passage takes its new speaker's name and is fixed like any other words; shares count it there."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    ep = await _episode(core, path_manager, SCHEDULED, "ep")
    edit = await edits.open(ep)
    edit.move_passage(Passage("Producer note", "note", "Speaker 2"), _WHOLE)
    await edit.commit(_edited(ep))

    named = await _name(client, ep, "Speaker 2", "Mia")
    fixed = await client.post(
        f"/feeds/{SCHEDULED}/spellings",
        json={
            "download_id": "ep",
            "wrong": "Producer note",
            "right": "Producer's note",
        },
    )
    read = await _read(client, SCHEDULED, "ep")

    assert (named.status_code, fixed.status_code) == (200, 200)
    assert [s["speaker"] for s in read["sentences"]] == ["Speaker 1", "Mia"]
    assert read["sentences"][-1]["text"].endswith("it is good Producer's note.")
    assert read["speakers"] == [
        {"speaker": "Speaker 1", "share": 0.6},
        {"speaker": "Mia", "share": 0.4},
    ]


@pytest.mark.asyncio
async def test_name_speaker_refuses_in_one_sentence(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """An unknown speaker lists the episode's; captions name nobody; a label is no name."""
    first = await _episode(core, path_manager, SCHEDULED, "first")
    await _name(client, first, "Speaker 1", "David Pierce")
    captioned = await store_captions(
        DownloadDatabase(core),
        path_manager,
        make_download(
            "captioned",
            DownloadStatus.DOWNLOADED,
            "Captioned",
            datetime(2026, 11, 3, tzinfo=UTC),
        ),
        captions((0, 5, "Hello there.")),
    )

    unknown = await _name(client, first, "Speaker 9", "Mia Sato")
    source = await _name(client, captioned, "Speaker 1", "Mia Sato")
    label = await _name(client, first, "Speaker 2", "speaker 6")
    empty = await _name(client, first, "Speaker 2", "  ")

    assert (unknown.status_code, unknown.json()) == (
        409,
        {
            "error": "This episode has no speaker shown as Speaker 9. Its speakers "
            "are David Pierce, Speaker 2 and Speaker 3."
        },
    )
    assert source.json() == {
        "error": "This episode's transcript is the source's captions, which name "
        "no speakers."
    }
    assert label.status_code == 422
    assert (empty.status_code, empty.json()) == (
        422,
        {
            "error": "name cannot be an empty string. Give a name, or null to "
            "remove the speaker's name."
        },
    )


@pytest.mark.asyncio
async def test_name_speaker_refuses_a_speaker_the_editor_moved_every_word_away_from(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """A voice the episode no longer shows is not named, here or in the other episodes it is in."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    ep = await _episode(core, path_manager, SCHEDULED, "ep")
    guest = await _speaker_of(core, ep, "v2")
    await _episode(core, path_manager, SCHEDULED, "later", (None, guest), 2)
    edit = await edits.open(ep)
    moved = edit.move_passage(
        Passage(" ".join((_V2 * 4)[:34]), "good Producer", "Speaker 1"), _WHOLE
    )
    await edit.commit(_edited(ep))

    refused = await _name(client, ep, "Speaker 2", "Mia")

    assert moved.words == 39
    assert (refused.status_code, refused.json()) == (
        409,
        {
            "error": "This episode has no speaker shown as Speaker 2. Its speakers "
            "are Speaker 1 and Speaker 3."
        },
    )
    assert await _speakers(client, SCHEDULED, "later") == [
        "Speaker 1",
        "Speaker 2",
        "Speaker 3",
    ]


@pytest.mark.asyncio
async def test_fix_spelling_in_one_episode_reads_what_its_earlier_fixes_left(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """An episode's fix applies after its others, to it alone; words it lacks are refused."""
    await _episode(core, path_manager, SCHEDULED, "first")
    await _episode(core, path_manager, SCHEDULED, "second", day=2)

    dry = await _fix(
        client,
        SCHEDULED,
        download_id="first",
        wrong="peace  go",
        right="Pisco",
        dry_run=True,
    )
    unchanged = await _text(client, SCHEDULED, "first")
    real = await _fix(
        client, SCHEDULED, download_id="first", wrong="peace  go", right="Pisco"
    )
    after = await _fix(
        client,
        SCHEDULED,
        download_id="first",
        wrong="Pisco is here",
        right="Pisco is there",
    )
    missing = await _fix(
        client, SCHEDULED, download_id="first", wrong="Tamago and Wi", right="x"
    )

    assert dry.json() == real.json()
    assert real.json()["places"] == 5
    assert real.json()["episodes"] == 1
    assert real.json()["contexts"][0] == "I am Nilay and Pisco is here with Hassan"
    assert len(real.json()["contexts"]) == 5
    assert "Peace go" in unchanged
    assert after.json()["places"] == 4
    assert "Pisco is there with Hassan" in await _text(client, SCHEDULED, "first")
    assert "Peace go" in await _text(client, SCHEDULED, "second")
    assert (missing.status_code, missing.json()) == (
        409,
        {
            "error": '"Tamago and Wi" is not in this episode\'s transcript, so '
            "nothing changed."
        },
    )


@pytest.mark.asyncio
async def test_fix_spelling_for_the_podcast_reaches_its_old_and_new_episodes_alone(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A dry run shows places in several episodes, as they will read, and writes nothing; the real fix is remembered."""
    await _episode(core, path_manager, SCHEDULED, "first")
    await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _episode(core, path_manager, MANUAL, "elsewhere")
    await _fix(client, SCHEDULED, download_id="second", wrong="today", right="now")

    dry = await _fix(client, SCHEDULED, wrong="Hassan", right="Hasan", dry_run=True)
    listed_after_dry = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()
    real = await _fix(client, SCHEDULED, wrong="Hassan", right="Hasan")
    await _episode(core, path_manager, SCHEDULED, "newer", day=3)
    nothing_yet = await _fix(client, SCHEDULED, wrong="Vergecast", right="Vergecast")
    replaced = await _fix(client, SCHEDULED, wrong="hassan", right="Hasan Piker")
    listed = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()

    assert dry.json() == real.json()
    assert (real.json()["places"], real.json()["episodes"]) == (14, 2)
    contexts = real.json()["contexts"]
    assert len(contexts) == 5
    assert {"Hasan now" in contexts[0], "Hasan now" in contexts[1]} == {True, False}
    assert any("Hasan today" in context for context in contexts[:2])
    assert listed_after_dry["total"] == 0
    assert (nothing_yet.json()["places"], nothing_yet.json()["episodes"]) == (0, 0)
    assert replaced.json()["episodes"] == 3
    assert [
        (s["wrong"], s["right"], s["download_id"]) for s in listed["spellings"]
    ] == [
        ("hassan", "Hasan Piker", None),
        ("Vergecast", "Vergecast", None),
    ]
    assert "with Hasan Piker today" in await _text(client, SCHEDULED, "newer")
    assert "with Hassan today" in await _text(client, MANUAL, "elsewhere")


@pytest.mark.asyncio
async def test_a_removed_spelling_reverts_everywhere_and_the_editor_cannot_bring_it_back(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """The editor's fix of a removed spelling stays in its episode; fix_spelling sets it again."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    second = await _episode(core, path_manager, SCHEDULED, "second", day=2)
    edit = await edits.open(first)
    edit.fix_spelling([SpellingFix("Hassan", "Hasan", remember=True)])
    await edit.commit(_edited(first))
    remembered = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()

    removed = await client.delete(
        f"/feeds/{SCHEDULED}/spellings", params={"wrong": "hassan"}
    )
    again = await client.delete(
        f"/feeds/{SCHEDULED}/spellings", params={"wrong": "hassan"}
    )
    reverted = [await _text(client, SCHEDULED, ep) for ep in ("first", "second")]
    redo = await edits.open(second)
    redo.fix_spelling([SpellingFix("Hassan", "Hasan", remember=True)])
    await redo.commit(_edited(second))
    after_edit = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()
    first_after_edit = await _text(client, SCHEDULED, "first")
    set_again = await _fix(client, SCHEDULED, wrong="Hassan", right="Hasan")

    assert [s["download_id"] for s in remembered["spellings"]] == ["first"]
    assert removed.json() == {"wrong": "Hassan", "right": "Hasan", "episodes": 2}
    assert again.json() == {"error": 'This podcast remembers no spelling for "hassan".'}
    assert all("Hassan" in text and "Hasan " not in text for text in reverted)
    assert after_edit["total"] == 0
    assert "with Hasan today" in await _text(client, SCHEDULED, "second")
    assert "with Hassan today" in first_after_edit
    assert set_again.json()["episodes"] == 2
    assert "with Hasan today" in await _text(client, SCHEDULED, "first")


@pytest.mark.asyncio
async def test_an_edit_cannot_remember_a_spelling_removed_while_it_ran(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """Set and removed during a run, the spelling reads the same, yet the run's commit is refused."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    edit = await edits.open(first)
    edit.fix_spelling([SpellingFix("Hassan", "Hasan", remember=True)])
    await _fix(client, SCHEDULED, wrong="Hassan", right="Hasan")
    await client.delete(f"/feeds/{SCHEDULED}/spellings", params={"wrong": "Hassan"})

    with pytest.raises(TranscriptChangedError):
        await edit.commit(_edited(first))

    assert (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()["total"] == 0
    assert "with Hassan today" in await _text(client, SCHEDULED, "first")


@pytest.mark.asyncio
async def test_the_editor_cannot_remember_a_removed_spelling_spaced_differently(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """The editor's wrong side is matched as words, so extra spaces do not dodge a removal."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _fix(client, SCHEDULED, wrong="Peace go", right="Pisco")
    await client.delete(f"/feeds/{SCHEDULED}/spellings", params={"wrong": "Peace go"})

    edit = await edits.open(first)
    edit.fix_spelling([SpellingFix("Peace  go", "Pisco", remember=True)])
    await edit.commit(_edited(first))

    assert (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()["total"] == 0
    assert "and Pisco is here" in await _text(client, SCHEDULED, "first")
    assert "and Peace go is here" in await _text(client, SCHEDULED, "second")


@pytest.mark.asyncio
async def test_a_spelling_the_editor_remembers_leaves_an_owners_fix_of_another_episode(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """The owner fixed Hassan in one episode; the editor remembering it from another changes every episode but that one."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    second = await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _episode(core, path_manager, SCHEDULED, "third", day=3)
    await _fix(
        client, SCHEDULED, download_id="first", wrong="Hassan", right="Hasan Piker"
    )

    edit = await edits.open(second)
    edit.fix_spelling([SpellingFix("Hassan", "Hasan", remember=True)])
    await edit.commit(_edited(second))

    assert "with Hasan Piker today" in await _text(client, SCHEDULED, first.id)
    assert "with Hasan today" in await _text(client, SCHEDULED, "third")
    listed = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()
    assert [(s["wrong"], s["download_id"]) for s in listed["spellings"]] == [
        ("Hassan", "second")
    ]


@pytest.mark.asyncio
async def test_wrong_sides_that_match_the_same_words_are_one_spelling(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """Case is compared as rendering folds it, beyond ASCII and final sigma included, everywhere."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    await _fix(client, SCHEDULED, wrong="Éva", right="Eva")
    await _fix(client, SCHEDULED, wrong="κόσμος", right="cosmos")

    removed = await client.delete(
        f"/feeds/{SCHEDULED}/spellings", params={"wrong": "éva"}
    )
    await client.delete(f"/feeds/{SCHEDULED}/spellings", params={"wrong": "κόσμος"})
    edit = await edits.open(first)
    edit.fix_spelling([SpellingFix("Hassan", "κόσμοσ", remember=False)])
    edit.fix_spelling([SpellingFix("κόσμοσ", "Kosmos", remember=True)])
    await edit.commit(_edited(first))

    assert removed.json() == {"wrong": "Éva", "right": "Eva", "episodes": 0}
    assert (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()["total"] == 0
    assert "with Kosmos today" in await _text(client, SCHEDULED, "first")


@pytest.mark.asyncio
async def test_a_podcast_wide_change_it_cannot_count_is_not_made(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """An unreadable transcript fails the call before it commits, so a retry finds what it left."""
    await _episode(core, path_manager, SCHEDULED, "first")
    await _episode(core, path_manager, SCHEDULED, "second", day=2)
    await _fix(client, SCHEDULED, wrong="Peace go", right="Pisco")
    path_manager.raw_transcript_path(SCHEDULED, "second").write_text("{")

    with pytest.raises(ValueError):
        await _fix(client, SCHEDULED, wrong="Hassan", right="Hasan")
    with pytest.raises(ValueError):
        await client.delete(
            f"/feeds/{SCHEDULED}/spellings", params={"wrong": "Peace go"}
        )

    listed = (await client.get(f"/feeds/{SCHEDULED}/spellings")).json()
    assert [(s["wrong"], s["right"]) for s in listed["spellings"]] == [
        ("Peace go", "Pisco")
    ]


@pytest.mark.asyncio
async def test_a_spelling_for_a_feed_removed_meanwhile_is_not_written(
    core: SqlalchemyCore,
) -> None:
    """The feed is read inside the write, so a purge just before it leaves no spelling behind."""
    layer_db = LayerDatabase(core)

    async def measure(change: FeedLayers) -> int:
        return len(change.downloads)

    with pytest.raises(FeedNotFoundError):
        await layer_db.remember_spelling(
            "purged", Spelling("Hassan", "Hasan", by_owner=True), False, measure
        )

    assert await layer_db.list_spellings("purged", None) == ([], 0)


@pytest.mark.asyncio
async def test_a_feed_that_remembers_nothing_applies_a_spelling_in_its_own_episode_alone(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """With remember_spellings off, remembered spellings stop reaching other episodes until it is on again."""
    edits = TranscriptEdits(LayerDatabase(core), transcript_index, path_manager)
    first = await _episode(core, path_manager, SCHEDULED, "first")
    await _episode(core, path_manager, SCHEDULED, "second", day=2)
    edit = await edits.open(first)
    edit.fix_spelling([SpellingFix("Hassan", "Hasan", remember=True)])
    await edit.commit(_edited(first))

    await _remember(core, False)
    refused = await _fix(client, SCHEDULED, wrong="Nilay", right="Nilay Patel")
    off = [await _text(client, SCHEDULED, ep) for ep in ("first", "second")]
    await _remember(core, True)

    assert refused.json() == {
        "error": "This feed does not remember spellings. Give a download_id to fix "
        "one episode."
    }
    assert "with Hasan today" in off[0]
    assert "with Hassan today" in off[1]
    assert "with Hasan today" in await _text(client, SCHEDULED, "second")
