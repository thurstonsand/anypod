# pyright: reportPrivateUsage=false

"""Tests for the editor queue: one run of the editor per transcribed episode, its tools, and its record.

The model is Pydantic AI's ``FunctionModel``, put in place with
``EDITOR.override``; everything else, from the database to the rendered
transcript, is real.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.downloads import seed_download
from helpers.model_script import Script
from helpers.voices import recognised_as, voiceprint
from pydantic_ai import models
from pydantic_ai.exceptions import (
    ModelConnectionError,
    ModelNotFoundError,
    ModelTimeoutError,
)
from pydantic_ai.messages import (
    FinishReason,
    ModelRequest,
    ModelResponse,
    ModelResponsePart,
    TextPart,
    ThinkingPart,
    ToolCallPart,
    UserPromptPart,
)
import pytest
import pytest_asyncio

from anypod.config import ConfigStore, FeedConfig
from anypod.config.types import Editor, EditorModel, EditorProvider
from anypod.data_coordinator import DataCoordinator
from anypod.db import (
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    events,
)
from anypod.db.layer_db import EpisodeVoice
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Chapter,
    Download,
    DownloadStatus,
    Event,
    EventType,
    Feed,
    SourceType,
    Spelling,
)
from anypod.editor import agent
from anypod.editor.agent import EDITOR
from anypod.editor.limits import PART_REQUEST_LIMIT
from anypod.editor.prompt import SYSTEM_PROMPT
from anypod.editor.queue import EditorQueue
from anypod.path_manager import PathManager
from anypod.transcripts import TranscriptStore
from anypod.transcripts.edit import TranscriptEdits
from anypod.transcripts.index import TranscriptIndex
from anypod.transcripts.raw import RawTranscript, RawTurn, RawVoice, RawWord
from anypod.transcripts.voices import encode

FEED = "decoder"
SOL = Editor(model=EditorModel(EditorProvider.OPENAI, "gpt-test"))

# v1 says 15 words, v2 8 and v3 2: 60 %, 32 % and 8 %.
_CONVERSATION = [
    ("v1", "Welcome back to Decoder. I am Nilay. My guest is Peace go."),
    ("v2", "Thanks Nilay. Glad to be here with Hassan."),
    ("v1", "Hassan says hello."),
    ("v3", "Ad break."),
]

_FIRST_MESSAGE = """\
Podcast: Decoder
Podcast description: Big ideas from tech.
Episode: Ep (2026-11-01)
Uploaded by: Nilay Patel
Episode description:
With Pisco.

Names this podcast has used before: none

Speaker labels:
- Speaker 1: 60 % of the words, not recognised
- Speaker 2: 32 % of the words, not recognised
- Speaker 3: 8 % of the words, not recognised

Transcript: 25 words in 1 part, sent one at a time. "Speaker ?" marks words the \
diarizer gave to nobody.

Part 1 of 1.
[0:00:00] Speaker 1: Welcome back to Decoder. I am Nilay. My guest is Peace go.
[0:00:06] Speaker 2: Thanks Nilay. Glad to be here with Hassan.
[0:00:10] Speaker 1: Hassan says hello.
[0:00:11] Speaker 3: Ad break."""


_FIX_SPELLING_DESCRIPTION = (
    "Replaces misspellings everywhere they appear in this episode, as whole words, "
    "ignoring case. Returns how many places each one changed, with the first in "
    "context."
)
_FIX_SPELLING_PARAMETERS = {
    "type": "object",
    "properties": {
        "fixes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "wrong": {
                        "type": "string",
                        "description": "The misspelling, copied exactly from the "
                        "transcript, with enough words that it cannot match correct "
                        "text.",
                    },
                    "right": {"type": "string"},
                    "remember": {
                        "type": "boolean",
                        "description": "`true` when these words are wrong wherever "
                        "this podcast says them, such as a host's mangled name. They "
                        "are then replaced in all of its episodes, ignoring case. "
                        "`false` when they could be right in another episode, as "
                        "ordinary words (`in and out`) or another real person's name "
                        "(`Suzanne Collins`) could.",
                    },
                },
                "required": ["wrong", "right", "remember"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["fixes"],
    "additionalProperties": False,
}
_MOVE_PARAMETERS = {
    "type": "object",
    "properties": {
        "moves": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "first_words": {
                        "type": "string",
                        "description": "The passage's first words, copied exactly from "
                        "the transcript, enough of them to occur only once.",
                    },
                    "last_words": {
                        "type": "string",
                        "description": "Its last words, copied exactly from the same "
                        "line or a later one.",
                    },
                    "label": {
                        "type": "string",
                        "description": "The label that says it, such as `Speaker 2`.",
                    },
                },
                "required": ["first_words", "last_words", "label"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["moves"],
    "additionalProperties": False,
}
_NAME_PARAMETERS = {
    "type": "object",
    "properties": {
        "label": {"type": "string", "description": "Such as `Speaker 2`."},
        "name": {"type": "string"},
        "quote": {
            "type": "string",
            "description": "The words the name rests on, copied exactly from one "
            "place in the transcript or the descriptions.",
        },
    },
    "required": ["label", "name", "quote"],
    "additionalProperties": False,
}


def _raw(conversation: Sequence[tuple[str, str]] = _CONVERSATION) -> RawTranscript:
    words: list[RawWord] = []
    turns: list[RawTurn] = []
    for label, text in conversation:
        start = len(words) * 0.5
        for token in text.split():
            at = len(words) * 0.5
            words.append(RawWord(start=at, end=at + 0.4, text=token))
        turns.append(RawTurn(start=start, end=len(words) * 0.5 - 0.05, label=label))
    return RawTranscript(
        version=1,
        duration=60.0,
        models={"transcriber": "test"},
        words=words,
        turns=turns,
        voices=[
            RawVoice(
                label=label,
                words=sum(
                    len(text.split()) for said, text in conversation if said == label
                ),
                voiceprint=voiceprint(*direction),
            )
            for label, direction in (("v1", (1.0, 0.0)), ("v2", (0.0, 1.0)))
        ],
    )


@pytest.fixture(autouse=True)
def no_real_models(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Refuse any request to a real provider, and give the server keys that reach none."""
    monkeypatch.setattr(models, "ALLOW_MODEL_REQUESTS", False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    yield


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with one podcast."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/decoder",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
            transcribe=True,
            title="Decoder",
            description="Big ideas from tech.",
        )
    )
    yield core
    await core.close()


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Paths under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


@pytest.fixture
def store(core: SqlalchemyCore, paths: PathManager) -> TranscriptStore:
    """Renders episodes with their layers."""
    return TranscriptStore(paths, LayerDatabase(core))


@pytest_asyncio.fixture
async def edits(
    tmp_path: Path, core: SqlalchemyCore, paths: PathManager, store: TranscriptStore
) -> AsyncGenerator[TranscriptEdits]:
    """Opens edits, with a search index that is stopped after the test."""
    index = TranscriptIndex(tmp_path / "index.db", store, DownloadDatabase(core))
    yield TranscriptEdits(LayerDatabase(core), index, paths)
    await index.shutdown()


@pytest.fixture
def config_store() -> ConfigStore:
    """A configuration whose editor is ``SOL``."""
    store = config_store_with_feeds({})
    store.settings.editor = SOL
    return store


def _queue(
    core: SqlalchemyCore,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    voices_recognised: asyncio.Event | None = None,
) -> EditorQueue:
    """The queue, with earlier voices already recognised unless ``voices_recognised`` says when."""
    if voices_recognised is None:
        voices_recognised = asyncio.Event()
        voices_recognised.set()
    data_coordinator = MagicMock(spec=DataCoordinator)
    data_coordinator.release_held = AsyncMock()
    return EditorQueue(
        DownloadDatabase(core),
        FeedDatabase(core),
        data_coordinator,
        edits,
        config_store,
        voices_recognised,
        poll_interval=timedelta(milliseconds=20),
    )


def _voices(
    raw: RawTranscript, speakers: tuple[int | None, int | None]
) -> list[EpisodeVoice]:
    return [
        EpisodeVoice(v.label, encode(v.voiceprint), speaker, None)
        for v, speaker in zip(raw.voices, speakers, strict=True)
    ]


async def _transcribe(
    core: SqlalchemyCore,
    paths: PathManager,
    download_id: str = "ep",
    speakers: tuple[int | None, int | None] = (None, None),
    recognised: bool = True,
    raw: RawTranscript | None = None,
) -> Download:
    """Store an episode as anypod transcribed it, again if it was before.

    Its v1 and v2 take the given known speakers, or new unnamed ones; without
    ``recognised``, none are stored, as before voices were recognised.
    """
    download_db = DownloadDatabase(core)
    if not await download_db.get_downloads_by_ids(FEED, [download_id]):
        await seed_download(
            download_db,
            make_download(
                download_id,
                DownloadStatus.DOWNLOADED,
                "Ep",
                datetime(2026, 11, 1, tzinfo=UTC),
                FEED,
            ).model_copy(
                update={"description": "With Pisco.", "uploader": "Nilay Patel"}
            ),
        )
    raw = _raw() if raw is None else raw
    path = paths.raw_transcript_path(FEED, download_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    await download_db.queue_transcriptions(FEED, [download_id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=25,
        speakers=3,
        recognise=recognised_as(_voices(raw, speakers) if recognised else []),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(FEED, download_id)


def _prompts(script: Script) -> list[str]:
    """Every message the model was sent other than tools' replies, in order."""
    return [
        str(part.content)
        for message in script.requests[-1]
        if isinstance(message, ModelRequest)
        for part in message.parts
        if isinstance(part, UserPromptPart)
    ]


def _fix(*fixes: tuple[str, str, bool]) -> ToolCallPart:
    return ToolCallPart(
        "fix_spelling",
        {
            "fixes": [
                {"wrong": wrong, "right": right, "remember": remember}
                for wrong, right, remember in fixes
            ]
        },
    )


def _name(label: str, name: str, quote: str) -> ToolCallPart:
    return ToolCallPart("name_speaker", {"label": label, "name": name, "quote": quote})


def _move(*moves: tuple[str, str, str]) -> ToolCallPart:
    return ToolCallPart(
        "move_passage",
        {
            "moves": [
                {"first_words": first, "last_words": last, "label": label}
                for first, last, label in moves
            ]
        },
    )


async def _events(core: SqlalchemyCore, event_type: EventType) -> list[Event]:
    events, _ = await EventDatabase(core).list_events(
        feed_id=FEED,
        download_id=None,
        run_id=None,
        query=None,
        types=[event_type],
        since=None,
        until=None,
        limit=10,
    )
    return events


async def _drain(queue: EditorQueue) -> None:
    """Edit every episode that waits, as the running queue would."""
    while await queue._step():
        pass


async def _text(store: TranscriptStore, download: Download) -> str:
    return " ".join(s.text for s in (await store.load(download)).sentences)


@pytest.mark.asyncio
async def test_an_edit_reads_the_episode_fixes_names_and_is_recorded(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """The model gets the contract's prompt, tools and replies; readers get its edit.

    Its metric event counts what it did, without the model's closing note.
    """
    ep = await _transcribe(core, paths)
    script = Script(
        [
            _fix(
                ("Peace go", "Pisco", False),
                ("Hassan", "Hasan", True),
                ("Buddijic", "Budijic", False),
            ),
            _name("Speaker 1", "Nilay Patel", "I am Nilay"),
            _name("Speaker 2", "Pisco", "Pisco is my guest"),
        ],
        [
            _name("Speaker 2", "Pisco", "My guest is Pisco"),
            _name("Speaker 3", "Speaker 6", "Ad break"),
            _name("Speaker 3", "Nilay Patel", "ad break"),
        ],
        [
            _move(
                ("Hasan says", "hello", "Speaker 2"),
                ("hasan SAYS", "Hello", "Speaker 2"),
                ("Hasan says", "hello", "Speaker 9"),
                ("Nilay", "Hasan", "Speaker 2"),
                ("the tariff schedule", "end", "Speaker 2"),
                ("Glad to be", "Welcome", "Speaker 1"),
            )
        ],
        [TextPart("Next.")],
        [TextPart("None are left unnamed.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert _prompts(script) == [
        _FIRST_MESSAGE,
        "The transcript has ended. When nothing is left to fix, reply with your "
        "closing sentence.",
    ]
    assert script.info[0].instructions == SYSTEM_PROMPT
    assert [
        (t.name, t.description, t.parameters_json_schema)
        for t in script.info[0].function_tools
    ] == [
        ("fix_spelling", _FIX_SPELLING_DESCRIPTION, _FIX_SPELLING_PARAMETERS),
        ("name_speaker", "Names one speaker label in this episode.", _NAME_PARAMETERS),
        (
            "move_passage",
            "Gives passages of this episode to another speaker label, for words the "
            "diarizer put under the wrong one.",
            _MOVE_PARAMETERS,
        ),
    ]
    assert script.replies() == [
        '"Peace go" -> "Pisco": 1 place, in "...Nilay. My guest is Pisco. Thanks '
        'Nilay. Glad to..."\n'
        '"Hassan" -> "Hasan": 2 places, the first in "...to be here with Hasan. '
        'Hasan says hello. Ad..."\n'
        '"Buddijic": not in the transcript, nothing changed.',
        "Speaker 1 is Nilay Patel.",
        "Not named: those words are not in the transcript or the descriptions as "
        "one passage. Copy the quote from one place.",
        "Speaker 2 is Pisco.",
        'Not named: "Speaker 6" is a label, not a name.',
        "Speaker 3 is Nilay Patel, the same person as Speaker 1.",
        "Moved 3 words, 0:00:10 to 0:00:11, to Speaker 2.\n"
        "Not moved: those words are already under Speaker 2.\n"
        "Not moved: this episode has no Speaker 9.\n"
        'Not moved: "Nilay" occurs 2 times; copy more of its words.\n'
        'Not moved: "the tariff schedule" is not in the transcript.\n'
        'Not moved: "Welcome" is not within 400 words after "Glad to be".',
    ]
    edited = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert [(e.summary, e.detail) for e in edited] == [
        (
            "Fixed 2 spellings, 1 of them remembered for this podcast, named 3 "
            "speakers and moved 1 passage to another speaker. None are left unnamed.",
            {
                "model": "openai:gpt-test",
                "requests": 5,
                "stopped": False,
                "spellings_fixed": 2,
                "spellings_remembered": 1,
                "speakers_named": 3,
                "speakers_unnamed": 0,
                "passages_moved": 1,
                "note": "None are left unnamed.",
            },
        )
    ]
    _, in_file = metric_events()
    [metric] = [e for e in in_file if e["event"] == "transcript_edit"]
    assert (metric["outcome"], metric["requests"], metric["passages_moved"]) == (
        "ok",
        5,
        1,
    )
    assert "left unnamed" not in json.dumps(in_file)
    assert await _text(store, ep) == (
        "Welcome back to Decoder. I am Nilay. My guest is Pisco. Thanks Nilay. "
        "Glad to be here with Hasan. Hasan says hello. Ad break."
    )
    assert [(s.speaker, s.text) for s in (await store.load(ep)).sentences][-3:] == [
        ("Pisco", "Glad to be here with Hasan."),
        ("Pisco", "Hasan says hello."),
        ("Nilay Patel", "Ad break."),
    ]
    assert await DownloadDatabase(core).next_for_editor() is None


@pytest.mark.asyncio
async def test_a_long_transcript_is_sent_part_by_part_as_it_reads_by_then(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """Parts end at a sentence, a short last one joins the part before, each part shows earlier fixes, and the limit counts one part's requests."""
    # 650 sentences of 10 words: parts after 3,000 and 6,000 words, the last 500 joined.
    conversation = [
        (
            "v1" if i % 2 == 0 else "v2",
            ("Peace go" if i in (1, 400) else "We said")
            + f" sentence {i} with a few more words here.",
        )
        for i in range(650)
    ]
    ep = await _transcribe(core, paths, raw=_raw(conversation))
    script = Script(
        [_fix(("Peace go", "Pisco", False))],
        *[[_fix(("Peace go", "Pisco", False))]] * (PART_REQUEST_LIMIT - 2),
        [TextPart('Next.】【 lou We should user said reply "Next."')],
        [TextPart("Next.")],
        [TextPart("All labels are unnamed: nobody is named.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    first, second, closing = _prompts(script)
    part_one = first.split("\n\n")[-1].splitlines()
    part_two = second.splitlines()
    assert (
        'Transcript: 6,500 words in 2 parts, sent one at a time. "Speaker ?" marks '
        "words the diarizer gave to nobody."
    ) in first
    assert (part_one[0], part_one[1], part_one[-1]) == (
        "Part 1 of 2.",
        "[0:00:00] Speaker 1: We said sentence 0 with a few more words here.",
        "[0:24:55] Speaker 2: We said sentence 299 with a few more words here.",
    )
    assert (part_two[0], part_two[1], part_two[-1]) == (
        "Part 2 of 2.",
        "[0:25:00] Speaker 1: We said sentence 300 with a few more words here.",
        "[0:54:05] Speaker 2: We said sentence 649 with a few more words here.",
    )
    assert "Speaker 1: Pisco sentence 400 with a few more words here." in second
    assert closing.startswith("The transcript has ended.")
    [edited] = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert (edited.detail["requests"], edited.detail["stopped"]) == (12, False)
    assert edited.detail["note"] == "All labels are unnamed: nobody is named."
    assert "Pisco sentence 1 " in await _text(store, ep)


@pytest.mark.asyncio
async def test_the_part_being_read_settles_which_of_a_repeated_passage_moves(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """A cold open repeats a line of part 2: moved there, it is that one; twice in the part, it is refused; the closing reads the last part."""
    cold_open = "Do you think Claude is conscious? I have no idea."
    twice = "The strategy is to pick one temporary bad guy now."
    conversation = [
        (
            "v1" if i % 2 == 0 else "v2",
            cold_open
            if i in (2, 500)
            else twice
            if i in (401, 411)
            else f"We said sentence {i} with a few more words here.",
        )
        for i in range(650)
    ]
    ep = await _transcribe(core, paths, raw=_raw(conversation))
    script = Script(
        [TextPart("Next.")],
        [
            _move(
                (
                    "Do you think Claude is conscious? I have no idea.",
                    "idea.",
                    "Speaker 2",
                ),
                ("The strategy is to pick one temporary bad guy", "now.", "Speaker 1"),
            )
        ],
        [TextPart("Next.")],
        [_move(("Do you think Claude is conscious?", "idea.", "Speaker 2"))],
        [TextPart("All labels are unnamed: nobody is named.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    said = [(s.speaker, s.text) for s in (await store.load(ep)).sentences]
    assert script.replies() == [
        "Moved 10 words, 0:41:40 to 0:41:44, to Speaker 2.\n"
        'Not moved: "The strategy is to pick one temporary bad guy" occurs 2 times; '
        "copy more of its words.",
        "Not moved: those words are already under Speaker 2.",
    ]
    assert [s for s in said if s[1] == "Do you think Claude is conscious?"] == [
        ("Speaker 1", "Do you think Claude is conscious?"),
        ("Speaker 2", "Do you think Claude is conscious?"),
    ]
    assert [s for s in said if s[1] == twice] == [("Speaker 2", twice)] * 2


@pytest.mark.asyncio
async def test_the_editor_names_a_label_again_but_not_one_the_owner_named(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """A name the editor gave is replaced when a later part shows it wrong; the owner's name stays."""
    ep = await _transcribe(core, paths)
    assert ep.transcribed_at is not None
    await LayerDatabase(core).name_speaker(
        FEED,
        "ep",
        ep.transcribed_at,
        lambda _: {"v1": "Speaker 1", "v2": "Speaker 2", "v3": "Speaker 3"},
        "Speaker 3",
        "Mia",
        dry_run=False,
    )
    script = Script(
        [
            _name("Speaker 2", "Hassan", "here with Hassan"),
            _name("Speaker 2", "Pisco", "My guest is Peace go"),
            _name("Speaker 3", "Dan", "Ad break"),
        ],
        [TextPart("Next.")],
        [TextPart("Speaker 1 is unnamed.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert script.replies() == [
        "Speaker 2 is Hassan.",
        "Speaker 2 is now Pisco, not Hassan.",
        "Not named: the owner named Speaker 3 as Mia.",
    ]
    assert [s.speaker for s in (await store.load(ep)).sentences] == [
        "Speaker 1",
        "Speaker 1",
        "Speaker 1",
        "Pisco",
        "Pisco",
        "Speaker 1",
        "Mia",
    ]
    assert "Hassan" not in (await edits.open(ep)).view().names_used


@pytest.mark.asyncio
async def test_a_fix_with_an_empty_right_is_refused_and_the_rest_of_its_batch_applied(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """An empty right side would delete every match; that fix alone is refused."""
    ep = await _transcribe(core, paths)
    script = Script(
        [
            _fix(
                ("Hassan", "", True),
                ("Peace go", "Pisco", False),
                ("Nilay", "  ", False),
            )
        ],
        [TextPart("Done.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert script.replies() == [
        '"Hassan": right is empty, nothing changed.\n'
        '"Peace go" -> "Pisco": 1 place, in "...Nilay. My guest is Pisco. Thanks '
        'Nilay. Glad to..."\n'
        '"Nilay": right is empty, nothing changed.'
    ]
    assert await _text(store, ep) == (
        "Welcome back to Decoder. I am Nilay. My guest is Pisco. Thanks Nilay. "
        "Glad to be here with Hassan. Hassan says hello. Ad break."
    )
    [edited] = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert (
        edited.detail["spellings_fixed"],
        edited.detail["spellings_remembered"],
    ) == (
        1,
        0,
    )


@pytest.mark.asyncio
async def test_a_quote_must_be_in_one_source_not_across_two(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """The transcript, each title, each description and the uploader are checked apart, so no quote spans two."""
    await _transcribe(core, paths)
    script = Script(
        [
            _name("Speaker 2", "Pisco", "Ad break. Decoder"),
            _name("Speaker 2", "Pisco", "from tech. Ep"),
            _name("Speaker 2", "Pisco", "Ep. With Pisco"),
            _name("Speaker 1", "Nilay Patel", "With Pisco. Nilay Patel"),
            _name("Speaker 2", "Pisco", "With Pisco"),
            _name("Speaker 1", "Nilay Patel", "Uploaded by: Nilay Patel"),
        ],
        [TextPart("Done.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    refused = (
        "Not named: those words are not in the transcript or the descriptions as "
        "one passage. Copy the quote from one place."
    )
    assert script.replies() == [
        refused,
        refused,
        refused,
        refused,
        "Speaker 2 is Pisco.",
        "Speaker 1 is Nilay Patel.",
    ]


@pytest.mark.asyncio
async def test_the_next_episode_opens_with_the_names_and_spellings_the_last_one_taught(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """Remembered spellings arrive applied, a known voice arrives recognised, and keeps its name."""
    await _transcribe(core, paths)
    teach = Script(
        [
            _fix(("Hassan", "Hasan", True)),
            _name("Speaker 1", "Nilay Patel", "I am Nilay"),
            _name("Speaker 2", "Pisco", "My guest is Peace go"),
        ],
        [TextPart("Speaker 3 is an advert.")],
    )
    with EDITOR.override(model=teach.model):
        await _drain(_queue(core, edits, config_store))
    ep = await DownloadDatabase(core).get_download_by_id(FEED, "ep")
    nilay = (await LayerDatabase(core).episode_speakers(FEED, ep.id)).printed["v1"][0]
    await _transcribe(core, paths, "ep2", speakers=(nilay, None))
    learn = Script(
        [_name("Speaker 1", "Nilay", "I am Nilay")], [TextPart("Speaker 2 is new.")]
    )

    with EDITOR.override(model=learn.model):
        await _drain(_queue(core, edits, config_store))

    first = learn.requests[0][0]
    assert isinstance(first, ModelRequest)
    prompt = next(p.content for p in first.parts if isinstance(p, UserPromptPart))
    assert isinstance(prompt, str)
    assert prompt.split("\n")[7:13] == [
        "Names this podcast has used before: Nilay Patel, Hasan, Pisco",
        "",
        "Speaker labels:",
        "- Speaker 1: 60 % of the words, recognised by voice as Nilay Patel",
        "- Speaker 2: 32 % of the words, not recognised",
        "- Speaker 3: 8 % of the words, not recognised",
    ]
    assert "[0:00:06] Speaker 2: Thanks Nilay. Glad to be here with Hasan." in prompt
    assert learn.replies() == [
        "Not named: Speaker 1 is recognised by voice as Nilay Patel."
    ]


@pytest.mark.asyncio
async def test_an_episode_is_edited_once_per_transcription(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """Another model does not edit it again; a new transcript of it does."""
    await _transcribe(core, paths)
    script = Script([TextPart("Done.")])
    queue = _queue(core, edits, config_store)

    with EDITOR.override(model=script.model):
        await _drain(queue)
        config_store.settings.editor = Editor(
            model=EditorModel(EditorProvider.ANTHROPIC, "claude-test")
        )
        await _drain(queue)
        edited_once = len(script.requests)
        await _transcribe(core, paths)
        await _drain(queue)

    assert edited_once == 2
    assert [
        e.detail["model"] for e in await _events(core, EventType.TRANSCRIPT_EDITED)
    ] == ["anthropic:claude-test", "openai:gpt-test"]


@pytest.mark.asyncio
async def test_an_episode_queued_to_be_transcribed_again_waits_for_its_new_transcript(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """The transcript a redo is about to replace is not edited."""
    await _transcribe(core, paths)
    await DownloadDatabase(core).queue_transcriptions(FEED, ["ep"])
    script = Script([TextPart("Done.")])
    queue = _queue(core, edits, config_store)

    with EDITOR.override(model=script.model):
        await _drain(queue)
        before_redo = len(script.requests)
        await _transcribe(core, paths)
        await _drain(queue)

    assert before_redo == 0
    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 1


@pytest.mark.asyncio
async def test_the_editor_starts_once_earlier_voices_are_recognised(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """An episode transcribed before speakers existed is edited after its voices are stored, not failed."""
    await _transcribe(core, paths, recognised=False)
    voices_recognised = asyncio.Event()
    script = Script([TextPart("Done.")])

    with EDITOR.override(model=script.model):
        task = asyncio.create_task(
            _queue(core, edits, config_store, voices_recognised).run()
        )
        await asyncio.sleep(0.2)
        before_backfill = len(script.requests)
        await LayerDatabase(core).record_voices(
            FEED, "ep", recognised_as(_voices(_raw(), (None, None)))
        )
        voices_recognised.set()
        async with asyncio.timeout(10):
            while not await _events(core, EventType.TRANSCRIPT_EDITED):
                await asyncio.sleep(0.02)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert before_backfill == 0
    assert await _events(core, EventType.TRANSCRIPT_EDIT_FAILED) == []


@pytest.mark.asyncio
async def test_an_episode_without_voice_prints_is_edited(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """A transcript whose voices were all too short for a print still has spellings to fix."""
    path = paths.raw_transcript_path(FEED, "ep")
    await _transcribe(core, paths, recognised=False)
    path.write_text(_raw().model_copy(update={"voices": []}).model_dump_json())
    script = Script([_fix(("Peace go", "Pisco", False))], [TextPart("Done.")])

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    ep = await DownloadDatabase(core).get_download_by_id(FEED, "ep")
    assert "Pisco." in await _text(store, ep)
    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 1


@pytest.mark.asyncio
async def test_a_run_stopped_at_the_request_limit_keeps_what_it_did(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """A model that never stops calling tools on a part is stopped at 10 requests; its fixes stand, the last request's too."""
    ep = await _transcribe(core, paths)
    script = Script(
        *[[_fix(("Peace go", "Pisco", False))]] * (PART_REQUEST_LIMIT - 1),
        [_fix(("Hassan", "Hasan", False))],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert len(script.requests) == PART_REQUEST_LIMIT == 10
    [edited] = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert edited.summary == (
        "Fixed 2 spellings, named no speakers and moved no passages. "
        "The editor was stopped after 10 requests on one part."
    )
    assert (edited.detail["requests"], edited.detail["stopped"]) == (10, True)
    assert edited.detail["note"] is None
    text = await _text(store, ep)
    assert "My guest is Pisco." in text
    assert "Hasan says hello." in text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("finish_reason", "error"),
    [
        ("length", "the model's closing reply was cut off at its length limit."),
        (
            "content_filter",
            "the provider's content filter stopped the model's closing reply.",
        ),
    ],
)
async def test_a_closing_reply_cut_off_or_filtered_is_a_failed_run(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
    finish_reason: FinishReason,
    error: str,
) -> None:
    """The run did not end of the model's accord: nothing is written, and asking for the edit tries again; a part's reply so cut is not read."""
    ep = await _transcribe(core, paths)
    script = Script(
        [_fix(("Peace go", "Pisco", False))],
        ModelResponse(parts=[TextPart("Next. lou")], finish_reason=finish_reason),
        ModelResponse(parts=[TextPart("I named")], finish_reason=finish_reason),
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert _prompts(script)[-1].startswith("The transcript has ended.")
    [failed] = await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)
    assert failed.detail == {"model": "openai:gpt-test", "error": error}
    assert await _events(core, EventType.TRANSCRIPT_EDITED) == []
    assert "Peace go." in await _text(store, ep)

    await DownloadDatabase(core).queue_edits(FEED, [ep.id])
    with EDITOR.override(model=Script([TextPart("Done.")]).model):
        await _drain(_queue(core, edits, config_store))
    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 1


@pytest.mark.asyncio
async def test_a_failed_run_is_recorded_and_not_tried_again_by_a_restart_or_another_model(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """A failure is an event, and stands: a new queue, as at the next start, and a new model leave the episode alone."""
    await _transcribe(core, paths)

    async def missing() -> Sequence[ModelResponsePart]:
        raise ModelNotFoundError(model_name="gpt-test", message="not found")

    failing = Script(missing)
    queue = _queue(core, edits, config_store)
    with EDITOR.override(model=failing.model):
        await _drain(queue)
        await _drain(queue)

    working = Script([TextPart("None are left unnamed.")])
    with EDITOR.override(model=working.model):
        await _drain(_queue(core, edits, config_store))
        config_store.settings.editor = Editor(
            model=EditorModel(EditorProvider.ANTHROPIC, "claude-test")
        )
        await _drain(queue)

    [failed] = await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)
    assert failed.summary == (
        "The editor could not run: openai has no model named gpt-test. "
        "The transcript is published as transcribed."
    )
    assert failed.detail == {
        "model": "openai:gpt-test",
        "error": "openai has no model named gpt-test.",
    }
    assert len(failing.requests) == 1
    assert working.requests == []
    assert await _events(core, EventType.TRANSCRIPT_EDITED) == []


@pytest.mark.asyncio
async def test_asking_for_the_edit_edits_a_failed_or_edited_episode_then_its_chapters(
    core: SqlalchemyCore,
    paths: PathManager,
    store: TranscriptStore,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """``queue_edits`` puts a failed episode and an edited one back in the queue, and each edit that commits queues the chapters."""
    ep = await _transcribe(core, paths)
    download_db = DownloadDatabase(core)
    queue = _queue(core, edits, config_store)

    async def refused() -> Sequence[ModelResponsePart]:
        raise ModelNotFoundError(model_name="gpt-test", message="no credits")

    with EDITOR.override(model=Script(refused).model):
        await _drain(queue)
    taken = await download_db.next_for_chapters(editor_on=True)
    assert taken is not None
    assert await download_db.write_chapters(
        taken,
        [],
        failed=True,
        event=events.chapters_failed(taken, "openai:gpt-test", "no credits.", None, 0),
    )

    assert await download_db.queue_edits(FEED, [ep.id]) == 1
    assert await download_db.next_for_chapters(editor_on=True) is None
    with EDITOR.override(
        model=Script([_fix(("Peace go", "Pisco", False))], [TextPart("Done.")]).model
    ):
        await _drain(queue)
    edited_once = await download_db.next_for_chapters(editor_on=True)
    assert edited_once is not None
    assert await download_db.write_chapters(
        edited_once,
        [],
        failed=False,
        event=events.chapters_written(
            edited_once, "openai:gpt-test", 1, None, 0, 0, 0, 0, [], None
        ),
    )

    assert await download_db.queue_edits(FEED, [ep.id]) == 1
    with EDITOR.override(model=Script([TextPart("Done.")]).model):
        await _drain(queue)

    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 2
    assert "Pisco." in await _text(store, ep)
    assert await download_db.next_for_chapters(editor_on=True) is not None


@pytest.mark.asyncio
async def test_an_edit_asked_for_again_that_fails_leaves_the_chapters_and_is_listed(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
) -> None:
    """A re-edit of an edited episode that fails queues no chapters, so the editor's stay, and stands as a failure."""
    ep = await _transcribe(core, paths)
    download_db = DownloadDatabase(core)
    queue = _queue(core, edits, config_store)
    with EDITOR.override(model=Script([TextPart("Done.")]).model):
        await _drain(queue)
    taken = await download_db.next_for_chapters(editor_on=True)
    assert taken is not None
    editors = [
        Chapter(
            start=0,
            title="Intro",
            ad=False,
            resumed=False,
            creator_start=None,
            creator_title=None,
        )
    ]
    assert await download_db.write_chapters(
        taken,
        editors,
        failed=False,
        event=events.chapters_written(
            taken, "openai:gpt-test", 1, None, 1, 0, 0, 1, [], None
        ),
    )

    async def refused() -> Sequence[ModelResponsePart]:
        raise ModelNotFoundError(model_name="gpt-test", message="no credits")

    await download_db.queue_edits(FEED, [ep.id])
    with EDITOR.override(model=Script(refused).model):
        await _drain(queue)

    stored = await download_db.get_download_by_id(FEED, ep.id)
    assert stored.chapters == editors
    assert await download_db.next_for_chapters(editor_on=True) is None
    assert (await download_db.editor_failures()).failed == {FEED: [ep.id]}


@pytest.mark.asyncio
async def test_without_an_editor_nothing_is_edited_and_without_a_key_the_edit_fails(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """Unset editor edits nothing; a provider the server has no key for is a failure."""
    await _transcribe(core, paths)
    script = Script([TextPart("Done.")])
    queue = _queue(core, edits, config_store)
    config_store.settings.editor = None

    with EDITOR.override(model=script.model):
        assert await queue._step() is False
        config_store.settings.editor = Editor(
            model=EditorModel(EditorProvider.GOOGLE, "gemini-test")
        )
        await _drain(queue)

    assert script.requests == []
    [failed] = await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)
    assert failed.summary == (
        "The editor could not run: this server has no key for google. "
        "The transcript is published as transcribed."
    )
    _, in_file = metric_events()
    assert [
        (e["outcome"], e["editor_model"])
        for e in in_file
        if e["event"] == "transcript_edit"
    ] == [("failed", "google:gemini-test")]


_ENCRYPTED = "gAAAAB" + "x" * 6000
"""Encrypted reasoning, as the size OpenAI sends it in a thinking part's signature."""

_REFUSED = "Content filter triggered. Finish reason: 'content_filter'."


def _refusal() -> ModelResponse:
    """A response the provider's content filter ended after the model's reasoning."""
    return ModelResponse(
        parts=[ThinkingPart("", signature=_ENCRYPTED, provider_name="openai")],
        finish_reason="content_filter",
        provider_details={"finish_reason": "content_filter"},
    )


@pytest.mark.asyncio
async def test_a_refusal_is_one_line_and_its_response_is_kept_without_the_reasoning(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> None:
    """The summary, error, status and log carry the filter's message; the detail has the response."""
    ep = await _transcribe(core, paths)

    with EDITOR.override(model=Script(_refusal()).model):
        await _drain(_queue(core, edits, config_store))

    [failed] = await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)
    assert failed.summary == (
        f"The editor could not run: {_REFUSED} The transcript is published as "
        "transcribed."
    )
    assert failed.detail["error"] == _REFUSED
    [response] = failed.detail["response"]
    assert response["finish_reason"] == "content_filter"
    assert [part["part_kind"] for part in response["parts"]] == ["thinking"]
    assert "signature" not in response["parts"][0]
    failures = await DownloadDatabase(core).editor_failures()
    assert (failures.failed, failures.error) == ({FEED: [ep.id]}, _REFUSED)
    logged, in_file = metric_events()
    assert _ENCRYPTED not in json.dumps(logged)
    assert [e["error"] for e in in_file if e["event"] == "transcript_edit"] == [
        _REFUSED
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unreachable", "edited"),
    [(1, True), (2, False)],
)
async def test_a_request_that_cannot_connect_is_sent_once_more(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    monkeypatch: pytest.MonkeyPatch,
    unreachable: int,
    edited: bool,
) -> None:
    """One failed connection is retried; a second fails the run, which is not tried again."""
    monkeypatch.setattr(agent, "CONNECTION_RETRY_SECONDS", 0.0)
    await _transcribe(core, paths)
    failures = iter(range(unreachable))

    async def connect() -> Sequence[ModelResponsePart]:
        if next(failures, None) is not None:
            raise ModelConnectionError(
                "gpt-test",
                "Connection error: [Errno -3] Temporary failure in name resolution",
                phase="connect",
            )
        return [TextPart("Done.")]

    script = Script(connect)
    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert bool(await _events(core, EventType.TRANSCRIPT_EDITED)) is edited
    failed = await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)
    assert [event.detail["error"] for event in failed] == (
        []
        if edited
        else ["Connection error: [Errno -3] Temporary failure in name resolution."]
    )
    assert len(script.requests) == (3 if edited else 2)


@pytest.mark.asyncio
async def test_a_failure_other_than_a_connection_is_not_sent_again(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A timeout fails the run at its first request: the provider may have acted on it."""
    monkeypatch.setattr(agent, "CONNECTION_RETRY_SECONDS", 0.0)
    await _transcribe(core, paths)

    async def timeout() -> Sequence[ModelResponsePart]:
        raise ModelTimeoutError("gpt-test", "Request timed out.", phase="read")

    script = Script(timeout)
    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    assert len(script.requests) == 1
    assert len(await _events(core, EventType.TRANSCRIPT_EDIT_FAILED)) == 1


@pytest.mark.asyncio
async def test_a_feeds_editor_edits_its_episodes_in_place_of_the_servers(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The edit runs on, and is recorded as, the feed's model."""
    config_store.settings.openai_compatible_base_url = "http://127.0.0.1:9/v1"
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    config_store.settings.feeds[FEED] = FeedConfig.model_validate(
        {
            "url": "https://example.com/decoder",
            "schedule": "@daily",
            "editor": {"model": "openai-compatible:kimi-k3.1-pro"},
        }
    )
    await _transcribe(core, paths)
    script = Script([TextPart("Done.")])

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    [edited] = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert edited.detail["model"] == "openai-compatible:kimi-k3.1-pro"


@pytest.fixture
def chat_host() -> Iterator[tuple[str, list[dict[str, Any]]]]:
    """An openai-compatible host that answers every request with "Done.", at the base URL returned, with each request's body."""
    bodies: list[dict[str, Any]] = []

    class Host(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            bodies.append(
                json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            )
            payload = json.dumps(
                {
                    "id": "chat",
                    "object": "chat.completion",
                    "created": 0,
                    "model": "kimi-k3.1-pro",
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": "Done."},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 1,
                        "completion_tokens": 1,
                        "total_tokens": 2,
                    },
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            """Keep the test's output quiet."""

    http = ThreadingHTTPServer(("127.0.0.1", 0), Host)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{http.server_address[1]}/v1", bodies
    http.shutdown()
    http.server_close()
    thread.join()


@pytest.mark.asyncio
@pytest.mark.parametrize("effort", ["max", None])
async def test_an_openai_compatible_host_is_sent_the_reasoning_effort_as_written(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    config_store: ConfigStore,
    chat_host: tuple[str, list[dict[str, Any]]],
    monkeypatch: pytest.MonkeyPatch,
    effort: str | None,
) -> None:
    """Every request of the run carries the feed's effort, and none carries one it does not set."""
    base_url, bodies = chat_host
    monkeypatch.setattr(models, "ALLOW_MODEL_REQUESTS", True)
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    config_store.settings.openai_compatible_base_url = base_url
    config_store.settings.feeds[FEED] = FeedConfig.model_validate(
        {
            "url": "https://example.com/decoder",
            "schedule": "@daily",
            "editor": {
                "model": "openai-compatible:kimi-k3.1-pro",
                "reasoning_effort": effort,
            },
        }
    )
    await _transcribe(core, paths)

    await _drain(_queue(core, edits, config_store))

    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 1
    assert len(bodies) == 2
    assert [body.get("reasoning_effort", "unsent") for body in bodies] == [
        effort or "unsent"
    ] * 2


@pytest.mark.asyncio
async def test_a_redo_during_a_run_ends_in_one_edit_of_the_new_transcript(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """The run on the old transcript is dropped without an event; the new one is edited."""
    await _transcribe(core, paths)

    async def redo_then_fix() -> Sequence[ModelResponsePart]:
        await _transcribe(core, paths)
        return [_fix(("Peace go", "Old Pisco", False))]

    script = Script(
        redo_then_fix,
        [TextPart("Next.")],
        [TextPart("Done with the old one.")],
        [_fix(("Peace go", "Pisco", False))],
        [TextPart("Next.")],
        [TextPart("Done with the new one.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    edited = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert [e.detail["note"] for e in edited] == ["Done with the new one."]
    assert await _events(core, EventType.TRANSCRIPT_EDIT_FAILED) == []
    ep = await DownloadDatabase(core).get_download_by_id(FEED, "ep")
    assert "My guest is Pisco." in await _text(store, ep)


@pytest.mark.asyncio
async def test_a_correction_during_a_run_is_kept_and_the_episode_edited_again_from_it(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """The run that opened before the correction is dropped; the next one reads the corrected text and leaves the owner's words alone."""
    ep = await _transcribe(core, paths)
    assert ep.transcribed_at is not None
    transcribed_at = ep.transcribed_at

    async def correct_then_fix() -> Sequence[ModelResponsePart]:
        layer_db = LayerDatabase(core)
        read = (await layer_db.layers([(FEED, "ep")]))[FEED, "ep"].digest()
        await layer_db.add_episode_fix(
            FEED,
            "ep",
            transcribed_at,
            read,
            Spelling("Hassan", "Hasan Piker", by_owner=False),
        )
        return [_fix(("Peace go", "Old Pisco", False))]

    script = Script(
        correct_then_fix,
        [TextPart("Next.")],
        [TextPart("Done before the correction.")],
        [_fix(("Peace go", "Pisco", False), ("Hasan Piker", "Hasan", True))],
        [TextPart("Next.")],
        [TextPart("Done after it.")],
    )

    with EDITOR.override(model=script.model):
        await _drain(_queue(core, edits, config_store))

    edited = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert [e.detail["note"] for e in edited] == ["Done after it."]
    reread = script.requests[3][0]
    assert isinstance(reread, ModelRequest)
    assert any(
        "Glad to be here with Hasan Piker." in str(part.content)
        for part in reread.parts
        if isinstance(part, UserPromptPart)
    )
    assert script.replies()[-1].splitlines()[1] == (
        '"Hasan Piker": the owner corrected these words, nothing changed.'
    )
    text = await _text(store, ep)
    assert "My guest is Pisco." in text and "with Hasan Piker." in text
    assert await LayerDatabase(core).list_spellings(FEED, None) == ([], 0)


@pytest.mark.asyncio
async def test_a_podcast_that_remembers_no_spellings_offers_no_remember(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """Without remember_spellings the tool has no remember field and every fix stays in its episode."""
    feed_db = FeedDatabase(core)
    feed = await feed_db.get_feed_by_id(FEED)
    await feed_db.upsert_feed(feed.model_copy(update={"remember_spellings": False}))
    ep = await _transcribe(core, paths)
    later = await _transcribe(core, paths, "later")
    script = Script(
        [
            ToolCallPart(
                "fix_spelling", {"fixes": [{"wrong": "Hassan", "right": "Hasan"}]}
            )
        ],
        [TextPart("None are left unnamed.")],
    )

    with EDITOR.override(model=script.model):
        await _queue(core, edits, config_store)._step()

    [tool, _, _] = script.info[0].function_tools
    fixes = tool.parameters_json_schema["properties"]["fixes"]["items"]
    assert list(fixes["properties"]) == ["wrong", "right"]
    assert fixes["required"] == ["wrong", "right"]
    [edited] = await _events(core, EventType.TRANSCRIPT_EDITED)
    assert edited.detail["spellings_remembered"] == 0
    fixed, other = (ep, later) if edited.download_id == ep.id else (later, ep)
    assert "with Hasan." in await _text(store, fixed)
    assert "with Hassan." in await _text(store, other)


@pytest.mark.asyncio
async def test_a_run_cancelled_midway_writes_nothing_and_the_next_start_edits_the_episode(
    core: SqlalchemyCore,
    paths: PathManager,
    edits: TranscriptEdits,
    store: TranscriptStore,
    config_store: ConfigStore,
) -> None:
    """Stopping the server during a run leaves the episode as transcribed and waiting."""
    ep = await _transcribe(core, paths)
    asked = asyncio.Event()

    async def hang() -> Sequence[ModelResponsePart]:
        asked.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    with EDITOR.override(
        model=Script([_fix(("Peace go", "Pisco", False))], hang).model
    ):
        task = asyncio.create_task(_queue(core, edits, config_store).run())
        await asyncio.wait_for(asked.wait(), timeout=10)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert "Peace go." in await _text(store, ep)
    waiting = await DownloadDatabase(core).next_for_editor()
    assert waiting is not None and waiting.id == "ep"
    assert await _events(core, EventType.TRANSCRIPT_EDITED) == []
    assert await _events(core, EventType.TRANSCRIPT_EDIT_FAILED) == []

    with EDITOR.override(
        model=Script([_fix(("Peace go", "Pisco", False))], [TextPart("Done.")]).model
    ):
        await _drain(_queue(core, edits, config_store))
    assert "Pisco." in await _text(store, ep)
    assert len(await _events(core, EventType.TRANSCRIPT_EDITED)) == 1
