# pyright: reportPrivateUsage=false

"""Tests for the chapters queue: each transcribed episode's chapters, written once and recorded.

The model is Pydantic AI's ``FunctionModel``, put in place with
``CHAPTERS.override``; everything else, from the database to the rendered
transcript, is real.
"""

from collections.abc import AsyncGenerator, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.downloads import seed_download
from helpers.model_script import Script, next_part
from helpers.voices import recognised_as, voiceprint
from pydantic_ai import models
from pydantic_ai.exceptions import ModelNotFoundError
from pydantic_ai.messages import (
    ModelRequest,
    ModelResponsePart,
    TextPart,
    ToolCallPart,
    UserPromptPart,
)
import pytest
import pytest_asyncio

from anypod.chapters.queue import ChaptersQueue
from anypod.config import ConfigStore
from anypod.config.types import EditorModel, EditorProvider
from anypod.data_coordinator import DataCoordinator
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase, LayerDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Chapter,
    Download,
    DownloadStatus,
    Event,
    EventType,
    Feed,
    SourceType,
)
from anypod.editor.chapters import CHAPTERS
from anypod.path_manager import PathManager
from anypod.transcripts import TranscriptStore
from anypod.transcripts.raw import RawTranscript, RawTurn, RawVoice, RawWord

FEED = "decoder"
SOL = EditorModel(EditorProvider.OPENAI, "gpt-test")

# Every word lasts half a second: the intro is 0-15 s, the ad 15-30 s and
# the talk about rockets 30-60 s.
_CONVERSATION = [
    (
        "v1",
        "Hello and welcome to the show. " + " ".join(f"intro{i}" for i in range(24)),
    ),
    (
        "v2",
        "This episode is brought to you by Squarespace. "
        + " ".join(f"sq{i}" for i in range(18))
        + " Build your site today.",
    ),
    ("v1", "Now rockets. Rockets are loud. " + " ".join(f"r{i}" for i in range(55))),
]

_DESCRIPTION = "Rockets, and more.\n\n0:00 Intro\n0:14 Squarespace\n0:25 Rockets"


def _raw() -> RawTranscript:
    words: list[RawWord] = []
    turns: list[RawTurn] = []
    for label, text in _CONVERSATION:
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
                words=sum(len(t.split()) for said, t in _CONVERSATION if said == label),
                voiceprint=voiceprint(*direction),
            )
            for label, direction in (("v1", (1.0, 0.0)), ("v2", (0.0, 1.0)))
        ],
    )


@pytest.fixture(autouse=True)
def no_real_models(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Refuse any request to a real provider, and give the server a key that reaches none."""
    monkeypatch.setattr(models, "ALLOW_MODEL_REQUESTS", False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    yield


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with one podcast that transcribes."""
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
def config_store() -> ConfigStore:
    """A configuration whose editor is ``SOL``."""
    store = config_store_with_feeds({})
    store.settings.editor_model = SOL
    return store


@pytest.fixture
def data_coordinator() -> MagicMock:
    """Stands in for writing the feed's RSS."""
    coordinator = MagicMock(spec=DataCoordinator)
    coordinator.regenerate_rss = AsyncMock()
    return coordinator


def _queue(
    core: SqlalchemyCore,
    paths: PathManager,
    config_store: ConfigStore,
    data_coordinator: MagicMock,
) -> ChaptersQueue:
    return ChaptersQueue(
        DownloadDatabase(core),
        FeedDatabase(core),
        data_coordinator,
        TranscriptStore(paths, LayerDatabase(core)),
        config_store,
        poll_interval=timedelta(milliseconds=20),
    )


async def _transcribe(core: SqlalchemyCore, paths: PathManager) -> None:
    """Store a new episode as anypod transcribed and the editor edited it."""
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        make_download(
            "ep",
            DownloadStatus.DOWNLOADED,
            "Ep",
            datetime(2026, 11, 1, tzinfo=UTC),
            FEED,
        ).model_copy(update={"description": _DESCRIPTION}),
    )
    raw = _raw()
    path = paths.raw_transcript_path(FEED, "ep")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    await download_db.queue_transcriptions(FEED, ["ep"])
    taken = await download_db.next_transcription()
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=120,
        speakers=2,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )
    edited = await download_db.get_download_by_id(FEED, "ep")
    await seed_download(
        download_db,
        edited.model_copy(update={"edited_at": datetime.now(UTC)}),
    )


async def _episode(core: SqlalchemyCore) -> Download:
    return await DownloadDatabase(core).get_download_by_id(FEED, "ep")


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


def _creators() -> list[Chapter]:
    return [
        Chapter(
            start=start,
            title=title,
            ad=False,
            resumed=False,
            creator_start=start,
            creator_title=title,
        )
        for start, title in ((0, "Intro"), (14, "Squarespace"), (25, "Rockets"))
    ]


@pytest.mark.asyncio
async def test_the_editor_moves_the_creators_chapters_and_marks_the_ad(
    core: SqlalchemyCore,
    paths: PathManager,
    config_store: ConfigStore,
    data_coordinator: MagicMock,
) -> None:
    """The run starts from the creator's list; what it changes is stored, recorded and published."""
    await _transcribe(core, paths)
    script = Script(
        [
            ToolCallPart(
                "mark_ad",
                {
                    "ads": [
                        {
                            "first_words": "This episode is brought to you by",
                            "last_words": "Build your site today",
                            "sponsor": "Squarespace",
                            "replaces": "0:00:14",
                        }
                    ]
                },
            )
        ],
        [
            ToolCallPart(
                "add_chapter",
                {
                    "chapters": [
                        {
                            "first_words": "r20 r21",
                            "title": "Rockets",
                            "replaces": "0:00:30",
                        }
                    ]
                },
            )
        ],
        [next_part()],
        [TextPart("Nothing was left unmarked.")],
    )

    with CHAPTERS.override(model=script.model):
        assert await _queue(core, paths, config_store, data_coordinator)._step()

    assert script.replies() == [
        'Ad from 0:00:15 to 0:00:30, replacing "Squarespace" at 0:00:14. '
        '"Rockets" now starts at 0:00:30.',
        'Chapter starts at 0:00:42, replacing "Rockets" at 0:00:30.',
    ]
    assert script.replies("next_part") == [
        "The transcript has ended. The episode's chapters now:\n"
        "0:00:00 Intro (the creator's)\n"
        "0:00:15 Ad: Squarespace (yours)\n"
        "0:00:30 Intro (the creator's)\n"
        "0:00:42 Rockets (the creator's, changed)"
    ]
    episode = await _episode(core)
    assert episode.chapters == [
        Chapter(
            start=0,
            title="Intro",
            ad=False,
            resumed=False,
            creator_start=0,
            creator_title="Intro",
        ),
        Chapter(
            start=15,
            title="Ad: Squarespace",
            ad=True,
            resumed=False,
            creator_start=14,
            creator_title="Squarespace",
        ),
        Chapter(
            start=30,
            title="Intro",
            ad=False,
            resumed=True,
            creator_start=None,
            creator_title=None,
        ),
        Chapter(
            start=42.5,
            title="Rockets",
            ad=False,
            resumed=False,
            creator_start=25,
            creator_title="Rockets",
        ),
    ]
    assert episode.chapters_queued_at is None
    assert episode.chapters_written_at is not None
    [written] = await _events(core, EventType.CHAPTERS_WRITTEN)
    assert written.summary == (
        "4 chapters: 3 the creator's, 1 of them moved; 1 ad (Squarespace). "
        "Nothing was left unmarked."
    )
    data_coordinator.regenerate_rss.assert_awaited_once_with(FEED)


@pytest.mark.asyncio
async def test_the_first_message_lists_the_creators_chapters_and_the_prompt_fits_them(
    core: SqlalchemyCore,
    paths: PathManager,
    config_store: ConfigStore,
    data_coordinator: MagicMock,
) -> None:
    """The creator's list follows the descriptions and shows in the part; the prompt keeps its creator lines."""
    await _transcribe(core, paths)
    script = Script([next_part()], [TextPart("Nothing was.")])

    with CHAPTERS.override(model=script.model):
        await _queue(core, paths, config_store, data_coordinator)._step()

    [first] = [
        str(part.content)
        for message in script.requests[0]
        if isinstance(message, ModelRequest)
        for part in message.parts
        if isinstance(part, UserPromptPart)
    ]
    assert first.startswith(
        "Podcast: Decoder\n"
        "Podcast description: Big ideas from tech.\n"
        "Episode: Ep (2026-11-01)\n"
        "Episode description:\n"
        f"{_DESCRIPTION}\n"
        "\n"
        "The creator's chapters:\n"
        "0:00:00 Intro\n"
        "0:00:14 Squarespace\n"
        "0:00:25 Rockets\n"
        "\n"
        'Transcript: 120 words in 1 part, sent one at a time. "Speaker ?" marks '
        "words the diarizer gave to nobody.\n"
        "\n"
        "Part 1 of 1.\n"
        "=== [0:00:00] Chapter: Intro (the creator's) ===\n"
    )
    assert "=== [0:00:14] Chapter: Squarespace (the creator's) ===" in first
    instructions = script.info[0].instructions or ""
    assert "The creator's chapters are already in place" in instructions
    assert "A creator's chapter named for a sponsor" in instructions
    assert [t.name for t in script.info[0].function_tools] == [
        "add_chapter",
        "mark_ad",
        "next_part",
    ]


@pytest.mark.asyncio
async def test_without_an_editor_the_creators_chapters_are_stored_alone(
    core: SqlalchemyCore,
    paths: PathManager,
    config_store: ConfigStore,
    data_coordinator: MagicMock,
) -> None:
    """No editor_model: no model is asked, and the creator's list is published as written."""
    config_store.settings.editor_model = None
    await _transcribe(core, paths)
    script = Script([TextPart("Never asked.")])

    with CHAPTERS.override(model=script.model):
        assert await _queue(core, paths, config_store, data_coordinator)._step()

    assert script.requests == []
    assert (await _episode(core)).chapters == _creators()
    [written] = await _events(core, EventType.CHAPTERS_WRITTEN)
    assert written.summary == "3 chapters: 3 the creator's."
    assert written.detail["model"] is None
    data_coordinator.regenerate_rss.assert_awaited_once_with(FEED)


@pytest.mark.asyncio
async def test_a_failed_run_leaves_the_creators_chapters_and_is_not_retried(
    core: SqlalchemyCore,
    paths: PathManager,
    config_store: ConfigStore,
    data_coordinator: MagicMock,
) -> None:
    """A run that fails publishes the creator's list, records chapters_failed and leaves the queue."""
    await _transcribe(core, paths)

    async def missing() -> Sequence[ModelResponsePart]:
        raise ModelNotFoundError(model_name="gpt-test", message="not found")

    script = Script(missing)
    queue = _queue(core, paths, config_store, data_coordinator)
    with CHAPTERS.override(model=script.model):
        assert await queue._step()
        assert not await queue._step()

    episode = await _episode(core)
    assert episode.chapters == _creators()
    assert episode.chapters_queued_at is None
    assert episode.chapters_failed_at is not None
    [failed] = await _events(core, EventType.CHAPTERS_FAILED)
    assert failed.summary == (
        "The editor could not write the chapters: openai has no model named "
        "gpt-test. The episode is published with the creator's chapters alone."
    )
    assert await _events(core, EventType.CHAPTERS_WRITTEN) == []
    data_coordinator.regenerate_rss.assert_awaited_once_with(FEED)
