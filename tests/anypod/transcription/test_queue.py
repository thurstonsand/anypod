# pyright: reportPrivateUsage=false

"""Tests for the background transcription queue, up to the models it cannot load here."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

from helpers.admin_seed import make_download
from helpers.alembic import run_migrations
from helpers.downloads import queue_untranscribed, seed_download
from helpers.voices import recognised_as, stored_prints, voiceprint
import pytest
import pytest_asyncio

from anypod.data_coordinator import DataCoordinator
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase, LayerDatabase
from anypod.db.events import transcript_edited
from anypod.db.layer_db import EpisodeVoice, MergeSpeaker, NameSpeaker
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    EventType,
    Feed,
    ShownStatus,
    SourceType,
)
from anypod.exceptions import DatabaseOperationError
from anypod.path_manager import PathManager
from anypod.transcription.models import ModelDownloadError
from anypod.transcription.queue import TranscriptionQueue
from anypod.transcripts import TranscriptIndex
from anypod.transcripts.raw import RawTranscript, RawTurn, RawVoice, RawWord
from anypod.transcripts.voices import encode

FEED = "talk"


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database with one feed and one downloaded episode."""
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
    await seed_download(
        DownloadDatabase(core),
        make_download(
            "ep",
            DownloadStatus.DOWNLOADED,
            "Ep",
            datetime(2026, 11, 1, tzinfo=UTC),
            FEED,
        ),
    )
    yield core
    await core.close()


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Paths under the test directory."""
    return PathManager(tmp_path / "data", "http://anypod.test")


def _queue(
    core: SqlalchemyCore, paths: PathManager, workers: int = 1
) -> TranscriptionQueue:
    return TranscriptionQueue(
        DownloadDatabase(core),
        LayerDatabase(core),
        paths,
        MagicMock(spec=DataCoordinator),
        MagicMock(spec=TranscriptIndex),
        threads=1,
        workers=workers,
        poll_interval=timedelta(milliseconds=20),
        model_retry=timedelta(seconds=1),
    )


async def _run_until(
    queue: TranscriptionQueue, done: Callable[[], Awaitable[bool]]
) -> None:
    """Run the queue in the background until ``done``, then stop it."""
    task = asyncio.create_task(queue.run())
    try:
        async with asyncio.timeout(60):
            while not await done():
                await asyncio.sleep(0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _failures(core: SqlalchemyCore, download_id: str = "ep") -> list[str]:
    return await _events(core, EventType.TRANSCRIPT_FAILED, download_id)


async def _events(
    core: SqlalchemyCore, event_type: EventType, download_id: str = "ep"
) -> list[str]:
    events, _ = await EventDatabase(core).list_events(
        feed_id=FEED,
        download_id=download_id,
        run_id=None,
        query=None,
        types=[event_type],
        since=None,
        until=None,
        limit=10,
    )
    return [event.summary for event in events]


def _scratch(paths: PathManager) -> list[Path]:
    """What is left in the workers' scratch space."""
    return list(paths.transcription_tmp_dir.rglob("*"))


@pytest.mark.asyncio
async def test_the_queue_leaves_episodes_of_a_feed_that_no_longer_transcribes(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An episode queued before its feed's applied config stopped transcribing is not transcribed."""
    download_db = DownloadDatabase(core)
    await queue_untranscribed(download_db, FEED)
    queued_before = await download_db.count_queued_transcriptions(excluding=[])
    await FeedDatabase(core).retire_feed(FEED, None)

    await _run_until(_queue(core, paths), lambda: asyncio.sleep(0.3, result=True))

    assert (
        queued_before,
        await download_db.count_queued_transcriptions(excluding=[]),
    ) == (1, 0)
    assert await _failures(core) == []
    assert not paths.models_dir.exists()


@pytest.mark.asyncio
async def test_an_episode_whose_media_is_gone_fails_and_leaves_the_queue(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A missing media file is a failure that says so, not a retry loop."""
    download_db = DownloadDatabase(core)
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def failed() -> bool:
        return bool(await _failures(core))

    with patch("anypod.transcription.queue.ensure_models", new=AsyncMock()):
        await _run_until(queue, failed)

    assert await _failures(core) == [
        "Transcription failed: the media file is not on disk."
    ]
    assert await download_db.next_transcription(excluding=[]) is None


@pytest.mark.asyncio
async def test_unfetchable_models_send_a_held_episode_to_its_chapters_and_keep_a_published_one_queued(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An outage of the model host fails a held episode, which then waits only for its chapters, and only delays one already in the RSS."""
    download_db = DownloadDatabase(core)
    published = await download_db.get_download_by_id(FEED, "ep")
    published.released_at = datetime(2026, 11, 1, 1, tzinfo=UTC)
    await seed_download(download_db, published)
    await seed_download(
        download_db,
        make_download(
            "new",
            DownloadStatus.DOWNLOADED,
            "New",
            datetime(2026, 11, 2, tzinfo=UTC),
            FEED,
        ),
    )
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def failed() -> bool:
        return bool(await _failures(core, "new"))

    with patch(
        "anypod.transcription.queue.ensure_models",
        new=AsyncMock(side_effect=ModelDownloadError("unreachable")),
    ):
        await _run_until(queue, failed)

    shown = await download_db.get_shown_downloads(FEED, ["new", "ep"], editor_on=False)
    assert await _failures(core, "new") == [
        "Transcription failed: the speech models could not be downloaded."
    ]
    assert shown["new"][1] == ShownStatus.PROCESSING
    chapters_next = await download_db.next_for_chapters(editor_on=False)
    assert chapters_next is not None and chapters_next.id == "new"
    coordinator = queue._data_coordinator
    assert isinstance(coordinator, MagicMock)
    coordinator.release_held.assert_awaited_with(FEED)
    assert await _failures(core) == []
    queued = await download_db.next_transcription(excluding=[])
    assert queued is not None and queued.id == "ep"


def _not_media(path: Path) -> None:
    path.write_bytes(b"not media at all")


def _silent_video(path: Path) -> None:
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=c=black:s=16x16:d=1",
            "-c:v",
            "mpeg4",
            str(path),
        ],
        check=True,
    )


@pytest.mark.asyncio
@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")
@pytest.mark.parametrize(
    ("write_media", "summary"),
    [
        (_silent_video, "Transcription failed: the media file has no audio stream."),
        (
            _not_media,
            "Transcription failed: ffmpeg could not decode the media: ",
        ),
    ],
    ids=["no audio stream", "not media"],
)
async def test_a_worker_that_cannot_decode_the_media_reports_why(
    core: SqlalchemyCore,
    paths: PathManager,
    write_media: Callable[[Path], None],
    summary: str,
) -> None:
    """The worker process's reason reaches the event, and its scratch space is emptied."""
    download_db = DownloadDatabase(core)
    media = await paths.media_file_path(FEED, "ep", "mp4")
    media.parent.mkdir(parents=True)
    write_media(media)
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def failed() -> bool:
        return bool(await _failures(core))

    with patch("anypod.transcription.queue.ensure_models", new=AsyncMock()):
        await _run_until(queue, failed)

    [failure] = await _failures(core)
    assert failure.startswith(summary)
    assert await download_db.next_transcription(excluding=[]) is None
    assert _scratch(paths) == []
    assert not paths.raw_transcript_path(FEED, "ep").exists()


# --- A worker that loads no models ---
#
# It stands in for ``python -m anypod.transcription.worker`` with the same
# arguments. It notes each start beside the media. Told to hang, it starts a
# child in its process group, as the real worker starts ffmpeg, leaves a file
# in its scratch space, writes both PIDs beside the media, and waits.
# Otherwise it writes a small raw transcript and exits.

_STAND_IN = """
import json, os, pathlib, subprocess, sys, time
media, out, models, threads, scratch = sys.argv[1:6]
media, scratch = pathlib.Path(media), pathlib.Path(scratch)
with open(media.parent / "starts", "a") as starts:
    starts.write(media.stem + " ")
if media.read_text() == "hang":
    child = subprocess.Popen(["sleep", "300"])
    (scratch / "audio.pcm").write_bytes(b"0" * 1000)
    media.with_suffix(".pids").write_text(f"{os.getpid()} {child.pid}")
    time.sleep(300)
pathlib.Path(out).write_text(json.dumps({
    "version": 1, "duration": 2.0, "models": {"transcriber": "stand-in"},
    "words": [{"start": 0.5, "end": 0.9, "text": "Hello."}],
    "turns": [{"start": 0.0, "end": 1.0, "label": "v1"}],
    "voices": [{"label": "v1", "words": 1, "voiceprint": [0.6, 0.8] + [0.0] * 510}],
}))
"""


@pytest.fixture
def stand_in(tmp_path: Path) -> Iterator[None]:
    """Run the stand-in worker in place of the real one."""
    script = tmp_path / "stand_in_worker.py"
    script.write_text(_STAND_IN)
    with (
        patch("anypod.transcription.queue._WORKER", (sys.executable, str(script))),
        patch("anypod.transcription.queue.ensure_models", new=AsyncMock()),
    ):
        yield


async def _write_media(paths: PathManager, download_id: str, content: str) -> None:
    media = await paths.media_file_path(FEED, download_id, "mp4")
    media.parent.mkdir(parents=True, exist_ok=True)
    media.write_text(content)


def _alive(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError, ProcessLookupError:
        # The read fails with ESRCH when the process is reaped after the open.
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


async def _hung_worker(paths: PathManager, download_id: str = "ep") -> tuple[int, int]:
    """Wait for the stand-in to hang on an episode, and return its PID and its child's."""
    media = await paths.media_file_path(FEED, download_id, "mp4")
    pids = media.with_suffix(".pids")
    async with asyncio.timeout(30):
        while not pids.exists() or not pids.read_text():
            await asyncio.sleep(0.05)
    worker, child = pids.read_text().split()
    return int(worker), int(child)


async def _starts(paths: PathManager) -> list[str]:
    """The episodes a stand-in was started on, in the order they started."""
    media = await paths.media_file_path(FEED, "ep", "mp4")
    return (media.parent / "starts").read_text().split()


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_a_transcribed_episode_is_published_and_its_feed_rewritten(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """The worker's transcript is put in place, recorded, and the feed's RSS written again."""
    download_db = DownloadDatabase(core)
    await _write_media(paths, "ep", "speech")
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def transcribed() -> bool:
        return bool(await _events(core, EventType.TRANSCRIBED))

    await _run_until(queue, transcribed)

    stored = await download_db.get_download_by_id(FEED, "ep")
    assert stored.transcribed_at is not None
    assert paths.raw_transcript_path(FEED, "ep").exists()
    assert _scratch(paths) == []
    coordinator = queue._data_coordinator
    assert isinstance(coordinator, MagicMock)
    coordinator.regenerate_rss.assert_awaited_once_with(FEED)


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_a_voice_heard_before_is_recognised_as_the_same_speaker(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """Two episodes with the same voice put it on one speaker, in the transaction that publishes."""
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        make_download(
            "ep2",
            DownloadStatus.DOWNLOADED,
            "Ep 2",
            datetime(2026, 11, 2, tzinfo=UTC),
            FEED,
        ),
    )
    for download_id in ("ep", "ep2"):
        await _write_media(paths, download_id, "speech")
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def both_transcribed() -> bool:
        return len(await _events(core, EventType.TRANSCRIBED, "ep")) == 1 and bool(
            await _events(core, EventType.TRANSCRIBED, "ep2")
        )

    await _run_until(queue, both_transcribed)

    prints = await stored_prints(core)
    assert len(prints) == 2
    assert prints[0][0] == prints[1][0]


async def _transcribed_with(
    core: SqlalchemyCore, download_id: str, day: int, voice: EpisodeVoice
) -> Download:
    """Store a transcribed episode whose one voice is recognised as ``voice`` says."""
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        make_download(
            download_id,
            DownloadStatus.DOWNLOADED,
            download_id,
            datetime(2026, 11, day, tzinfo=UTC),
            FEED,
        ),
    )
    await download_db.queue_transcriptions(FEED, [download_id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None and taken.id == download_id
    await download_db.finish_transcription(
        taken,
        audio_seconds=2,
        seconds=1,
        words=1,
        speakers=1,
        recognise=recognised_as([voice]),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(FEED, download_id)


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_a_voice_joins_the_speaker_its_match_was_merged_into_while_it_was_transcribed(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An edit that merges the speaker a voice matches, just before it is published, takes the voice along.

    The worker's voice is the second episode's speaker's; the edit names the
    first episode's speaker and merges the second's into it, deleting the
    second, before the queue publishes.
    """
    layer_db = LayerDatabase(core)
    await _transcribed_with(
        core, "host", 2, EpisodeVoice("v1", encode(voiceprint(1.0)), None, None)
    )
    again = await _transcribed_with(
        core, "again", 3, EpisodeVoice("v1", encode(voiceprint(0.6, 0.8)), None, None)
    )
    host = (await layer_db.episode_speakers(FEED, "host")).printed["v1"][0]
    merged = (await layer_db.episode_speakers(FEED, "again")).printed["v1"][0]
    transcribed_at = again.transcribed_at
    assert transcribed_at is not None
    await _write_media(paths, "ep", "speech")
    await DownloadDatabase(core).queue_transcriptions(FEED, ["ep"])
    queue = _queue(core, paths)
    finish = queue._download_db.finish_transcription

    async def merge_then_finish(*args: Any, **kwargs: Any) -> bool:
        await layer_db.commit_edit(
            FEED,
            "again",
            transcribed_at,
            opened=(await layer_db.layers([(FEED, "again")]))[FEED, "again"].digest(),
            speakers={
                label: speaker
                for label, (speaker, _) in (
                    await layer_db.episode_speakers(FEED, "again")
                ).printed.items()
            },
            fixes=[],
            remembered=[],
            moves=[],
            changes=[
                NameSpeaker(host, "Nilay Patel"),
                MergeSpeaker(merged, host, "Nilay Patel"),
            ],
            event=transcript_edited(again, "openai:test", 1, None, 0, 0, 1, 0, 0, None),
        )
        return await finish(*args, **kwargs)

    async def ended() -> bool:
        return bool(await _events(core, EventType.TRANSCRIBED)) or bool(
            await _failures(core)
        )

    with patch.object(queue._download_db, "finish_transcription", merge_then_finish):
        await _run_until(queue, ended)

    assert await _failures(core) == []
    assert (await layer_db.episode_speakers(FEED, "ep")).printed == {
        "v1": (host, "Nilay Patel")
    }


async def _recognised(
    core: SqlalchemyCore,
    download_id: str,
    prints: dict[str, list[float]],
    feed_id: str = FEED,
) -> Download:
    """Publish a transcript of ``download_id`` with these voice prints, recognised as the queue does."""
    download_db = DownloadDatabase(core)
    await download_db.queue_transcriptions(feed_id, [download_id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None and taken.id == download_id
    raw = RawTranscript(
        version=1,
        duration=2.0,
        models={},
        words=[],
        turns=[],
        voices=[
            RawVoice(label=label, words=1, voiceprint=p) for label, p in prints.items()
        ],
    )
    await download_db.finish_transcription(
        taken,
        audio_seconds=2,
        seconds=1,
        words=1,
        speakers=len(prints),
        recognise=TranscriptionQueue._recogniser(taken, raw),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(feed_id, download_id)


async def _name(core: SqlalchemyCore, episode: Download, label: str, name: str) -> int:
    """Name the speaker of an episode's label, as the editor does, and return its ID."""
    layer_db = LayerDatabase(core)
    speaker = (await layer_db.episode_speakers(FEED, episode.id)).printed[label][0]
    assert episode.transcribed_at is not None
    await layer_db.commit_edit(
        FEED,
        episode.id,
        episode.transcribed_at,
        opened=(await layer_db.layers([(FEED, episode.id)]))[FEED, episode.id].digest(),
        speakers={
            label: speaker_id
            for label, (speaker_id, _) in (
                await layer_db.episode_speakers(FEED, episode.id)
            ).printed.items()
        },
        fixes=[],
        remembered=[],
        moves=[],
        changes=[NameSpeaker(speaker, name)],
        event=transcript_edited(episode, "openai:test", 1, None, 0, 0, 1, 0, 0, None),
    )
    return speaker


# Two people's prints, 0.2 alike, and the print of a voice that holds both,
# which each of them is 0.77 like: above the 0.73 that recognises a speaker.
_DOUG = voiceprint(1.0)
_ATRIOC = voiceprint(0.2, 0.98)
_BOTH = voiceprint(1.2, 0.98)


@pytest.mark.asyncio
async def test_a_voice_is_recognised_among_its_own_podcasts_speakers_alone(
    core: SqlalchemyCore,
) -> None:
    """The same voice on another podcast starts a speaker there, which that podcast's later episodes then take."""
    other = "other"
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=other,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/other",
            last_successful_sync=datetime(2026, 10, 1, tzinfo=UTC),
            transcribe=True,
        )
    )
    for download_id in ("guest", "again"):
        await seed_download(
            DownloadDatabase(core),
            make_download(
                download_id,
                DownloadStatus.DOWNLOADED,
                download_id,
                datetime(2026, 11, 2, tzinfo=UTC),
                other,
            ),
        )
    host = await _recognised(core, "ep", {"v1": _DOUG})

    await _recognised(core, "guest", {"v1": _DOUG}, other)
    await _recognised(core, "again", {"v1": _DOUG}, other)

    layer_db = LayerDatabase(core)
    ours = (await layer_db.episode_speakers(FEED, host.id)).printed["v1"]
    guest = (await layer_db.episode_speakers(other, "guest")).printed["v1"]
    again = (await layer_db.episode_speakers(other, "again")).printed["v1"]
    assert guest[0] != ours[0]
    assert again == guest


@pytest.mark.asyncio
async def test_a_redo_that_hears_two_people_apart_gives_them_two_speakers(
    core: SqlalchemyCore,
) -> None:
    """A voice the first transcript gave two people is forgotten, name and all, when a redo tells them apart."""
    first = await _recognised(core, "ep", {"v1": _BOTH})
    await _name(core, first, "v1", "DougDoug")

    await _recognised(core, "ep", {"v2": _DOUG, "v3": _ATRIOC})

    speakers = await LayerDatabase(core).episode_speakers(FEED, "ep")
    assert speakers.printed["v2"][0] != speakers.printed["v3"][0]
    assert {name for _, name in speakers.printed.values()} == {None}
    assert speakers.names == {}


@pytest.mark.asyncio
async def test_a_redo_keeps_a_speaker_it_named_that_other_episodes_joined(
    core: SqlalchemyCore,
) -> None:
    """The episode's own voice is forgotten, but its speaker keeps a later episode's voice, its name, and recognises the redo by it."""
    first = await _recognised(core, "ep", {"v1": _BOTH})
    host = await _name(core, first, "v1", "DougDoug")
    await seed_download(
        DownloadDatabase(core),
        make_download(
            "later",
            DownloadStatus.DOWNLOADED,
            "Later",
            datetime(2026, 11, 2, tzinfo=UTC),
            FEED,
        ),
    )
    await _recognised(core, "later", {"v1": _DOUG})

    await _recognised(core, "ep", {"v2": _DOUG, "v3": _ATRIOC})

    layer_db = LayerDatabase(core)
    assert (await layer_db.episode_speakers(FEED, "later")).printed == {
        "v1": (host, "DougDoug")
    }
    printed = (await layer_db.episode_speakers(FEED, "ep")).printed
    assert printed["v2"] == (host, "DougDoug")
    assert printed["v3"][0] != host and printed["v3"][1] is None


async def _transcribed_before_speakers(
    core: SqlalchemyCore, paths: PathManager
) -> Download:
    """Store a transcript of ``ep`` with one voice and no voices recorded for it."""
    download_db = DownloadDatabase(core)
    raw = paths.raw_transcript_path(FEED, "ep")
    raw.parent.mkdir(parents=True)
    raw.write_text(
        RawTranscript(
            version=1,
            duration=2.0,
            models={},
            words=[RawWord(start=0.5, end=0.9, text="Hello.")],
            turns=[RawTurn(start=0.0, end=1.0, label="v1")],
            voices=[RawVoice(label="v1", words=1, voiceprint=voiceprint(0.6, 0.8))],
        ).model_dump_json()
    )
    await queue_untranscribed(download_db, FEED)
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None
    await download_db.finish_transcription(
        taken,
        audio_seconds=2,
        seconds=1,
        words=1,
        speakers=1,
        recognise=recognised_as([]),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(FEED, "ep")


@pytest.mark.asyncio
async def test_the_queue_first_recognises_the_voices_of_earlier_transcriptions(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An episode transcribed before speakers existed gets its voices at the next start."""
    await _transcribed_before_speakers(core, paths)
    layer_db = LayerDatabase(core)
    queue = _queue(core, paths)

    async def recognised() -> bool:
        return bool(await stored_prints(core))

    await _run_until(queue, recognised)

    assert await layer_db.transcribed_without_voices() == []
    assert queue.voices_recognised.is_set()


@pytest.mark.asyncio
async def test_voices_recognised_before_a_later_episode_fails_still_reach_search(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """The index is asked to sync once when an episode was recorded and a later one raised."""
    ep = await _transcribed_before_speakers(core, paths)
    queue = _queue(core, paths)
    layer_db = queue._layer_db
    record_voices = layer_db.record_voices
    calls = 0

    async def record_then_fail(*args: Any) -> None:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise DatabaseOperationError("Disk full.")
        await record_voices(*args)

    with (
        patch.object(
            layer_db, "transcribed_without_voices", AsyncMock(return_value=[ep, ep])
        ),
        patch.object(layer_db, "record_voices", record_then_fail),
        pytest.raises(DatabaseOperationError),
    ):
        await queue._recognise_earlier_episodes()

    assert await stored_prints(core)
    assert cast(MagicMock, queue._index).request_sync.call_count == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_an_episode_that_cannot_be_published_fails_and_the_queue_moves_on(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A transcript with nowhere to go fails its episode once; the next is still taken."""
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        make_download(
            "ep2",
            DownloadStatus.DOWNLOADED,
            "Ep 2",
            datetime(2026, 11, 2, tzinfo=UTC),
            FEED,
        ),
    )
    for download_id in ("ep", "ep2"):
        await _write_media(paths, download_id, "speech")
    blocked = paths.raw_transcript_path(FEED, "ep").parent
    blocked.parent.mkdir(parents=True)
    blocked.write_text("a file where the feed's folder goes")
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def both_failed() -> bool:
        return bool(await _failures(core, "ep")) and bool(await _failures(core, "ep2"))

    await _run_until(queue, both_failed)

    assert len(await _failures(core, "ep")) == 1
    assert len(await _failures(core, "ep2")) == 1
    assert await download_db.next_transcription(excluding=[]) is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_stopping_the_queue_mid_episode_stops_the_worker_and_keeps_it_queued(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """Cancelling kills the worker's whole process group and empties its scratch space."""
    download_db = DownloadDatabase(core)
    await _write_media(paths, "ep", "hang")
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)
    task = asyncio.create_task(queue.run())
    worker, child = await _hung_worker(paths)

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    queued = await download_db.next_transcription(excluding=[])
    assert queued is not None and queued.id == "ep"
    assert not _alive(worker) and not _alive(child)
    assert _scratch(paths) == []
    assert await _failures(core) == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_a_killed_worker_fails_its_episode_and_leaves_nothing_behind(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A worker killed from outside, as the kernel does on running out of memory, fails the episode."""
    download_db = DownloadDatabase(core)
    await _write_media(paths, "ep", "hang")
    await queue_untranscribed(download_db, FEED)
    queue = _queue(core, paths)

    async def failed() -> bool:
        return bool(await _failures(core))

    task = asyncio.create_task(queue.run())
    try:
        worker, child = await _hung_worker(paths)
        os.kill(worker, signal.SIGKILL)
        async with asyncio.timeout(30):
            while not await failed():
                await asyncio.sleep(0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert await _failures(core) == [
        "Transcription failed: the transcriber was killed, most likely for "
        "running out of memory."
    ]
    assert not _alive(child)
    assert _scratch(paths) == []


async def _seed_episodes(
    core: SqlalchemyCore, paths: PathManager, **media: str
) -> None:
    """Store a downloaded episode for each keyword, the later ones published later, and queue them all."""
    download_db = DownloadDatabase(core)
    for day, (download_id, content) in enumerate(media.items(), start=1):
        if download_id != "ep":
            await seed_download(
                download_db,
                make_download(
                    download_id,
                    DownloadStatus.DOWNLOADED,
                    download_id,
                    datetime(2026, 11, day, tzinfo=UTC),
                    FEED,
                ),
            )
        await _write_media(paths, download_id, content)
    await queue_untranscribed(download_db, FEED)


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_two_workers_transcribe_two_different_episodes_and_both_stop_on_cancel(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """Two workers take the two newest episodes, never one twice, the third waits, and cancelling kills both."""
    await _seed_episodes(core, paths, ep="hang", ep2="hang", ep3="hang")
    queue = _queue(core, paths, workers=2)
    task = asyncio.create_task(queue.run())
    try:
        hung = [await _hung_worker(paths, d) for d in ("ep3", "ep2")]
        await asyncio.sleep(0.3)
        status = await queue.status()
        starts = await _starts(paths)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert sorted(starts) == ["ep2", "ep3"]
    assert sorted(d.id for d in status.current) == ["ep2", "ep3"]
    assert status.queued == 1
    assert not any(_alive(pid) for pids in hung for pid in pids)
    assert _scratch(paths) == []
    assert await DownloadDatabase(core).count_queued_transcriptions(excluding=[]) == 3
    assert await _failures(core) == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("stand_in")
async def test_a_free_worker_takes_the_next_episode_while_the_other_is_busy(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """While one worker holds a long episode, the other transcribes the rest, each once, and the models are fetched by one worker at a time."""
    await _seed_episodes(core, paths, ep="speech", ep2="speech", ep3="hang")
    queue = _queue(core, paths, workers=2)
    fetching = 0
    most_fetching = 0

    async def fetch(_: Path) -> None:
        nonlocal fetching, most_fetching
        fetching += 1
        most_fetching = max(most_fetching, fetching)
        await asyncio.sleep(0.1)
        fetching -= 1

    async def rest_transcribed() -> bool:
        return all(
            [await _events(core, EventType.TRANSCRIBED, d) for d in ("ep", "ep2")]
        )

    with patch("anypod.transcription.queue.ensure_models", new=fetch):
        await _run_until(queue, rest_transcribed)

    assert sorted(await _starts(paths)) == ["ep", "ep2", "ep3"]
    assert most_fetching == 1
    for download_id in ("ep", "ep2"):
        assert len(await _events(core, EventType.TRANSCRIBED, download_id)) == 1
    assert await _events(core, EventType.TRANSCRIBED, "ep3") == []


def test_the_server_does_not_import_the_speech_stack() -> None:
    """Importing the server and its queue leaves NumPy and sherpa-onnx unloaded."""
    loaded = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, anypod.cli.default, anypod.transcription.queue; "
            "print(sorted({'numpy', 'sherpa_onnx'} & set(sys.modules)))",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()

    assert loaded == "[]"
