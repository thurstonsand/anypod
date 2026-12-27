"""Transcripts for tests: the source's captions as WebVTT, and anypod's raw transcript, stored as a download's."""

from collections.abc import Sequence
from datetime import UTC, datetime
from unittest.mock import AsyncMock

from anypod.db import DownloadDatabase
from anypod.db.layer_db import EpisodeVoice
from anypod.db.types import Download, TranscriptSource
from anypod.path_manager import PathManager
from anypod.transcripts.raw import RawTranscript, RawTurn, RawVoice, RawWord

from .downloads import seed_download
from .voices import recognised_as, voiceprint


def _timestamp(seconds: float) -> str:
    """Write seconds as a WebVTT timestamp."""
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{int(hours):02}:{int(minutes):02}:{secs:06.3f}"


def captions(*cues: tuple[float, float, str]) -> str:
    """Write cues, each a start, an end and its text, as a WebVTT file."""
    blocks = [
        f"{_timestamp(start)} --> {_timestamp(end)}\n{text}"
        for start, end, text in cues
    ]
    return "WEBVTT\n\n" + "\n\n".join(blocks) + "\n"


async def store_captions(
    download_db: DownloadDatabase,
    path_manager: PathManager,
    download: Download,
    text: str,
) -> Download:
    """Write a download's captions file and store the download as having it.

    Args:
        download_db: The database to store the download in.
        path_manager: Locates the transcript file.
        download: The download, in the status the test needs.
        text: The captions, as WebVTT.

    Returns:
        The download as stored.
    """
    path = await path_manager.transcript_path(
        download.feed_id, download.id, "en", "vtt"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    stored = download.model_copy(
        update={
            "transcript_lang": "en",
            "transcript_ext": "vtt",
            "transcript_source": TranscriptSource.AUTO,
        }
    )
    await seed_download(download_db, stored)
    return stored


async def store_raw_transcript(
    download_db: DownloadDatabase,
    path_manager: PathManager,
    download: Download,
    words: list[RawWord],
    turns: list[RawTurn],
) -> Download:
    """Write anypod's raw transcript of a download and store it as transcribed.

    Args:
        download_db: The database to store the download in.
        path_manager: Locates the raw transcript file.
        download: The download, in the status the test needs.
        words: Every word, in order.
        turns: The diarizer's stretches of speech, in order.

    Returns:
        The download as stored.
    """
    raw = RawTranscript(
        version=1,
        duration=download.duration,
        models={"transcriber": "test"},
        words=words,
        turns=turns,
        voices=[],
    )
    path = path_manager.raw_transcript_path(download.feed_id, download.id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(raw.model_dump_json())
    stored = download.model_copy(update={"transcribed_at": datetime.now(UTC)})
    await seed_download(download_db, stored)
    return stored


async def record_transcribed(
    download_db: DownloadDatabase,
    feed_id: str,
    download_id: str,
    voices: Sequence[EpisodeVoice],
) -> Download:
    """Queue a stored episode, take it and finish it, as the queue does with a transcript in place.

    Args:
        download_db: The database.
        feed_id: The episode's feed.
        download_id: The episode, the only one queued.
        voices: What its voices are recognised as.

    Returns:
        The download as stored.
    """
    await download_db.queue_transcriptions(feed_id, [download_id])
    taken = await download_db.next_transcription(excluding=[])
    assert taken is not None and taken.id == download_id
    await download_db.finish_transcription(
        taken,
        audio_seconds=60,
        seconds=5,
        words=25,
        speakers=2,
        recognise=recognised_as(voices),
        publish=AsyncMock(),
    )
    return await download_db.get_download_by_id(feed_id, download_id)


def raw_conversation(conversation: Sequence[tuple[str, str]]) -> RawTranscript:
    """Build the raw transcript of a talk between v1 and v2, one word every half second.

    Args:
        conversation: Each turn's label and what it says, in order.

    Returns:
        The transcript, 60 seconds long, with a voice print for v1 and v2.
    """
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


_V1_LINE = "Welcome back I am Nilay and Peace go is here with Hassan today"
V2_LINE = "Thanks Nilay it is good to be here with Hassan again"


def two_speaker_transcript() -> RawTranscript:
    """Build an episode of 60 words from v1, 38 from v2 and a stray 2 from v3, each in one stretch."""
    return raw_conversation(
        [
            ("v1", f"{_V1_LINE} " * 4 + "Welcome back I am Nilay and Peace go"),
            ("v2", f"{V2_LINE} " * 3 + "Thanks Nilay it is good"),
            ("v3", "Producer note."),
        ]
    )
