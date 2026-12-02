"""Transcripts for tests: the source's captions as WebVTT, and anypod's raw transcript, stored as a download's."""

from datetime import UTC, datetime

from anypod.db import DownloadDatabase
from anypod.db.types import Download, TranscriptSource
from anypod.path_manager import PathManager
from anypod.transcripts import RawTranscript, RawTurn, RawWord

from .downloads import seed_download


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
