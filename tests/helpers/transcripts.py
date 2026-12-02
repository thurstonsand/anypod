"""Source captions for tests: WebVTT text, and stored as a download's transcript."""

from anypod.db import DownloadDatabase
from anypod.db.types import Download, TranscriptSource
from anypod.path_manager import PathManager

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
