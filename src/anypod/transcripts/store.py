"""Where each episode's transcript comes from, and how its readers load it.

This is the one place that knows how a transcript is stored. Everything that
reads one, the tools and the search index, asks here which transcript a
download has, loads it as sentences, and reads its fingerprint: a value that
changes whenever the transcript does, so the index knows to read it again.
Today the only transcripts are the source's captions, stored as files.
"""

import asyncio
from pathlib import Path

from ..db.types import Download, DownloadStatus
from ..path_manager import PathManager
from .captions import parse_captions
from .transcript import Transcript, TranscriptKind


def transcript_kind(download: Download) -> TranscriptKind:
    """Say which transcript a download has.

    A download has its source's captions while its media is downloaded and
    the captions were fetched; pruning or removing it deletes them.

    Args:
        download: The download's row.

    Returns:
        The kind of transcript it has, or NONE.
    """
    if (
        download.status == DownloadStatus.DOWNLOADED
        and download.transcript_lang
        and download.transcript_ext
    ):
        return TranscriptKind.SOURCE
    return TranscriptKind.NONE


def _read_captions(path: Path) -> Transcript:
    """Read a captions file as a transcript."""
    text = path.read_text(encoding="utf-8", errors="replace")
    return Transcript(
        kind=TranscriptKind.SOURCE, tenths=False, sentences=parse_captions(text)
    )


def _fingerprint(path: Path) -> str:
    """Identify one version of a file by its modification time and size."""
    stat = path.stat()
    return f"{path.name} {stat.st_mtime_ns} {stat.st_size}"


class TranscriptStore:
    """Load downloads' transcripts and tell when they change.

    Attributes:
        _paths: Locates transcript files.
    """

    def __init__(self, paths: PathManager) -> None:
        self._paths = paths

    async def _captions_path(self, download: Download) -> Path:
        """Return the path of a download's captions file."""
        assert download.transcript_lang and download.transcript_ext
        return await self._paths.transcript_path(
            download.feed_id,
            download.id,
            download.transcript_lang,
            download.transcript_ext,
        )

    async def load(self, download: Download) -> Transcript:
        """Load a download's transcript as sentences.

        Args:
            download: A download whose ``transcript_kind`` is not NONE.

        Returns:
            The transcript.

        Raises:
            FileNotFoundError: If its file is gone, such as when a run pruned
                the download after its row was read.
        """
        path = await self._captions_path(download)
        return await asyncio.to_thread(_read_captions, path)

    async def fingerprints(
        self, downloads: list[Download]
    ) -> dict[tuple[str, str], str]:
        """Read the fingerprint of each download's transcript.

        Args:
            downloads: Downloads whose ``transcript_kind`` is not NONE.

        Returns:
            Each download's fingerprint, by feed ID and download ID; one whose
            file is gone is left out.
        """
        paths = {
            (download.feed_id, download.id): await self._captions_path(download)
            for download in downloads
        }

        def read() -> dict[tuple[str, str], str]:
            found: dict[tuple[str, str], str] = {}
            for key, path in paths.items():
                try:
                    found[key] = f"{TranscriptKind.SOURCE} {_fingerprint(path)}"
                except FileNotFoundError:
                    continue
            return found

        return await asyncio.to_thread(read)
