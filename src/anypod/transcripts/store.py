"""Where each episode's transcript comes from, and how its readers load it.

This is the one place that knows how a transcript is stored. Everything that
reads one, the tools, the search index and the RSS, asks here which
transcript a download has, loads it as sentences, and reads its fingerprint:
a value that changes whenever the transcript does, so the index knows to read
it again. A transcript is the source's captions, stored as a WebVTT file, or
anypod's own, stored as a raw transcript and rendered on each load with the
layers that apply to it: its podcast's remembered spellings, its own fixes
and its voices' names. Once anypod has transcribed an episode, its own
transcript is the one it has.
"""

import asyncio
from pathlib import Path

from ..db import LayerDatabase
from ..db.types import Download, DownloadStatus, Layers
from ..exceptions import TranscriptReadError, describe_error
from ..path_manager import PathManager
from .captions import parse_captions
from .raw import RawTranscript
from .render import render
from .transcript import Transcript, TranscriptKind


def transcript_kind(download: Download) -> TranscriptKind:
    """Say which transcript a download has.

    A download has a transcript while its media is downloaded: anypod's own
    once anypod transcribed it, otherwise its source's captions if they were
    fetched. Pruning or removing it deletes the captions.

    Args:
        download: The download's row.

    Returns:
        The kind of transcript it has, or NONE.
    """
    if download.status != DownloadStatus.DOWNLOADED:
        return TranscriptKind.NONE
    if download.transcribed_at is not None:
        return TranscriptKind.ANYPOD
    if download.transcript_lang and download.transcript_ext:
        return TranscriptKind.SOURCE
    return TranscriptKind.NONE


def read_raw(path: Path) -> RawTranscript:
    """Read a raw transcript file.

    Args:
        path: The file.

    Returns:
        The raw transcript.
    """
    return RawTranscript.model_validate_json(path.read_bytes())


def _read_captions(path: Path) -> Transcript:
    """Read the source's captions as sentences."""
    text = path.read_text(encoding="utf-8", errors="replace")
    return Transcript(
        kind=TranscriptKind.SOURCE, tenths=False, sentences=parse_captions(text)
    )


def _fingerprint(kind: TranscriptKind, path: Path) -> str:
    """Identify one version of a transcript by its file's modification time and size."""
    stat = path.stat()
    return f"{kind} {path.name} {stat.st_mtime_ns} {stat.st_size}"


class TranscriptStore:
    """Load downloads' transcripts and tell when they change.

    Attributes:
        _paths: Locates transcript files.
        _layers: Reads the layers over anypod's transcripts.
    """

    def __init__(self, paths: PathManager, layers: LayerDatabase) -> None:
        self._paths = paths
        self._layers = layers

    async def _path(self, download: Download) -> tuple[TranscriptKind, Path]:
        """Return the kind of a download's transcript and its file."""
        kind = transcript_kind(download)
        match kind:
            case TranscriptKind.ANYPOD:
                return kind, self._paths.raw_transcript_path(
                    download.feed_id, download.id
                )
            case TranscriptKind.SOURCE:
                assert download.transcript_lang and download.transcript_ext
                return kind, await self._paths.transcript_path(
                    download.feed_id,
                    download.id,
                    download.transcript_lang,
                    download.transcript_ext,
                )
            case TranscriptKind.NONE:
                raise ValueError(f"Download {download.id} has no transcript.")

    async def load(self, download: Download) -> Transcript:
        """Load a download's transcript as sentences.

        Args:
            download: A download whose ``transcript_kind`` is not NONE.

        Returns:
            The transcript.

        Raises:
            FileNotFoundError: If its file is gone, such as when a run pruned
                the download after its row was read.
            TranscriptReadError: If its file cannot be read as a transcript,
                such as a raw transcript cut short or of another version.
        """
        kind, path = await self._path(download)
        key = (download.feed_id, download.id)
        layers = (
            (await self._layers.layers([key]))[key]
            if kind == TranscriptKind.ANYPOD
            else None
        )
        try:
            if layers is not None:
                raw = await asyncio.to_thread(read_raw, path)
                return await asyncio.to_thread(render, raw, layers)
            return await asyncio.to_thread(_read_captions, path)
        except ValueError as e:
            raise TranscriptReadError(
                f"The {kind} transcript of {download.feed_id}/{download.id} "
                f"cannot be read: {describe_error(e)}",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

    async def fingerprints(
        self, downloads: list[Download]
    ) -> dict[tuple[str, str], str]:
        """Read the fingerprint of each download's transcript.

        Anypod's transcript changes when its raw file does or when any layer
        over it does, such as a name given to one of its voices or a
        spelling its podcast remembers.

        Args:
            downloads: Downloads whose ``transcript_kind`` is not NONE.

        Returns:
            Each download's fingerprint, by feed ID and download ID; one whose
            file is gone is left out.
        """
        paths = {
            (download.feed_id, download.id): await self._path(download)
            for download in downloads
        }
        layers: dict[tuple[str, str], Layers] = await self._layers.layers(
            [key for key, (kind, _) in paths.items() if kind == TranscriptKind.ANYPOD]
        )

        def read() -> dict[tuple[str, str], str]:
            found: dict[tuple[str, str], str] = {}
            for key, (kind, path) in paths.items():
                try:
                    found[key] = _fingerprint(kind, path)
                except FileNotFoundError:
                    continue
                if key in layers:
                    found[key] += f" {layers[key].digest()}"
            return found

        return await asyncio.to_thread(read)
