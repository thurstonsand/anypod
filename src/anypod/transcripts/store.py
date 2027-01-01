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
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from ..db import LayerDatabase
from ..db.types import Download, DownloadStatus, Layers
from ..exceptions import TranscriptReadError, describe_error
from ..path_manager import PathManager
from .captions import parse_captions
from .layers import SpellingsSaid, heard_text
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


def _file_version(kind: TranscriptKind, path: Path) -> str:
    """Identify one version of a transcript's file by its modification time and size."""
    stat = path.stat()
    return f"{kind} {path.name} {stat.st_mtime_ns} {stat.st_size}"


def _fingerprint(file_version: str, layers: Layers | None) -> str:
    """Identify one version of a transcript by its file and its layers."""
    return file_version if layers is None else f"{file_version} {layers.digest()}"


@dataclass(frozen=True, slots=True)
class Reading:
    """What tells whether an episode of anypod's reads the same after its layers change.

    Attributes:
        digest: Identifies its file and the layers that may change a word of
            it. Two readings with equal digests have the same sentences.
        heard: Its words as transcribed, as ``heard_text`` writes them.
    """

    digest: str
    heard: str


@dataclass(frozen=True, slots=True)
class LoadedTranscript:
    """A transcript, with what identifies the version that was loaded.

    Attributes:
        transcript: The transcript.
        fingerprint: Its fingerprint.
        reading: Its reading; None for the source's captions, which have no
            layers.
    """

    transcript: Transcript
    fingerprint: str
    reading: Reading | None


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
        return (await self.load_with_fingerprint(download)).transcript

    async def load_with_fingerprint(self, download: Download) -> LoadedTranscript:
        """Load a download's transcript with the fingerprint of what was loaded.

        The fingerprint is of the file and layers this load read, so a reader
        that stores it with the transcript, such as the search index, is
        never left holding one version under another's fingerprint.

        Args:
            download: A download whose ``transcript_kind`` is not NONE.

        Returns:
            The transcript, its fingerprint and its reading.

        Raises:
            FileNotFoundError: If its file is gone.
            TranscriptReadError: If its file cannot be read as a transcript.
        """
        kind, path = await self._path(download)
        key = (download.feed_id, download.id)
        layers = (
            (await self._layers.layers([key]))[key]
            if kind == TranscriptKind.ANYPOD
            else None
        )

        def read() -> LoadedTranscript:
            # The file is fingerprinted before it is read: one replaced in
            # between is newer than its fingerprint says, and is read again.
            version = _file_version(kind, path)
            fingerprint = _fingerprint(version, layers)
            if layers is None:
                return LoadedTranscript(_read_captions(path), fingerprint, None)
            raw = read_raw(path)
            heard = heard_text(word.text for word in raw.words)
            said = SpellingsSaid([layers]).within(layers, heard)
            return LoadedTranscript(
                render(raw, said),
                fingerprint,
                Reading(_fingerprint(version, said), heard),
            )

        try:
            return await asyncio.to_thread(read)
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
                    found[key] = _fingerprint(
                        _file_version(kind, path), layers.get(key)
                    )
                except FileNotFoundError:
                    continue
            return found

        return await asyncio.to_thread(read)

    async def reread(
        self, downloads: list[Download], heard: Mapping[tuple[str, str], str]
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Work out how episodes of anypod's read now, without reading their files.

        Args:
            downloads: Downloads whose ``transcript_kind`` is ANYPOD.
            heard: The ``Reading.heard`` of each, as it was last loaded.

        Returns:
            Each download's fingerprint and the digest of its reading, by feed
            ID and download ID; one whose file is gone is left out. When the
            digest is that of an earlier load, so are the sentences.
        """
        paths = {(d.feed_id, d.id): await self._path(d) for d in downloads}
        layers = await self._layers.layers(list(paths))

        def read() -> dict[tuple[str, str], tuple[str, str]]:
            said = SpellingsSaid(layers.values())
            found: dict[tuple[str, str], tuple[str, str]] = {}
            for key, (kind, path) in paths.items():
                try:
                    version = _file_version(kind, path)
                except FileNotFoundError:
                    continue
                found[key] = (
                    _fingerprint(version, layers[key]),
                    _fingerprint(version, said.within(layers[key], heard[key])),
                )
            return found

        return await asyncio.to_thread(read)
