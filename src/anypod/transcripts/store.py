"""Where each episode's transcript comes from, and how its readers load it.

This is the one place that knows how a transcript is stored. Everything that
reads one, the tools, the search index and the RSS, asks here which
transcript a download has and loads it as sentences. The search index loads it
as it was heard instead, before its spellings and names, and reads its
version: a value that changes whenever what was heard does, so the index knows
to read it again. A transcript is the source's captions, stored as a WebVTT file, or
anypod's own, stored as a raw transcript and rendered on each load with the
layers that apply to it: its podcast's remembered spellings, its own fixes
and its voices' names. Once anypod has transcribed an episode, its own
transcript is the one it has.
"""

import asyncio
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

from ..db import LayerDatabase
from ..db.types import Download, DownloadStatus, Move
from ..exceptions import TranscriptReadError, describe_error
from ..path_manager import PathManager
from .captions import parse_captions
from .layers import SpokenWord, move
from .raw import RawTranscript
from .render import label_numbers, render, spoken_words
from .transcript import Sentence, Transcript, TranscriptKind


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


def _heard_version(file_version: str, moves: Sequence[Move]) -> str:
    """Identify one version of a transcript as heard by its file and who its moves say speaks."""
    if not moves:
        return file_version
    made = [[m.first, m.last, m.label, m.transcript] for m in moves]
    digest = hashlib.sha256(json.dumps(made).encode()).hexdigest()[:16]
    return f"{file_version} {digest}"


@dataclass(frozen=True, slots=True)
class HeardTranscript:
    """A transcript before its spellings are corrected and its speakers named.

    Attributes:
        kind: Who made it: the source, or anypod.
        version: Identifies it: its file, and the moves that say who speaks.
        words: Anypod's words as transcribed, each with the label that says
            it after the moves; empty for the source's captions.
        numbers: ``Speaker 1``, ``Speaker 2`` by label; empty for captions.
        sentences: The sentences of the source's captions, which nothing
            corrects; empty for anypod's.
    """

    kind: TranscriptKind
    version: str
    words: Sequence[SpokenWord]
    numbers: Mapping[str, str]
    sentences: Sequence[Sentence]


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
        if kind == TranscriptKind.SOURCE:
            return await self._read(download, kind, lambda: _read_captions(path))
        layers = (await self._layers.layers([key]))[key]
        return await self._read(download, kind, lambda: render(read_raw(path), layers))

    async def load_heard(self, download: Download) -> HeardTranscript:
        """Load a download's transcript as it was transcribed, for the search index.

        Its version is of the file and moves this load read, so a reader that
        stores it is never left holding one version under another's.

        Args:
            download: A download whose ``transcript_kind`` is not NONE.

        Returns:
            The transcript, without its spellings and names.

        Raises:
            FileNotFoundError: If its file is gone.
            TranscriptReadError: If its file cannot be read as a transcript.
        """
        kind, path = await self._path(download)
        key = (download.feed_id, download.id)
        moves = (
            (await self._layers.moves([key])).get(key, ())
            if kind == TranscriptKind.ANYPOD
            else ()
        )

        def read() -> HeardTranscript:
            # The version is taken before the file is read: one replaced in
            # between is newer than its version says, and is read again.
            version = _heard_version(_file_version(kind, path), moves)
            if kind == TranscriptKind.SOURCE:
                return HeardTranscript(
                    kind, version, (), {}, _read_captions(path).sentences
                )
            raw = read_raw(path)
            words = spoken_words(raw)
            return HeardTranscript(
                kind, version, move(words, moves, raw.digest), label_numbers(words), ()
            )

        return await self._read(download, kind, read)

    async def _read[T](
        self, download: Download, kind: TranscriptKind, read: Callable[[], T]
    ) -> T:
        """Read a transcript on a worker thread, naming the episode if it cannot be read."""
        try:
            return await asyncio.to_thread(read)
        except ValueError as e:
            raise TranscriptReadError(
                f"The {kind} transcript of {download.feed_id}/{download.id} "
                f"cannot be read: {describe_error(e)}",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

    async def heard_versions(
        self, downloads: list[Download]
    ) -> dict[tuple[str, str], str]:
        """Read the version of each download's transcript as heard.

        It changes when the transcript's file does, or when an edit gives a
        passage of it to another voice. Spellings and names leave it alone.

        Args:
            downloads: Downloads whose ``transcript_kind`` is not NONE.

        Returns:
            Each download's ``HeardTranscript.version``, by feed ID and
            download ID; one whose file is gone is left out.
        """
        paths = {(d.feed_id, d.id): await self._path(d) for d in downloads}
        moves = await self._layers.moves(
            [key for key, (kind, _) in paths.items() if kind == TranscriptKind.ANYPOD]
        )

        def read() -> dict[tuple[str, str], str]:
            found: dict[tuple[str, str], str] = {}
            for key, (kind, path) in paths.items():
                with suppress(FileNotFoundError):
                    found[key] = _heard_version(
                        _file_version(kind, path), moves.get(key, ())
                    )
            return found

        return await asyncio.to_thread(read)
