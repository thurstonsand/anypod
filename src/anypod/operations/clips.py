"""Clip operations: cut a clip from an episode, list clips, and remove one.

A clip is identified by what it was cut as: its episode, title and
``audio_only``, where it was cut and its captions, omitted ones settled to the
default. On an episode anypod transcribed, a cut starts and ends on whole
words: at the start of the word that starts nearest ``start`` and the end of
the word that ends nearest ``end``, each when there is one within
``SNAP_SECONDS``. The same arguments come to the same cut, so cutting the same
again returns the same clip. Cutting holds while the clip renders, up to the
caller's wait; a clip still rendering after that keeps rendering, and its
``note`` says about how long it has left.
"""

import asyncio
from datetime import UTC, datetime
import math
import secrets

from pydantic import BaseModel

from ..clips import ClipLibrary, media_ext, said_in
from ..config import ConfigStore
from ..db import ClipDatabase, DownloadDatabase, FeedDatabase
from ..db.types import Clip, ClipCaptions, ClipStatus, Download, DownloadStatus
from ..exceptions import InvalidArgumentsError, OperationRefusedError, UnknownClipError
from ..ffprobe import FFProbe
from ..path_manager import PathManager
from ..transcripts import (
    SearchQuery,
    Transcript,
    TranscriptKind,
    TranscriptStore,
    format_time,
    parse_query,
    quantize,
    source_url_at,
    transcript_kind,
)
from ..transcripts.query import words_of
from .feed_checks import require_downloads, require_known_feed

LIST_LIMIT = 20
"""The most clips one listing returns."""

SNAP_SECONDS = 1.0
"""How far from ``start`` or ``end`` a cut looks for a word to start or end on."""

WORD_LEAD_SECONDS = 0.1
"""How much of the silence before a clip's first word and after its last the cut keeps."""

_WORD_TIMED = (ClipCaptions.HIGHLIGHT, ClipCaptions.POP)
"""The caption styles that time each word, which a ``source`` transcript cannot."""


class ClipResult(BaseModel):
    """One clip, with its links.

    Attributes:
        clip_id: The clip identifier.
        title: Shown on its page.
        feed_id: The feed identifier.
        download_id: The episode it was cut from.
        episode_title: The episode's title.
        start: Where it starts in the episode.
        end: Where it ends in the episode.
        duration: How long it is.
        video: Whether it has the picture.
        captions: The captions burned into its picture.
        status: Whether its file is ready.
        note: While it renders, about how long it has left; null when ready.
        url: Its page.
        file_url: Its media file.
        source_url_at_start: The episode at its source, opened at ``start``,
            or None when the source's links cannot carry a time.
        first_sentence: The first sentence said in it, or None when the
            episode has no transcript.
        last_sentence: The last sentence said in it, or None when the episode
            has no transcript.
        created: When it was cut.
    """

    clip_id: str
    title: str
    feed_id: str
    download_id: str
    episode_title: str
    start: str
    end: str
    duration: str
    video: bool
    captions: ClipCaptions
    status: ClipStatus
    note: str | None
    url: str
    file_url: str
    source_url_at_start: str | None
    first_sentence: str | None
    last_sentence: str | None
    created: datetime


class ClipList(BaseModel):
    """Clips cut earlier, newest first.

    Attributes:
        clips: The clips returned.
        total: How many clips match.
        truncated: When more clips match than are returned, how many.
    """

    clips: list[ClipResult]
    total: int
    truncated: str | None


class RemovedClip(BaseModel):
    """A clip that was deleted.

    Attributes:
        clip_id: The clip identifier.
        title: Its title.
    """

    clip_id: str
    title: str


def _shown(seconds: float) -> str:
    """Write a clip's time, with tenths only when it has them."""
    return format_time(seconds, tenths=seconds != int(seconds))


def _on_words(
    transcript: Transcript, start: float, end: float, duration: float
) -> tuple[float, float]:
    """Move a cut's start and end onto whole words, each when one is within a second.

    Each word could start a cut up to ``WORD_LEAD_SECONDS`` before it, in the
    silence short of the word before, and end one as far after it. A word
    whose start is within ``SNAP_SECONDS`` of ``start`` offers its start, and
    one whose end is within it of ``end`` offers its end, unless that place
    falls inside another word. The cut takes the nearest pair of a start and
    an end that holds whole words, its start's word no later than its end's,
    so asking again at the times a cut reports cuts it the same. A side with
    no word near it stays as asked.

    Args:
        transcript: The episode's transcript, timing every word.
        start: Where the cut is asked to start, in seconds.
        end: Where the cut is asked to end, in seconds.
        duration: How long the episode is, in seconds.

    Returns:
        Where to cut, start and end, to the millisecond; as asked when no
        pair of places holds a word.
    """
    words = [word for s in transcript.sentences for word in s.words or ()]

    def inside(at: float) -> bool:
        return any(word.start < at < word.end for word in words)

    starts: list[tuple[int | None, float]] = [
        (i, at)
        for i, word in enumerate(words)
        if abs(word.start - start) <= SNAP_SECONDS
        and not inside(
            at := max(
                min(words[i - 1].end if i else 0.0, word.start),
                word.start - WORD_LEAD_SECONDS,
            )
        )
    ]
    ends: list[tuple[int | None, float]] = [
        (i, at)
        for i, word in enumerate(words)
        if abs(word.end - end) <= SNAP_SECONDS
        and not inside(
            at := min(
                max(words[i + 1].start if i + 1 < len(words) else duration, word.end),
                word.end + WORD_LEAD_SECONDS,
                duration,
            )
        )
    ]
    pairs = [
        (first, last)
        for first in starts or [(None, start)]
        for last in ends or [(None, end)]
        if first[1] < last[1]
        and (first[0] is None or last[0] is None or first[0] <= last[0])
    ]
    if not pairs:
        return start, end
    (_, cut_start), (_, cut_end) = min(
        pairs, key=lambda pair: abs(pair[0][1] - start) + abs(pair[1][1] - end)
    )
    return round(cut_start, 3), round(cut_end, 3)


def _wait_phrase(seconds: float) -> str:
    """Say about how long is left, such as ``2 minutes``."""
    if seconds < 55:
        return f"{max(5, math.ceil(seconds / 5) * 5)} seconds"
    minutes = max(1, round(seconds / 60))
    return "1 minute" if minutes == 1 else f"{minutes} minutes"


def _note(library: ClipLibrary, clip: Clip) -> str | None:
    """Say how long a clip still rendering has left, or None for a ready one."""
    if clip.status == ClipStatus.READY:
        return None
    remaining = library.remaining(clip.id)
    left = "" if remaining is None else f", about {_wait_phrase(remaining)} to go"
    return (
        f"Still rendering{left}. list_clips with this clip_id shows when it is ready."
    )


async def _result(
    clip: Clip,
    download: Download,
    store: TranscriptStore,
    library: ClipLibrary,
    paths: PathManager,
) -> ClipResult:
    """Describe a clip as the tools return it, with what is said in it now."""
    said = await said_in(store, download, clip)
    return ClipResult(
        clip_id=clip.id,
        title=clip.title,
        feed_id=clip.feed_id,
        download_id=clip.download_id,
        episode_title=download.title,
        start=_shown(clip.start),
        end=_shown(clip.end),
        duration=_shown(round(clip.end - clip.start, 1)),
        video=clip.video,
        captions=clip.captions,
        status=clip.status,
        note=_note(library, clip),
        url=paths.clip_url(clip.id, None),
        file_url=paths.clip_url(clip.id, clip.ext),
        source_url_at_start=source_url_at(download.source_url, clip.start),
        first_sentence=said[0].text if said else None,
        last_sentence=said[-1].text if said else None,
        created=clip.created_at,
    )


class CreateClip:
    """Cut a clip from an episode, or return the one cut from the same arguments.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _clip_db: Clip database.
        _store: Loads transcripts, to put a cut on whole words and to say
            what is said in a clip.
        _library: Renders clips.
        _paths: Locates episodes' media and builds clips' URLs.
        _ffprobe: Tells whether an episode has a picture.
        _lock: Lets one call at a time find or store a clip, so the same
            arguments sent twice at once store one clip.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        clip_db: ClipDatabase,
        store: TranscriptStore,
        library: ClipLibrary,
        paths: PathManager,
        ffprobe: FFProbe,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._clip_db = clip_db
        self._store = store
        self._library = library
        self._paths = paths
        self._ffprobe = ffprobe
        self._lock = asyncio.Lock()

    async def _has_picture(self, download: Download) -> bool:
        """Whether an episode's media has a picture."""
        source = await self._paths.media_file_path(
            download.feed_id, download.id, download.ext
        )
        return (
            await self._ffprobe.probe_media_streams(source)
        ).display_size is not None

    async def _choose_captions(
        self, download: Download, audio_only: bool, captions: ClipCaptions | None
    ) -> ClipCaptions:
        """Settle a clip's captions, refusing a style the episode cannot have.

        Omitted, they are ``highlight`` when the clip has a picture and the
        episode anypod's own transcript, and none otherwise.

        Raises:
            OperationRefusedError: If captions are asked for with
                ``audio_only``, on an episode without a transcript, or in a
                style that times each word on a ``source`` transcript.
        """
        kind = transcript_kind(download)
        if captions is None:
            if (
                not audio_only
                and kind == TranscriptKind.ANYPOD
                and await self._has_picture(download)
            ):
                return ClipCaptions.HIGHLIGHT
            return ClipCaptions.NONE
        if captions == ClipCaptions.NONE:
            return captions
        if audio_only:
            raise OperationRefusedError(
                "Captions need a picture. Leave out audio_only or captions."
            )
        if kind == TranscriptKind.NONE:
            raise OperationRefusedError(
                "This episode has no transcript, so it has no captions. "
                "Leave out captions."
            )
        if kind == TranscriptKind.SOURCE and captions in _WORD_TIMED:
            raise OperationRefusedError(
                "highlight and pop need a time for every word, which the "
                "source's captions do not have. Use speakers or none."
            )
        return captions

    async def _new_clip(
        self,
        download: Download,
        start: float,
        end: float,
        title: str,
        audio_only: bool,
        captions: ClipCaptions | None,
    ) -> Clip:
        """Store a clip of an episode as asked, cut on whole words, and start rendering it.

        Raises:
            OperationRefusedError: If the episode's media is not stored,
                ``end`` is past its end, or it cannot have the captions.
        """
        if download.status != DownloadStatus.DOWNLOADED:
            raise OperationRefusedError(
                "This episode's media is not stored, so there is nothing to "
                f"cut. Its status is {download.status}."
            )
        if end > download.duration:
            raise OperationRefusedError(
                "The episode is "
                f"{format_time(download.duration, tenths=False)} long, and "
                f"end is {_shown(end)}."
            )
        settled = await self._choose_captions(download, audio_only, captions)
        cut_start, cut_end = start, end
        if transcript_kind(download) == TranscriptKind.ANYPOD:
            cut_start, cut_end = _on_words(
                await self._store.load(download), start, end, download.duration
            )
        video = not audio_only and (
            settled != ClipCaptions.NONE or await self._has_picture(download)
        )
        now = datetime.now(UTC)
        clip = Clip(
            id=secrets.token_urlsafe(9),
            feed_id=download.feed_id,
            download_id=download.id,
            asked_start=start,
            asked_end=end,
            asked_captions=captions,
            start=cut_start,
            end=cut_end,
            title=title,
            audio_only=audio_only,
            captions=settled,
            video=video,
            ext=media_ext(video),
            status=ClipStatus.RENDERING,
            created_at=now,
            last_opened_at=now,
        )
        await self._clip_db.add_clip(clip)
        self._library.render(clip, download)
        return clip

    async def __call__(
        self,
        feed_id: str,
        download_id: str,
        start: float,
        end: float,
        title: str,
        audio_only: bool,
        captions: ClipCaptions | None,
        wait: float,
    ) -> ClipResult:
        """Return the clip cut from these arguments, cutting it when it is new.

        Args:
            feed_id: The feed identifier.
            download_id: The episode to cut from.
            start: Where the clip starts, in seconds.
            end: Where the clip ends, in seconds.
            title: Shown on the clip's page.
            audio_only: Cut the sound alone from an episode that has a picture.
            captions: The captions to burn into the picture; None for the
                default.
            wait: The longest to hold for the clip to render, in seconds.

        Returns:
            The clip, ``ready`` or still ``rendering``, with where it was cut.

        Raises:
            InvalidArgumentsError: If ``end`` is not after ``start``.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            OperationRefusedError: If the episode's media is not stored,
                ``end`` is past its end, or it cannot have the captions.
            UnknownClipError: If the clip was removed during the hold.
            AnypodError: If rendering the clip failed within the hold.
            DatabaseOperationError: If a database query fails.
        """
        start, end = quantize(start, tenths=True), quantize(end, tenths=True)
        if end <= start:
            raise InvalidArgumentsError(
                f"end ({_shown(end)}) is not after start ({_shown(start)}); "
                "give a later end."
            )
        await require_known_feed(self._config_store, self._feed_db, feed_id)
        [download] = await require_downloads(self._download_db, feed_id, [download_id])
        async with self._lock:
            clip = await self._clip_db.find_clip(
                feed_id, download_id, start, end, audio_only, title, captions
            )
            if clip is None:
                clip = await self._new_clip(
                    download, start, end, title, audio_only, captions
                )
            elif clip.status == ClipStatus.RENDERING:
                # Picks up a render that was lost, as when its request was
                # cancelled after storing the clip; one still going goes on.
                self._library.render(clip, download)
        await self._library.wait(clip.id, wait)
        held = await self._clip_db.get_clip(clip.id)
        if held is None:
            raise UnknownClipError(f'No clip "{clip.id}".', clip_id=clip.id)
        clip = held
        return await _result(clip, download, self._store, self._library, self._paths)


def _matches(query: SearchQuery, *texts: str) -> bool:
    """Whether every requirement of a search is met in one of the texts, and no exclusion."""
    met: set[int] = set()
    for text in texts:
        words = words_of(text)
        if any(term.occurrences(words) for term in query.excluded):
            return False
        met.update(index for index, _, _ in query.matches(words))
    return len(met) == len(query.required)


class ListClips:
    """List clips cut earlier, newest first.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _clip_db: Clip database.
        _store: Loads transcripts.
        _library: Estimates how long rendering clips have left.
        _paths: Builds clips' URLs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        clip_db: ClipDatabase,
        store: TranscriptStore,
        library: ClipLibrary,
        paths: PathManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._clip_db = clip_db
        self._store = store
        self._library = library
        self._paths = paths

    async def __call__(
        self,
        clip_id: str | None,
        feed_id: str | None,
        download_id: str | None,
        query: str | None,
    ) -> ClipList:
        """Return the clips matching every given filter, newest first, 20 at most.

        Args:
            clip_id: Only the clip with this ID; None for every clip.
            feed_id: Only this feed's clips; None for every feed.
            download_id: Only clips of this episode; None for every episode.
            query: Words that must all appear in the clip's title or in what
                is said in it, as ``search_transcripts`` reads them; None for
                every clip.

        Returns:
            The newest matching clips, and how many match.

        Raises:
            UnknownFeedError: If ``feed_id`` names no feed.
            DatabaseOperationError: If a database query fails.
        """
        if feed_id is not None:
            await require_known_feed(self._config_store, self._feed_db, feed_id)
        clips = await self._clip_db.list_clips(
            clip_id=clip_id,
            feed_id=feed_id,
            download_id=download_id,
            status=None,
            opened_before=None,
        )
        downloads: dict[tuple[str, str], Download] = {}
        for clip in clips:
            key = (clip.feed_id, clip.download_id)
            if key not in downloads:
                downloads[key] = await self._download_db.get_download_by_id(*key)
        if query is not None:
            search = parse_query(query)
            matched: list[Clip] = []
            for clip in clips:
                download = downloads[(clip.feed_id, clip.download_id)]
                said = await said_in(self._store, download, clip)
                spoken = " ".join(sentence.text for sentence in said)
                if search.required and _matches(search, clip.title, spoken):
                    matched.append(clip)
            clips = matched
        return ClipList(
            clips=[
                await _result(
                    clip,
                    downloads[(clip.feed_id, clip.download_id)],
                    self._store,
                    self._library,
                    self._paths,
                )
                for clip in clips[:LIST_LIMIT]
            ],
            total=len(clips),
            truncated=f"{len(clips)} clips match." if len(clips) > LIST_LIMIT else None,
        )


class RemoveClip:
    """Delete a clip and its files.

    Attributes:
        _clip_db: Clip database.
        _library: Deletes the clip's files, stopping its render first.
    """

    def __init__(self, clip_db: ClipDatabase, library: ClipLibrary) -> None:
        self._clip_db = clip_db
        self._library = library

    async def __call__(self, clip_id: str) -> RemovedClip:
        """Delete a clip and its files.

        Args:
            clip_id: The clip identifier.

        Returns:
            The clip deleted.

        Raises:
            UnknownClipError: If there is no such clip.
            DatabaseOperationError: If a database query fails.
            FileOperationError: If deleting a file fails.
        """
        clip = await self._clip_db.get_clip(clip_id)
        if clip is None:
            raise UnknownClipError(f'No clip "{clip_id}".', clip_id=clip_id)
        await self._library.remove(clip)
        return RemovedClip(clip_id=clip.id, title=clip.title)
