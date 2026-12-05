"""Clip operations: cut a clip from an episode, list clips, and remove one.

A clip is identified by what it was cut as: its episode, title and
``audio_only``, where it was cut and its captions, omitted ones settled to the
default. On an episode anypod transcribed, a cut starts and ends on whole
words, each when there is one within ``SNAP_SECONDS``: a sentence's reported
start or end starts or ends it on that sentence's first or last word, and any
other time on the word it lies nearest. The same arguments come to the same cut, so cutting the same
again returns the same clip. Cutting holds while the clip renders, up to the
caller's wait; a clip still rendering after that keeps rendering, and its
``note`` says about how long it has left.
"""

import asyncio
from datetime import UTC, datetime
import math
import secrets
from typing import NamedTuple

from pydantic import BaseModel

from ..clips import ClipLibrary, media_ext, said_in, said_in_each
from ..config import ConfigStore
from ..db import ClipDatabase, DownloadDatabase, FeedDatabase
from ..db.types import Clip, ClipCaptions, ClipStatus, Download, DownloadStatus
from ..exceptions import InvalidArgumentsError, OperationRefusedError, UnknownClipError
from ..ffprobe import FFProbe
from ..path_manager import PathManager
from ..transcripts import (
    SearchQuery,
    Transcript,
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    Word,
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


class _Place(NamedTuple):
    """A place a cut could start or end, and how far it lies from the time asked.

    Attributes:
        word: The index of the word it starts or ends on; None for the time
            asked, when no word is near it.
        at: Where it is, in seconds.
        tenths_off: When the time asked is a sentence's reported start or
            end, how many tenths it lies outside the tenths the place is
            reported at, from its word's edge to the cut; else 0.
        unnamed: When the time asked is a sentence's reported start or end,
            1 when it is not the one this place's sentence is reported at;
            else 0.
        seconds_off: How far it lies from the time asked, in seconds.
    """

    word: int | None
    at: float
    tenths_off: int
    unnamed: int
    seconds_off: float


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
    whose start is within ``SNAP_SECONDS`` of ``start`` offers that place,
    and one whose end is within it of ``end`` offers its, unless the place
    falls inside another word.

    The cut takes the pair of a start and an end, its start's word no later
    than its end's, that lies nearest the times asked. Times are asked to a
    tenth, as the tools report them, and where words are short one tenth can
    name two places: a sentence's reported start can lie nearer the place
    after its first word than the place before it. So a side asked at a time
    some sentence is reported to start or end at, to the tenth, ranks its
    places first by how many tenths that time lies outside the tenths each
    is reported at, then preferring that sentence's own start or end, and
    only then by distance. A sentence's reported start and end then cut all
    of it. Asking again at the times a cut reports cuts it the same, except
    where a reported time is also a sentence's: there the cut takes that
    sentence's first or last word, which can lie outside the cut that was
    reported. A side with no word near it stays as asked.

    Args:
        transcript: The episode's transcript, timing every word.
        start: Where the cut is asked to start, in seconds.
        end: Where the cut is asked to end, in seconds.
        duration: How long the episode is, in seconds.

    Returns:
        Where to cut, start and end, to the millisecond; as asked when no
        pair of places holds a word.
    """
    words: list[Word] = []
    opening: dict[int, float] = {}
    closing: dict[int, float] = {}
    for sentence in transcript.sentences:
        if sentence.words:
            opening[len(words)] = sentence.start
            words.extend(sentence.words)
            closing[len(words) - 1] = sentence.end

    def inside(at: float) -> bool:
        return any(word.start < at < word.end for word in words)

    def tenths(at: float) -> int:
        return round(quantize(at, tenths=True) * 10)

    def place(
        i: int,
        at: float,
        asked: float,
        edge: float,
        sentence: float | None,
        reported: set[int],
    ) -> _Place:
        named = tenths(asked)
        if named not in reported:
            return _Place(i, at, 0, 0, abs(at - asked))
        low, high = sorted((tenths(at), tenths(edge)))
        return _Place(
            word=i,
            at=at,
            tenths_off=max(low - named, named - high, 0),
            unnamed=int(sentence is None or tenths(sentence) != named),
            seconds_off=abs(at - asked),
        )

    reported_starts = {tenths(at) for at in opening.values()}
    reported_ends = {tenths(at) for at in closing.values()}

    starts = [
        place(i, at, start, word.start, opening.get(i), reported_starts)
        for i, word in enumerate(words)
        if abs(word.start - start) <= SNAP_SECONDS
        and not inside(
            at := max(
                min(words[i - 1].end if i else 0.0, word.start),
                word.start - WORD_LEAD_SECONDS,
            )
        )
    ]
    ends = [
        place(i, at, end, word.end, closing.get(i), reported_ends)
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
        for first in starts or [_Place(None, start, 0, 0, 0.0)]
        for last in ends or [_Place(None, end, 0, 0, 0.0)]
        if first.at < last.at
        and (first.word is None or last.word is None or first.word <= last.word)
    ]
    if not pairs:
        return start, end
    first, last = min(
        pairs,
        key=lambda pair: (
            pair[0].tenths_off + pair[1].tenths_off,
            pair[0].unnamed + pair[1].unnamed,
            pair[0].seconds_off + pair[1].seconds_off,
        ),
    )
    return round(first.at, 3), round(last.at, 3)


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


def _result(
    clip: Clip,
    download: Download,
    said: list[str],
    library: ClipLibrary,
    paths: PathManager,
) -> ClipResult:
    """Describe a clip as the tools return it, with the sentences said in it now."""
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
        first_sentence=said[0] if said else None,
        last_sentence=said[-1] if said else None,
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
        said = [s.text for s in await said_in(self._store, download, held)]
        return _result(held, download, said, self._library, self._paths)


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
        _store: Loads transcripts the search index does not hold as they are.
        _index: The search index, which keeps every transcript's sentences.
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
        index: TranscriptIndex,
        library: ClipLibrary,
        paths: PathManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._clip_db = clip_db
        self._store = store
        self._index = index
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
        read = [
            (clip, downloads[(clip.feed_id, clip.download_id)])
            for clip in (clips if query is not None else clips[:LIST_LIMIT])
        ]
        said = {
            clip.id: texts
            for (clip, _), texts in zip(
                read, await said_in_each(self._store, self._index, read), strict=True
            )
        }
        if query is not None:
            search = parse_query(query)
            clips = [
                clip
                for clip in clips
                if search.required
                and _matches(search, clip.title, " ".join(said[clip.id]))
            ]
        return ClipList(
            clips=[
                _result(
                    clip,
                    downloads[(clip.feed_id, clip.download_id)],
                    said[clip.id],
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
