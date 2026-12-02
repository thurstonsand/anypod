"""Transcript operations: search what was said in every episode, read one episode's."""

from collections import Counter
from datetime import date, datetime

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase
from ..exceptions import InvalidArgumentsError, OperationRefusedError
from ..transcripts import (
    Sentence,
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    format_time,
    parse_query,
    source_url_at,
    transcript_kind,
)
from .downloads import published_range
from .feed_checks import require_downloads, require_known_feed

READ_WORDS = 2000
"""The most words one read of a transcript returns."""

NO_TRANSCRIPT = "This episode has no transcript."


class TranscriptPassage(BaseModel):
    """A few sentences of an episode where the words searched for were said.

    Attributes:
        start: When it starts.
        end: When it ends.
        speaker: Who says it, or None when the transcript does not say.
        text: What is said.
        source_url_at_start: The episode at its source, opened at ``start``,
            or None when the source's links cannot carry a time.
    """

    start: str
    end: str
    speaker: str | None
    text: str
    source_url_at_start: str | None


class TranscriptMatch(BaseModel):
    """An episode that says every word searched for.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        title: Episode title.
        published: When the source published it.
        passages: Up to three passages, best first.
    """

    feed_id: str
    download_id: str
    title: str
    published: datetime
    passages: list[TranscriptPassage]


class TranscriptSearch(BaseModel):
    """The episodes that best match a search.

    Attributes:
        episodes: The matching episodes returned, best first.
        total: How many episodes match.
        truncated: When more episodes match than are returned, how many.
    """

    episodes: list[TranscriptMatch]
    total: int
    truncated: str | None


class SearchTranscripts:
    """Search what was said in every episode that has a transcript.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _index: The search index over every transcript.
    """

    def __init__(
        self, config_store: ConfigStore, feed_db: FeedDatabase, index: TranscriptIndex
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._index = index

    async def __call__(
        self,
        query: str,
        feed_id: str | None,
        speaker: str | None,
        published_after: date | None,
        published_before: date | None,
        limit: int,
    ) -> TranscriptSearch:
        """Return the episodes that say every word of ``query``, best first.

        Args:
            query: Words that must all appear; see ``parse_query``.
            feed_id: Only this feed's episodes; None for every feed.
            speaker: Only passages of a speaker whose name contains this,
                ignoring case; None for every passage.
            published_after: Only episodes published on or after this day (UTC).
            published_before: Only episodes published on or before this day (UTC).
            limit: How many episodes to return.

        Returns:
            The best episodes, each with up to three passages, and how many match.

        Raises:
            UnknownFeedError: If ``feed_id`` names no feed.
            DatabaseOperationError: If a database query fails.
            sqlite3.Error: If the search index cannot be read or written.
        """
        if feed_id is not None:
            await require_known_feed(self._config_store, self._feed_db, feed_id)
        after, before = published_range(published_after, published_before)
        result = await self._index.search(
            parse_query(query), feed_id, speaker, after, before, limit
        )
        return TranscriptSearch(
            episodes=[
                TranscriptMatch(
                    feed_id=match.download.feed_id,
                    download_id=match.download.id,
                    title=match.download.title,
                    published=match.download.published,
                    passages=[
                        TranscriptPassage(
                            start=format_time(passage.start, match.tenths),
                            end=format_time(passage.end, match.tenths),
                            speaker=passage.speaker,
                            text=passage.text,
                            source_url_at_start=source_url_at(
                                match.download.source_url, passage.start
                            ),
                        )
                        for passage in match.passages
                    ],
                )
                for match in result.episodes
            ],
            total=result.total,
            truncated=(
                f"{result.total} episodes match."
                if result.total > len(result.episodes)
                else None
            ),
        )


class SpeakerShare(BaseModel):
    """One speaker's part of an episode.

    Attributes:
        speaker: The speaker's name, or a number such as ``Speaker 1``.
        share: Their part of the whole episode's words, from 0 to 1.
    """

    speaker: str
    share: float


class TranscriptSentence(BaseModel):
    """One sentence of a transcript.

    Attributes:
        start: When it starts.
        end: When it ends.
        speaker: Who says it, or None when the transcript does not say.
        text: What is said.
    """

    start: str
    end: str
    speaker: str | None
    text: str


class TranscriptPage(BaseModel):
    """Part of one episode's transcript.

    Attributes:
        title: Episode title.
        duration: How long the episode is.
        transcript: Who made the transcript: the source, or anypod.
        speakers: Every named or numbered speaker and their part of the episode.
        sentences: The sentences read, in order.
        next_start: Where to read on, or None when the read reached ``end``
            or the end of the episode.
    """

    title: str
    duration: str
    transcript: TranscriptKind
    speakers: list[SpeakerShare]
    sentences: list[TranscriptSentence]
    next_start: str | None


def _speakers(sentences: tuple[Sentence, ...]) -> list[SpeakerShare]:
    """Measure each speaker's share of an episode's words, largest first."""
    words: Counter[str] = Counter()
    total = 0
    for sentence in sentences:
        count = len(sentence.text.split())
        total += count
        if sentence.speaker is not None:
            words[sentence.speaker] += count
    return [
        SpeakerShare(speaker=speaker, share=round(count / total, 3))
        for speaker, count in words.most_common()
    ]


def _page(
    sentences: tuple[Sentence, ...], start: float, end: float | None
) -> tuple[list[Sentence], float | None]:
    """Select the sentences one read returns, and where the next read starts.

    A read starts with the sentence under ``start``, or the first after it,
    and stops before the first sentence that starts at or after ``end``, or
    before the one that would take it past the word limit. Sentences that
    start at the same moment are never split across two reads, so reading on
    from ``next_start`` repeats none and skips none; when those that start
    with the read are more than the limit, they are returned whole, so the
    next read always starts later.

    Returns:
        The sentences, and where to read on, or None when nothing is left
        before ``end`` or the end of the episode.
    """
    first = next(
        (
            i
            for i, s in enumerate(sentences)
            if s.start >= start or s.start < start < s.end
        ),
        len(sentences),
    )
    page: list[Sentence] = []
    words = 0
    for sentence in sentences[first:]:
        if end is not None and sentence.start >= end:
            return page, None
        count = len(sentence.text.split())
        if page and words + count > READ_WORDS and sentence.start != page[0].start:
            while page[-1].start == sentence.start:
                page.pop()
            return page, sentence.start
        page.append(sentence)
        words += count
    return page, None


def _shown(seconds: float) -> str:
    """Write a time the caller sent, with tenths only when it had them."""
    return format_time(seconds, tenths=seconds != int(seconds))


class ReadTranscript:
    """Read one episode's transcript from a moment, up to 2,000 words at a time.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _store: Loads transcripts.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        store: TranscriptStore,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._store = store

    async def __call__(
        self, feed_id: str, download_id: str, start: float | None, end: float | None
    ) -> TranscriptPage:
        """Return the episode's sentences from ``start``, up to 2,000 words.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            start: Where to start, in seconds; None for the beginning.
            end: Where to stop, in seconds; None to read 2,000 words.

        Returns:
            The sentences read, the episode's speakers, and where to read on.

        Raises:
            InvalidArgumentsError: If ``end`` is not after ``start``.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            OperationRefusedError: If the episode has no transcript.
            DatabaseOperationError: If a database query fails.
        """
        start = start or 0.0
        if end is not None and end <= start:
            raise InvalidArgumentsError(
                f"end ({_shown(end)}) is not after start ({_shown(start)}); "
                "give a later end, or omit it."
            )
        await require_known_feed(self._config_store, self._feed_db, feed_id)
        [download] = await require_downloads(self._download_db, feed_id, [download_id])
        if transcript_kind(download) == TranscriptKind.NONE:
            raise OperationRefusedError(NO_TRANSCRIPT)
        try:
            transcript = await self._store.load(download)
        except FileNotFoundError as e:
            raise OperationRefusedError(NO_TRANSCRIPT) from e

        page, next_start = _page(transcript.sentences, start, end)
        return TranscriptPage(
            title=download.title,
            duration=format_time(download.duration, tenths=False),
            transcript=transcript.kind,
            speakers=_speakers(transcript.sentences),
            sentences=[
                TranscriptSentence(
                    start=format_time(s.start, transcript.tenths),
                    end=format_time(s.end, transcript.tenths),
                    speaker=s.speaker,
                    text=s.text,
                )
                for s in page
            ],
            next_start=(
                None
                if next_start is None
                else format_time(next_start, transcript.tenths)
            ),
        )
