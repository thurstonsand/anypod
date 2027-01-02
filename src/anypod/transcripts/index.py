"""The search index over every stored transcript: SQLite FTS5, in its own file.

The index holds each transcript as it was heard: the words the transcriber
wrote, and the label of the voice that says them. Spellings and speakers'
names are not in it. A search reads them from the application database as it
runs: it looks for the words asked for and for what the spellings say they
were heard as (see ``wordings``), then corrects only the passages it shows,
with the code that renders a whole transcript. So a correction is searchable
once it is saved, in every episode it touches, and there is no corrected copy
to keep in step.

What was heard changes when an episode is transcribed again, when its captions
are fetched again, or when an edit gives a passage to another voice. A sync in
the background then reads that episode again, by its version, replacing it in
one transaction, and drops episodes whose transcript is gone. A missing file,
or one written by an older version of this module, is rebuilt from scratch.

A search waits only for the first sync since the server started. After that it
answers from the index as it stands, in one read snapshot, while a sync may be
writing beside it. The episodes it may return are read from the database at
each search, so one removed is never returned.

Each transcript is indexed in chunks of about 40 seconds that never span two
voices. A word is looked for in chunks; several in a row also in the seam
between each chunk and the next, as two people may share a name's words.
"""

import asyncio
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
import contextvars
from dataclasses import dataclass
from datetime import datetime
import json
import logging
import math
from pathlib import Path
import sqlite3
import time

from ..db import DownloadDatabase, LayerDatabase
from ..db.layer_db import EpisodeKey
from ..db.types import AS_TRANSCRIBED, Download, DownloadStatus, Layers
from ..exceptions import TranscriptReadError
from ..metrics import MetricEvent, ended_by
from .layers import SpellingsSaid, SpokenWord, correct_spellings
from .query import SearchQuery, Term, words_of
from .render import sentences, shown_speakers
from .store import HeardTranscript, TranscriptStore, transcript_kind
from .transcript import Sentence, TranscriptKind, closes_sentence
from .wordings import Rewrite, Wordings, parted, rewrites, spaced, wordings

logger = logging.getLogger(__name__)

INDEX_VERSION = 6
"""Bump when the schema, the tokenizer or how transcripts are chunked changes."""

CHUNK_SECONDS = 40.0
LONGEST_CHUNK_SECONDS = 60.0
"""How long a chunk of words runs without the end of a sentence before it is cut."""
SEAM_WORDS = 15
"""How many words of each chunk beside a seam are indexed with it."""
AROUND_WORDS = 100
"""How many words either side of a stretch are corrected with it.

More than the longest spelling and the longest sentence, so the stretch reads as
it does in the whole transcript.
"""
PASSAGE_WORDS = 30
PASSAGES_PER_EPISODE = 3
COMMON_CHUNKS = 30_000
"""The most chunks a word may be in for each to be ranked, and checked for spellings that take it away.

Those spellings cannot account for a word so common, such as ``the``.
"""
_SQL_VARIABLES = 30_000

_FTS = (
    "fts5(text, content='', contentless_delete=1, "
    "tokenize='unicode61 remove_diacritics 2')"
)
_SCHEMA = f"""
CREATE TABLE episode (
    id INTEGER PRIMARY KEY,
    feed_id TEXT NOT NULL,
    download_id TEXT NOT NULL,
    version TEXT NOT NULL,
    -- "Speaker 1", "Speaker 2" by label, as JSON; NULL for the source's captions.
    numbers TEXT,
    first_chunk INTEGER,
    last_chunk INTEGER,
    UNIQUE (feed_id, download_id)
);
CREATE TABLE chunk (
    id INTEGER PRIMARY KEY,
    episode_id INTEGER NOT NULL,
    -- The position of its first piece in the episode.
    first INTEGER NOT NULL,
    start REAL NOT NULL,
    "end" REAL NOT NULL,
    label TEXT,
    -- Its words split as a search's are, with a "." between two of them that
    -- punctuation parts, as no spelling replaces words across it.
    text TEXT NOT NULL,
    -- Its words, or its captions' sentences, as JSON: each a start, an end and a text.
    pieces TEXT NOT NULL
);
CREATE INDEX chunk_episode ON chunk (episode_id);
CREATE VIRTUAL TABLE chunk_text USING {_FTS};
-- The words around the end of each chunk that another follows, by its ID.
CREATE VIRTUAL TABLE seam_text USING {_FTS};
PRAGMA user_version = {INDEX_VERSION};
"""


@dataclass(frozen=True, slots=True)
class Passage:
    """A few sentences of an episode where the words of a search were said.

    Attributes:
        start: When its first sentence starts, in seconds.
        end: When its last sentence ends, in seconds.
        speaker: Who says it, or None when the transcript does not say.
        text: Its sentences.
    """

    start: float
    end: float
    speaker: str | None
    text: str


@dataclass(frozen=True, slots=True)
class EpisodeMatch:
    """One episode that matches a search.

    Attributes:
        download: The episode's download row.
        tenths: Whether its transcript's times are good to a tenth of a second.
        passages: Up to three passages, best first.
    """

    download: Download
    tenths: bool
    passages: list[Passage]


@dataclass(frozen=True, slots=True)
class SearchResult:
    """The best matching episodes, and how many matched.

    Attributes:
        episodes: The episodes returned, best first.
        total: How many episodes matched.
    """

    episodes: list[EpisodeMatch]
    total: int


@dataclass(frozen=True, slots=True)
class Stretch:
    """Consecutive words of one episode as transcribed, with those around them.

    Attributes:
        key: The episode, as its feed ID and download ID.
        words: The words, and up to ``AROUND_WORDS`` either side of them.
        first: The position in the episode of the stretch's first word, as
            ``SpokenWord.heard`` counts.
        last: The position of its last word.
    """

    key: EpisodeKey
    words: list[SpokenWord]
    first: int
    last: int


@dataclass(frozen=True, slots=True)
class _Episode:
    """An indexed episode.

    Attributes:
        id: Its row's ID.
        key: Its feed ID and download ID.
        numbers: Its numbered labels, as JSON; None for the source's captions.
        first_chunk: Its first chunk's ID.
        last_chunk: Its last chunk's ID; its chunks' IDs have no gaps.
    """

    id: int
    key: EpisodeKey
    numbers: str | None
    first_chunk: int
    last_chunk: int


@dataclass(frozen=True, slots=True)
class _Found:
    """Where one of several terms is said, by what was heard.

    Attributes:
        chunks: How well each chunk matches, higher is better.
        episodes: Every episode that says one.
    """

    chunks: dict[int, float]
    episodes: set[int]


@dataclass(frozen=True, slots=True)
class _Candidate:
    """An episode that matches a search by what was heard.

    Attributes:
        episode: The episode.
        chunks: The chunks that meet a requirement, best first.
        speakers: The speakers that say every word, by the label of each, when
            the search names one; None for every label.
    """

    episode: _Episode
    chunks: list[int]
    speakers: dict[str, str] | None


type _Piece = tuple[float, float, str]
"""A word, or a caption's sentence: its start, its end and its text."""


def _cut_words(words: Sequence[SpokenWord]) -> Iterator[tuple[int, int]]:
    """Group words into chunks of about 40 seconds that keep to one label and end with a sentence.

    Yields:
        Each chunk's first word's position, and the one after its last.
    """
    first = 0
    for i, word in enumerate(words):
        if i > first and word.label != words[first].label:
            yield first, i
            first = i
        seconds = word.end - words[first].start
        if seconds >= LONGEST_CHUNK_SECONDS or (
            seconds >= CHUNK_SECONDS and closes_sentence(word.text)
        ):
            yield first, i + 1
            first = i + 1
    if first < len(words):
        yield first, len(words)


def _cut_sentences(captions: Sequence[Sentence]) -> Iterator[tuple[int, int]]:
    """Group captions into chunks of about 40 seconds.

    Yields:
        Each chunk's first sentence's position, and the one after its last.
    """
    first = 0
    for i, sentence in enumerate(captions):
        if sentence.end - captions[first].start >= CHUNK_SECONDS:
            yield first, i + 1
            first = i + 1
    if first < len(captions):
        yield first, len(captions)


def _passage(said: Sequence[Sentence], query: SearchQuery) -> Passage | None:
    """Cut a passage out of consecutive sentences, where they meet the search best.

    The sentence that meets the most requirements is its centre. The passage
    holds every match that touches that sentence, including a phrase that
    runs on into the next one, and is filled out with neighbours, after it
    first, until it holds about 30 words.

    Returns:
        The passage, or None when the sentences meet no requirement.
    """
    owner: list[int] = []
    words: list[str] = []
    for i, sentence in enumerate(said):
        found = words_of(sentence.text)
        words += found
        owner += [i] * len(found)
    spans = [(r, owner[a], owner[b]) for r, a, b in query.matches(words)]
    if not spans:
        return None
    met = [{r for r, a, b in spans if a <= i <= b} for i in range(len(said))]
    best = max(range(len(said)), key=lambda i: len(met[i]))
    first = min(a for _, a, b in spans if a <= best <= b)
    last = max(b for _, a, b in spans if a <= best <= b)
    count = sum(len(said[i].text.split()) for i in range(first, last + 1))
    while count < PASSAGE_WORDS and (first > 0 or last < len(said) - 1):
        if last < len(said) - 1:
            last += 1
            count += len(said[last].text.split())
        if count < PASSAGE_WORDS and first > 0:
            first -= 1
            count += len(said[first].text.split())
    return Passage(
        start=said[first].start,
        end=said[last].end,
        speaker=said[best].speaker,
        text=" ".join(s.text for s in said[first : last + 1]),
    )


def _idf(chunks: int, with_it: int) -> float:
    """Weigh how rare something is among the chunks, as FTS5's bm25 does."""
    return max(1e-6, math.log((chunks - with_it + 0.5) / (with_it + 0.5)))


def _still_says(term: Term, text: str, rewritten: Iterable[tuple[str, bool]]) -> bool:
    """Whether a chunk still says a term once the spellings that replace it have applied.

    Args:
        term: The term.
        text: The chunk's words, as ``parted`` splits them.
        rewritten: The wordings of the term that are replaced, and whether
            each still holds it after; the longest first, as it wins.
    """
    # As ``spaced`` writes its words, without the time it takes to split them.
    left = f" {text.replace(' ', '  ')} "
    for wording, holds in rewritten:
        if wording in left:
            if holds:
                return True
            left = left.replace(wording, "|")
    *leading, last = term.words
    end = f" {last}" if term.prefix else f" {last} "
    return spaced(leading) + end in left.replace(" . ", "")


class TranscriptIndex:
    """Search every stored transcript for words, keeping the index up to date.

    One sync writes the index at a time; searches read it beside a sync, each
    over a connection of its own.

    Attributes:
        _path: The index's file.
        _store: Loads transcripts as heard, and their versions.
        _download_db: Lists the downloads that have transcripts.
        _layer_db: Reads the spellings and names that apply to them.
        _lock: Lets one sync write the index at a time.
        _synced: Whether a sync has finished since the server started.
        _requested: The feeds a sync was asked for since the background
            worker last took one, None for every feed.
        _worker: The background task running the syncs asked for, if any.
        _unreadable: The version of each transcript that could not be read,
            by feed ID and download ID, so it is tried again only once it
            changes.
    """

    def __init__(
        self,
        path: Path,
        store: TranscriptStore,
        download_db: DownloadDatabase,
        layer_db: LayerDatabase,
    ) -> None:
        self._path = path
        self._store = store
        self._download_db = download_db
        self._layer_db = layer_db
        self._lock = asyncio.Lock()
        self._synced = False
        self._requested: set[str | None] = set()
        self._worker: asyncio.Task[None] | None = None
        self._unreadable: dict[EpisodeKey, str] = {}

    @contextmanager
    def _connect(self) -> Generator[sqlite3.Connection]:
        """Open the index, rebuilding it when its version is not this module's.

        A search uses its connection from one worker thread after another,
        never from two at once.
        """
        connection = sqlite3.connect(self._path, check_same_thread=False)
        try:
            [version] = connection.execute("PRAGMA user_version").fetchone()
            if version != INDEX_VERSION:
                connection.close()
                for suffix in ("", "-wal", "-shm"):
                    Path(f"{self._path}{suffix}").unlink(missing_ok=True)
                connection = sqlite3.connect(self._path, check_same_thread=False)
                connection.executescript(_SCHEMA)
                logger.info(
                    "Created the transcript search index.",
                    extra={"path": str(self._path)},
                )
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            yield connection
        finally:
            connection.close()

    def _indexed(self, feed_id: str | None) -> dict[EpisodeKey, tuple[int, str]]:
        """Read the ID and version of each indexed episode of a feed, or of every feed."""
        with self._connect() as connection:
            return {
                (feed_id, download_id): (episode_id, version)
                for feed_id, download_id, episode_id, version in connection.execute(
                    "SELECT feed_id, download_id, id, version FROM episode "
                    "WHERE ?1 IS NULL OR feed_id = ?1",
                    (feed_id,),
                )
            }

    @staticmethod
    def _delete(connection: sqlite3.Connection, episode_id: int) -> None:
        """Delete one episode's rows, inside the caller's transaction."""
        for table in ("chunk_text", "seam_text"):
            connection.execute(
                f"DELETE FROM {table} WHERE rowid IN "
                "(SELECT id FROM chunk WHERE episode_id = ?)",
                (episode_id,),
            )
        connection.execute("DELETE FROM chunk WHERE episode_id = ?", (episode_id,))
        connection.execute("DELETE FROM episode WHERE id = ?", (episode_id,))

    def _remove(self, episode_ids: list[int]) -> None:
        """Drop episodes from the index."""
        with self._connect() as connection, connection:
            for episode_id in episode_ids:
                self._delete(connection, episode_id)

    def _add(self, key: EpisodeKey, heard: HeardTranscript) -> None:
        """Index one episode's transcript, replacing whatever is indexed for it.

        A sync cancelled while this runs on its worker thread, such as a
        first search's whose caller went away, lets the next sync start before
        this commits, so that sync can find the episode missing and index it
        as well; the later of the two replaces the other.
        """
        pieces: Sequence[SpokenWord] | Sequence[Sentence]
        if heard.kind == TranscriptKind.ANYPOD:
            pieces, cuts = heard.words, _cut_words(heard.words)
        else:
            pieces, cuts = heard.sentences, _cut_sentences(heard.sentences)
        with self._connect() as connection, connection:
            existing = connection.execute(
                "SELECT id FROM episode WHERE feed_id = ? AND download_id = ?", key
            ).fetchone()
            if existing is not None:
                self._delete(connection, existing[0])
            episode_id = connection.execute(
                "INSERT INTO episode (feed_id, download_id, version, numbers) "
                "VALUES (?, ?, ?, ?)",
                (
                    *key,
                    heard.version,
                    json.dumps(heard.numbers)
                    if heard.kind == TranscriptKind.ANYPOD
                    else None,
                ),
            ).lastrowid
            chunk_ids: list[int] = []
            before: list[str] = []
            for first, end in cuts:
                part = pieces[first:end]
                words = words_of(" ".join(piece.text for piece in part))
                chunk_id = connection.execute(
                    'INSERT INTO chunk (episode_id, first, start, "end", label, '
                    "text, pieces) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        episode_id,
                        first,
                        part[0].start,
                        max(piece.end for piece in part),
                        part[0].label if isinstance(part[0], SpokenWord) else None,
                        " ".join(parted([piece.text for piece in part])),
                        json.dumps(
                            [(piece.start, piece.end, piece.text) for piece in part],
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ),
                    ),
                ).lastrowid
                assert chunk_id is not None
                connection.execute(
                    "INSERT INTO chunk_text (rowid, text) VALUES (?, ?)",
                    (chunk_id, " ".join(words)),
                )
                if chunk_ids:
                    connection.execute(
                        "INSERT INTO seam_text (rowid, text) VALUES (?, ?)",
                        (chunk_ids[-1], " ".join(before + words[:SEAM_WORDS])),
                    )
                chunk_ids.append(chunk_id)
                # A short chunk's seam also holds the words before it.
                before = (before + words)[-SEAM_WORDS:]
            connection.execute(
                "UPDATE episode SET first_chunk = ?, last_chunk = ? WHERE id = ?",
                (
                    min(chunk_ids, default=None),
                    max(chunk_ids, default=None),
                    episode_id,
                ),
            )

    def request_sync(self, feed_id: str | None) -> None:
        """Bring the index up to date in the background, without waiting.

        Asking while a sync runs makes one more sync of the feed follow it,
        however many times it is asked, so what changed meanwhile is indexed
        too. A sync that fails is logged; the feed's next request tries again.
        Until every feed has been synced once since the server started, any
        request syncs them all.

        Args:
            feed_id: The feed whose transcripts changed; None for every feed.
        """
        self._requested.add(feed_id)
        if self._worker is None or self._worker.done():
            # A fresh context, so a worker a run starts does not log as that run.
            self._worker = asyncio.create_task(
                self._run_requested(), context=contextvars.Context()
            )

    async def _run_requested(self) -> None:
        """Sync until no sync is asked for."""
        while self._requested:
            if None in self._requested or not self._synced:
                self._requested.clear()
                feed_id = None
            else:
                feed_id = self._requested.pop()
            try:
                await self.sync(feed_id)
            except Exception as e:
                logger.error("Indexing transcripts for search failed.", exc_info=e)

    async def shutdown(self) -> None:
        """Stop the background sync, if one runs; the next start syncs again."""
        if self._worker is not None:
            self._worker.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker

    async def sync(self, feed_id: str | None) -> None:
        """Bring the index up to date with the transcripts of a feed, now.

        Args:
            feed_id: The feed; None for every feed.

        Raises:
            DatabaseOperationError: If listing the downloads fails.
            sqlite3.Error: If the index cannot be read or written.
        """
        async with self._lock:
            await self._sync(feed_id)

    async def _transcribed(
        self, feed_id: str | None
    ) -> dict[tuple[str, str], Download]:
        """List the downloads of a feed, or of every feed, that have a transcript, by feed ID and download ID."""
        return {
            (download.feed_id, download.id): download
            for download in await self._download_db.get_downloads_by_status(
                DownloadStatus.DOWNLOADED, feed_id
            )
            if transcript_kind(download) != TranscriptKind.NONE
        }

    async def _downloads(
        self, keys: Iterable[EpisodeKey]
    ) -> dict[EpisodeKey, Download]:
        """Read the rows of some downloads; one removed meanwhile is left out."""
        by_feed: dict[str, list[str]] = defaultdict(list)
        for feed_id, download_id in keys:
            by_feed[feed_id].append(download_id)
        return {
            (feed_id, download_id): download
            for feed_id, download_ids in by_feed.items()
            for download_id, download in (
                await self._download_db.get_downloads_by_ids(feed_id, download_ids)
            ).items()
        }

    async def _sync(self, feed_id: str | None) -> None:
        """Bring the index up to date and log its metric event; the caller holds the lock."""
        metric: dict[str, str] = {"event": MetricEvent.SEARCH_INDEX_SYNC}
        if feed_id is not None:
            metric["feed_id"] = feed_id
        started = time.monotonic()
        try:
            indexed, removed, episodes = await self._update(feed_id)
        except BaseException as e:
            level, ended = ended_by(e)
            logger.log(
                level,
                "Transcript search index not updated.",
                extra={
                    **metric,
                    **ended,
                    "seconds": round(time.monotonic() - started, 3),
                },
            )
            raise
        logger.info(
            "Transcript search index up to date.",
            extra={
                **metric,
                "outcome": "ok",
                "seconds": round(time.monotonic() - started, 3),
                "indexed": indexed,
                "removed": removed,
                "episodes": episodes,
            },
        )

    async def _update(self, feed_id: str | None) -> tuple[int, int, int]:
        """Index what changed in a feed, or in every feed, since its last sync.

        Returns:
            How many episodes it indexed and removed, and how many of the
            feed, or of every feed, have a transcript.
        """
        downloads = await self._transcribed(feed_id)
        versions = await self._store.heard_versions(list(downloads.values()))
        if gone := len(downloads) - len(versions):
            logger.warning(
                "Downloads with a transcript whose file is gone are left out of "
                "transcript search.",
                extra={"count": gone},
            )
        indexed = await asyncio.to_thread(self._indexed, feed_id)
        removed = [
            episode_id
            for key, (episode_id, _) in indexed.items()
            if key not in versions
        ]
        added = 0
        for key, version in versions.items():
            if (key in indexed and indexed[key][1] == version) or (
                self._unreadable.get(key) == version
            ):
                continue
            try:
                heard = await self._store.load_heard(downloads[key])
            except (FileNotFoundError, TranscriptReadError) as e:
                if isinstance(e, TranscriptReadError):
                    logger.error(
                        "A transcript cannot be read; its episode is left out of "
                        "transcript search until it changes.",
                        extra={"feed_id": key[0], "download_id": key[1]},
                        exc_info=e,
                    )
                    self._unreadable[key] = version
                if key in indexed:
                    removed.append(indexed[key][0])
                continue
            await asyncio.to_thread(self._add, key, heard)
            self._unreadable.pop(key, None)
            added += 1
        if removed:
            await asyncio.to_thread(self._remove, removed)
        if feed_id is None:
            self._synced = True
        return added, len(removed), len(versions)

    async def _ready(self) -> None:
        """Wait for the first sync since the server started, running one if none is running.

        Raises:
            DatabaseOperationError: If listing the downloads fails.
            sqlite3.Error: If the index cannot be read or written.
        """
        if not self._synced:
            async with self._lock:
                if not self._synced:
                    await self._sync(None)

    @staticmethod
    def _pieces(
        connection: sqlite3.Connection, episode: _Episode, first: int, last: int
    ) -> list[tuple[int, int, str | None, list[_Piece]]]:
        """Read an episode's chunks from one ID to another: each one's ID, place, label and pieces."""
        return [
            (chunk_id, place, label, json.loads(pieces))
            for chunk_id, place, label, pieces in connection.execute(
                "SELECT id, first, label, pieces FROM chunk WHERE id BETWEEN ? AND ? "
                "ORDER BY id",
                (max(first, episode.first_chunk), min(last, episode.last_chunk)),
            )
        ]

    def _captions(
        self, connection: sqlite3.Connection, episode: _Episode, first: int, last: int
    ) -> list[Sentence]:
        """Read the sentences of a captioned episode's chunks, from one ID to another."""
        return [
            Sentence(start, end, None, text, None)
            for _, _, _, pieces in self._pieces(connection, episode, first, last)
            for start, end, text in pieces
        ]

    def _stretch(
        self,
        connection: sqlite3.Connection,
        episode: _Episode,
        first_chunk: int,
        last_chunk: int,
    ) -> Stretch:
        """Read the words of an episode's chunks, from one to another, with those around them."""
        words: list[SpokenWord] = []
        reach = 4
        while True:
            low, high = first_chunk - reach, last_chunk + reach
            rows = self._pieces(connection, episode, low, high)
            [first] = [
                place for chunk_id, place, _, _ in rows if chunk_id == first_chunk
            ]
            [last] = [
                place + len(pieces) - 1
                for chunk_id, place, _, pieces in rows
                if chunk_id == last_chunk
            ]
            start, end = rows[0][1], rows[-1][1] + len(rows[-1][3])
            if (low <= episode.first_chunk or first - start >= AROUND_WORDS) and (
                high >= episode.last_chunk or end - 1 - last >= AROUND_WORDS
            ):
                break
            reach *= 4
        for _, place, label, pieces in rows:
            words += [
                SpokenWord(start, end, text, label, False, (i, i))
                for i, (start, end, text) in enumerate(pieces, place)
                if first - AROUND_WORDS <= i <= last + AROUND_WORDS
            ]
        return Stretch(episode.key, words, first, last)

    @staticmethod
    def _episodes(connection: sqlite3.Connection) -> list[_Episode]:
        """Read every indexed episode that says anything, in the order of its chunks."""
        return [
            _Episode(episode_id, (feed_id, download_id), numbers, first, last)
            for episode_id, feed_id, download_id, numbers, first, last in (
                connection.execute(
                    "SELECT id, feed_id, download_id, numbers, first_chunk, last_chunk "
                    "FROM episode WHERE first_chunk IS NOT NULL ORDER BY first_chunk"
                )
            )
        ]

    @staticmethod
    def _chunk_texts(
        connection: sqlite3.Connection, chunk_ids: Sequence[int]
    ) -> Iterator[tuple[int, str | None, str]]:
        """Read the ID, label and words of each of many chunks."""
        for at in range(0, len(chunk_ids), _SQL_VARIABLES):
            some = chunk_ids[at : at + _SQL_VARIABLES]
            yield from connection.execute(
                "SELECT id, label, text FROM chunk "
                f"WHERE id IN ({','.join('?' * len(some))})",
                some,
            )

    @staticmethod
    def _said_in(connection: sqlite3.Connection, terms: Iterable[Term]) -> int:
        """Count the chunks that say any of some terms as transcribed."""
        [count] = connection.execute(
            "SELECT count(*) FROM chunk_text WHERE chunk_text MATCH ?",
            (" OR ".join(term.fts() for term in terms),),
        ).fetchone()
        return count

    def _find(
        self,
        connection: sqlite3.Connection,
        terms: Sequence[Term],
        spellings: Sequence[Rewrite],
        episodes: Sequence[_Episode],
        allowed: set[EpisodeKey],
    ) -> _Found:
        """Find where any of some terms is said, in the episodes allowed.

        Args:
            connection: The index.
            terms: The terms, of which one is enough.
            spellings: The spellings that may write one or take one away.
            episodes: Every indexed episode, in the order of its chunks.
            allowed: The episodes that may be found.
        """
        starts = [episode.first_chunk for episode in episodes]
        by_key = {episode.key: episode for episode in episodes}
        [count] = connection.execute("SELECT count(*) FROM chunk").fetchone()
        chunks: dict[int, float] = defaultdict(float)
        found: set[int] = set()
        every = {by_key[key].id for key in allowed if key in by_key}
        commonest = 0

        def only_in(term: Term, episode: _Episode) -> None:
            """Add the chunks of one episode that say a term as transcribed.

            Only that episode's part of the index is read, as the term may be
            a word as common as ``on`` that one episode's fix replaces.
            """
            tables = (
                ("chunk_text", "seam_text") if len(term.words) > 1 else ("chunk_text",)
            )
            said = [
                {
                    chunk_id
                    for (chunk_id,) in connection.execute(
                        f"SELECT rowid FROM {table} WHERE {table} MATCH ? "
                        "AND rowid BETWEEN ? AND ?",
                        (term.fts(), episode.first_chunk, episode.last_chunk),
                    )
                }
                for table in tables
            ]
            whole = said[0]
            across = {c for c in said[-1] - whole if c + 1 not in whole}
            for chunk_id in whole | across:
                chunks[chunk_id] += 1.0
                found.add(episode.id)

        def often(term: Term) -> bool:
            return (
                len(term.words) == 1
                and self._said_in(connection, (term,)) > COMMON_CHUNKS
            )

        def heard_often(term: Term, scopes: set[tuple[str, str | None]] | None) -> None:
            """Do as ``heard`` for a word in more than ``COMMON_CHUNKS``.

            So common a word weighs next to nothing, and ranking its chunks
            takes longer than all else.
            """
            nonlocal commonest
            said = [
                chunk_id
                for (chunk_id,) in connection.execute(
                    "SELECT rowid FROM chunk_text WHERE chunk_text MATCH ? "
                    "ORDER BY rowid",
                    (term.fts(),),
                )
            ]
            if scopes is None:
                commonest = max(commonest, len(said))
            for episode in episodes:
                if episode.key not in allowed or (
                    scopes is not None
                    and (
                        episode.numbers is None or (episode.key[0], None) not in scopes
                    )
                ):
                    continue
                own = said[
                    bisect_left(said, episode.first_chunk) : bisect_right(
                        said, episode.last_chunk
                    )
                ]
                if own:
                    found.add(episode.id)
                for chunk_id in own:
                    chunks[chunk_id] += 1.0

        def heard(term: Term, scopes: set[tuple[str, str | None]] | None) -> None:
            """Add the chunks that say a term as transcribed, where it reads as one searched for."""
            nonlocal commonest
            rows = connection.execute(
                "SELECT rowid, bm25(chunk_text) FROM chunk_text "
                "WHERE chunk_text MATCH ?",
                (term.fts(),),
            ).fetchall()
            rarity = _idf(count, len(rows))
            if scopes is None:
                commonest = max(commonest, len(rows))
            if len(term.words) > 1:
                whole = {chunk_id for chunk_id, _ in rows}
                # One wholly after the seam is in the next chunk.
                rows += [
                    (chunk_id, -rarity)
                    for (chunk_id,) in connection.execute(
                        "SELECT rowid FROM seam_text WHERE seam_text MATCH ?",
                        (term.fts(),),
                    )
                    if chunk_id not in whole and chunk_id + 1 not in whole
                ]
            placed: dict[int, list[tuple[int, float]]] = defaultdict(list)
            for chunk_id, score in rows:
                episode = episodes[bisect_right(starts, chunk_id) - 1]
                if episode.key in allowed and (
                    scopes is None
                    or (
                        episode.numbers is not None and (episode.key[0], None) in scopes
                    )
                ):
                    placed[episode.id].append((chunk_id, -score / rarity))
            if scopes is None:
                self._drop_rewritten(
                    connection, term, words.rewritten, episodes, placed
                )
            for episode_id, scored in placed.items():
                found.add(episode_id)
                for chunk_id, score in scored:
                    chunks[chunk_id] += score

        for term in terms:
            common = often(term)
            if common:
                heard_often(term, None)
                if found.issuperset(every):
                    # Its other wordings would only add to what weighs nothing.
                    continue
            words: Wordings = wordings(term, spellings)
            if not common:
                heard(term, None)
            for wording, scopes in words.heard.items():
                feeds = {scope for scope in scopes if scope[1] is None}
                if feeds:
                    (heard_often if often(wording) else heard)(wording, feeds)
                for feed_id, download_id in scopes - feeds:
                    if download_id is None or (feed_id, None) in feeds:
                        continue
                    key = (feed_id, download_id)
                    if key in allowed and key in by_key:
                        only_in(wording, by_key[key])
            found.update(
                by_key[key].id for key in words.written & allowed if key in by_key
            )
        # Only the allowed episodes' chunks are in ``chunks``.
        rarity = _idf(count, max(commonest, len(chunks)))
        return _Found({c: score * rarity for c, score in chunks.items()}, found)

    def _drop_rewritten(
        self,
        connection: sqlite3.Connection,
        term: Term,
        rewritten: Mapping[tuple[str, str | None], Mapping[str, bool]],
        episodes: Sequence[_Episode],
        placed: dict[int, list[tuple[int, float]]],
    ) -> None:
        """Drop the chunks where every place a term was heard reads as something else."""
        by_id = {episode.id: episode for episode in episodes}
        by_episode: dict[int, list[tuple[str, bool]]] = {}
        for episode in episodes:
            if episode.id in placed and episode.numbers is not None:
                both = {
                    **rewritten.get((episode.key[0], None), {}),
                    **rewritten.get(episode.key, {}),
                }
                if not all(both.values()):
                    by_episode[episode.id] = sorted(
                        both.items(), key=lambda pair: len(pair[0]), reverse=True
                    )
        owner = {
            chunk_id: episode_id
            for episode_id in by_episode
            for chunk_id, _ in placed[episode_id]
        }
        gone: set[int] = set()
        seams: list[int] = []
        for chunk_id, _, text in self._chunk_texts(connection, list(owner)):
            if not _still_says(term, text, ()):
                seams.append(chunk_id)
            elif not _still_says(term, text, by_episode[owner[chunk_id]]):
                gone.add(chunk_id)
        texts = {
            chunk_id: text
            for chunk_id, _, text in self._chunk_texts(
                connection, [*seams, *(chunk_id + 1 for chunk_id in seams)]
            )
        }
        for chunk_id in seams:
            text = f"{texts[chunk_id]} {texts[chunk_id + 1]}"
            # A short chunk's seam also holds words of those before it.
            first = by_id[owner[chunk_id]].first_chunk
            for earlier in range(chunk_id - 1, first - 1, -1):
                if _still_says(term, text, ()):
                    break
                [[_, _, more]] = self._chunk_texts(connection, [earlier])
                text = f"{more} {text}"
            if not _still_says(term, text, by_episode[owner[chunk_id]]):
                gone.add(chunk_id)
        for episode_id in by_episode:
            left = [pair for pair in placed[episode_id] if pair[0] not in gone]
            if left:
                placed[episode_id] = left
            else:
                del placed[episode_id]

    def _candidates(
        self,
        connection: sqlite3.Connection,
        query: SearchQuery,
        allowed: set[EpisodeKey],
        spellings: Sequence[Rewrite],
        speaker: str | None,
        names: Mapping[EpisodeKey, Mapping[str, str]],
    ) -> list[_Candidate]:
        """Find the episodes that match a search by what was heard, best first.

        An episode that says every word within one chunk ranks before one
        that does not. With ``speaker``, one speaker whose name contains it
        says every word.
        """
        episodes = self._episodes(connection)
        # Rarest first, so that a common word is looked at only in the episodes
        # that say the others.
        required: list[_Found] = []
        by_id = {episode.id: episode for episode in episodes}
        for requirement in sorted(
            query.required, key=lambda terms: self._said_in(connection, terms)
        ):
            found = self._find(connection, requirement, spellings, episodes, allowed)
            required.append(found)
            allowed = {by_id[episode_id].key for episode_id in found.episodes}
        matching = required[-1].episodes
        if query.excluded:
            matching -= self._find(
                connection, query.excluded, spellings, episodes, allowed
            ).episodes
        chosen = {e.id: e for e in episodes if e.id in matching}
        starts = [episode.first_chunk for episode in episodes]
        # The chunks of each episode, and how well each meets each requirement.
        met: dict[int, dict[int, dict[int, float]]] = {e: {} for e in chosen}
        for i, found in enumerate(required):
            for chunk_id, score in found.chunks.items():
                episode = episodes[bisect_right(starts, chunk_id) - 1]
                if episode.id in chosen:
                    met[episode.id].setdefault(chunk_id, {})[i] = score
        speakers: dict[int, dict[str, str]] = {}
        if speaker is not None:
            speakers = self._speaking(
                connection, chosen, met, len(required), speaker, names
            )
        ranked: list[tuple[tuple[bool, float], _Candidate]] = []
        for episode_id, episode in chosen.items():
            if speaker is not None and episode_id not in speakers:
                continue
            scored = sorted(
                (
                    (len(scores) == len(required), sum(scores.values()), -chunk_id)
                    for chunk_id, scores in met[episode_id].items()
                ),
                reverse=True,
            )
            together, best, _ = scored[0] if scored else (False, 0.0, 0)
            if not together:
                best = sum(
                    max((s[i] for s in met[episode_id].values() if i in s), default=0.0)
                    for i in range(len(required))
                )
            ranked.append(
                (
                    (together, best),
                    _Candidate(
                        episode,
                        [-chunk_id for _, _, chunk_id in scored],
                        speakers.get(episode_id),
                    ),
                )
            )
        ranked.sort(key=lambda pair: pair[0], reverse=True)
        return [candidate for _, candidate in ranked]

    def _speaking(
        self,
        connection: sqlite3.Connection,
        chosen: Mapping[int, _Episode],
        met: dict[int, dict[int, dict[int, float]]],
        requirements: int,
        speaker: str,
        names: Mapping[EpisodeKey, Mapping[str, str]],
    ) -> dict[int, dict[str, str]]:
        """Find who says every word in each episode, and keep only the chunks they say.

        Args:
            connection: The index.
            chosen: The episodes that match, by ID.
            met: The chunks of each that meet a requirement; those of other
                speakers are removed.
            requirements: How many requirements there are.
            speaker: What the speaker's name contains, ignoring case.
            names: The name of each label that has one, by episode.

        Returns:
            The labels that say every word, and the speaker each is, by
            episode; an episode where no such speaker does is left out.
        """
        shown: dict[int, dict[str, str]] = {}
        for episode_id, episode in chosen.items():
            if episode.numbers is not None:
                every = shown_speakers(
                    json.loads(episode.numbers), names.get(episode.key, {})
                )
                shown[episode_id] = {
                    label: name
                    for label, name in every.items()
                    if speaker.casefold() in name.casefold()
                }
        owner = {c: e for e, labels in shown.items() if labels for c in met[e]}
        says: dict[int, dict[str, set[int]]] = defaultdict(lambda: defaultdict(set))
        labels: dict[int, str | None] = {}
        for chunk_id, label, _ in self._chunk_texts(connection, list(owner)):
            labels[chunk_id] = label
            episode_id = owner[chunk_id]
            if label in shown[episode_id]:
                says[episode_id][shown[episode_id][label]] |= met[episode_id][
                    chunk_id
                ].keys()
        speaking: dict[int, dict[str, str]] = {}
        for episode_id, by_name in says.items():
            every = {name for name, m in by_name.items() if len(m) == requirements}
            if every:
                speaking[episode_id] = {
                    label: name
                    for label, name in shown[episode_id].items()
                    if name in every
                }
                met[episode_id] = {
                    chunk_id: scores
                    for chunk_id, scores in met[episode_id].items()
                    if labels[chunk_id] in speaking[episode_id]
                }
        return speaking

    def _passages(
        self,
        connection: sqlite3.Connection,
        candidate: _Candidate,
        layers: Layers,
        remembered: SpellingsSaid,
        query: SearchQuery,
    ) -> list[Passage]:
        """Cut an episode's passages from what was heard, corrected as its transcript is.

        Returns:
            Up to three passages, best first; none when no chunk, corrected,
            says any of the words.
        """
        episode = candidate.episode
        speakers = shown_speakers(json.loads(episode.numbers or "{}"), layers.names)
        passages: dict[float, Passage] = {}
        for chunk_id in candidate.chunks:
            if episode.numbers is None:
                said = self._captions(connection, episode, chunk_id, chunk_id)
            else:
                stretch = self._stretch(connection, episode, chunk_id, chunk_id)
                own = [
                    w
                    for w in stretch.words
                    if stretch.first <= w.heard[0] <= stretch.last
                ]
                by = speakers.get(own[0].label or "")
                said = [
                    s
                    for s in sentences(
                        correct_spellings(stretch.words, remembered, layers.fixes),
                        speakers,
                    )
                    if s.speaker == by
                    and s.words
                    and s.words[-1].start >= own[0].start
                    and s.words[0].start <= own[-1].start
                ]
            if passage := _passage(said, query):
                passages.setdefault(passage.start, passage)
            if len(passages) == PASSAGES_PER_EPISODE:
                break
        if passages:
            return list(passages.values())
        # Words across two chunks, or written by a fix over another fix, are
        # found in the whole episode.
        if episode.numbers is None:
            said = self._captions(
                connection, episode, episode.first_chunk, episode.last_chunk
            )
        else:
            stretch = self._stretch(
                connection, episode, episode.first_chunk, episode.last_chunk
            )
            said = sentences(
                correct_spellings(stretch.words, remembered, layers.fixes), speakers
            )
        if candidate.speakers is not None:
            shown = set(candidate.speakers.values())
            said = [s for s in said if s.speaker in shown]
        passage = _passage(said, query)
        return [passage] if passage else []

    async def search(
        self,
        query: SearchQuery,
        feed_id: str | None,
        speaker: str | None,
        published_after: datetime | None,
        published_before: datetime | None,
        limit: int,
    ) -> SearchResult:
        """Find the episodes that say every word of a search, best first.

        Waits for the first sync since the server started, running one if
        none is running, and never for a later one. Every spelling and name
        saved before it was called applies.

        Args:
            query: What must, and must not, be said.
            feed_id: Only episodes of this feed; None for every feed.
            speaker: Only passages of a speaker whose name contains this,
                ignoring case; None for every passage.
            published_after: Only episodes published at or after this time.
            published_before: Only episodes published before this time.
            limit: How many episodes to return.

        Returns:
            The best episodes, each with up to three passages, and how many
            matched. Those returned are checked as corrected. The rest are
            counted by what was heard, which can count an episode whose
            spellings undo one another.

        Raises:
            DatabaseOperationError: If a read of the database fails.
            sqlite3.Error: If the index cannot be read or written.
        """
        await self._ready()
        if not query.required:
            return SearchResult(episodes=[], total=0)
        allowed = await self._download_db.get_transcribed_keys(
            feed_id, published_after, published_before
        )
        terms = [*(t for r in query.required for t in r), *query.excluded]
        spellings = await self._layer_db.spellings_with(
            {word for term in terms for word in term.words}
        )
        names = await self._layer_db.voice_names(feed_id) if speaker else {}
        found: list[EpisodeMatch] = []
        with self._connect() as connection:
            connection.execute("BEGIN")
            candidates = await asyncio.to_thread(
                lambda: self._candidates(
                    connection, query, allowed, rewrites(spellings), speaker, names
                )
            )
            total = len(candidates)
            for at in range(0, len(candidates), limit):
                some = candidates[at : at + limit]
                downloads = await self._downloads([c.episode.key for c in some])
                layers = await self._layer_db.layers(
                    [c.episode.key for c in some if c.episode.numbers is not None]
                )
                remembered = SpellingsSaid.of_any(layers.values())
                for candidate in some:
                    key = candidate.episode.key
                    if key not in downloads:
                        total -= 1
                        continue
                    passages = await asyncio.to_thread(
                        self._passages,
                        connection,
                        candidate,
                        layer := layers.get(key, AS_TRANSCRIBED),
                        remembered.only(layer.remembered),
                        query,
                    )
                    if not passages:
                        total -= 1
                        continue
                    found.append(
                        EpisodeMatch(
                            downloads[key],
                            candidate.episode.numbers is not None,
                            passages,
                        )
                    )
                    if len(found) == limit:
                        return SearchResult(episodes=found, total=total)
        return SearchResult(episodes=found, total=total)

    def stretches(self, keys: Iterable[EpisodeKey], words: str) -> Iterator[Stretch]:
        """Read every chunk of some episodes that says some words as transcribed.

        It blocks, so it is read on a worker thread, after a ``sync`` of their
        feed.

        Args:
            keys: The episodes; one without anypod's transcript in the index
                is passed over.
            words: The words, as a spelling's wrong side; every chunk is read
                when they have no letter or digit.

        Yields:
            Each chunk, one episode after another in the order given. Words
            that run on into the next chunk are in the one they start in.

        Raises:
            TranscriptReadError: If the last sync could not read the
                transcript of one of the episodes.
        """
        term = Term(tuple(words_of(words)), False)
        with self._connect() as connection:
            connection.execute("BEGIN")
            tables = ("chunk_text", "seam_text") if term.words else ()
            said = {
                chunk_id
                for table in tables
                for (chunk_id,) in connection.execute(
                    f"SELECT rowid FROM {table} WHERE {table} MATCH ?", (term.fts(),)
                )
            }
            episodes = {e.key: e for e in self._episodes(connection)}
            for key in keys:
                if key in self._unreadable:
                    raise TranscriptReadError("The transcript cannot be read.", *key)
                episode = episodes.get(key)
                if episode is None or episode.numbers is None:
                    continue
                for chunk_id in range(episode.first_chunk, episode.last_chunk + 1):
                    if not term.words or chunk_id in said:
                        yield self._stretch(connection, episode, chunk_id, chunk_id)

    def _said(
        self,
        connection: sqlite3.Connection,
        episode: _Episode,
        layers: Layers,
        start: float,
        end: float,
    ) -> list[str] | None:
        """Read what is said in one span of an episode; see ``said``."""
        [first, last] = connection.execute(
            'SELECT min(id), max(id) FROM chunk WHERE episode_id = ? AND "end" > ? '
            "AND start < ?",
            (episode.id, start, end),
        ).fetchone()
        if first is None:
            return []
        if episode.numbers is None:
            return [
                s.text
                for s in self._captions(connection, episode, first, last)
                if s.end > start and s.start < end
            ]
        stretch = self._stretch(connection, episode, first, last)
        before = [w for w in stretch.words if w.heard[0] < stretch.first]
        if (
            before
            and before[0].heard[0] > 0
            and not any(closes_sentence(w.text) for w in before)
            and len({w.label for w in before}) == 1
        ):
            # Speech without punctuation is cut by time, from where it starts.
            return None
        return [
            s.text
            for s in sentences(
                correct_spellings(
                    stretch.words, SpellingsSaid(layers.remembered), layers.fixes
                ),
                {},
            )
            if any(w.end > start and w.start < end for w in s.words or ())
        ]

    async def said(
        self, spans: Sequence[tuple[Download, float, float]]
    ) -> list[list[str] | None]:
        """Read the sentences said in spans of episodes, as they read now.

        Answers only once the first sync since the server started has
        finished, and only for an episode indexed as it was last heard. It
        never waits for a sync.

        Args:
            spans: Each span's episode, and where it starts and ends, in
                seconds.

        Returns:
            For each span, in order, the text of every sentence with a word
            in it, or, in a transcript that does not time its words, of every
            sentence that overlaps it; None where the index cannot answer.

        Raises:
            DatabaseOperationError: If reading the layers fails.
            sqlite3.Error: If the index cannot be read.
        """
        if not self._synced:
            return [None] * len(spans)
        downloads = {
            (download.feed_id, download.id): download
            for download, _, _ in spans
            if transcript_kind(download) != TranscriptKind.NONE
        }
        versions = await self._store.heard_versions(list(downloads.values()))
        layers = await self._layer_db.layers(
            [
                key
                for key, download in downloads.items()
                if transcript_kind(download) == TranscriptKind.ANYPOD
            ]
        )

        def read() -> list[list[str] | None]:
            with self._connect() as connection:
                connection.execute("BEGIN")
                current = {
                    (feed_id, download_id)
                    for feed_id, download_id, version in connection.execute(
                        "SELECT feed_id, download_id, version FROM episode"
                    )
                    if versions.get((feed_id, download_id)) == version
                }
                episodes = {e.key: e for e in self._episodes(connection)}
                said: list[list[str] | None] = []
                for download, start, end in spans:
                    key = (download.feed_id, download.id)
                    if key not in current:
                        said.append(None)
                    elif key not in episodes:
                        said.append([])
                    else:
                        said.append(
                            self._said(
                                connection,
                                episodes[key],
                                layers.get(key, AS_TRANSCRIBED),
                                start,
                                end,
                            )
                        )
                return said

        return await asyncio.to_thread(read)
