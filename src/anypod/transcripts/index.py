"""The search index over every stored transcript: SQLite FTS5, in its own file.

The index is derived data. It lives in its own SQLite file in the data
directory, apart from the application database, and is brought up to date
from the transcripts in the background whenever something asks for it: the
server's start, a transcript published, a layer changed. An episode whose
transcript changed, by its fingerprint, is indexed again, replacing what was
indexed for it in one transaction, and one whose transcript is gone is
dropped. A spelling its podcast remembers changes the fingerprint of every
episode but the words of few, so an episode that still reads as indexed only
takes the new fingerprint. A missing file, or one written by an older version
of this module, is rebuilt from scratch.

A search waits only for the first sync since the server started. After that
it answers from the index as it stands, in one read snapshot, while a sync
may be writing beside it: an episode being indexed again is found as it was
until its new version commits. The episodes it may return are read from the
database at each search, so one removed is never returned.

Each episode is indexed whole, to decide which episodes have every word;
once per speaker, to decide which have every word in what one speaker said;
and in chunks of about 40 seconds of sentences, to rank them and find the
passages. A chunk never spans two speakers.
"""

import asyncio
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager, suppress
import contextvars
from dataclasses import dataclass
from datetime import datetime
import logging
from pathlib import Path
import sqlite3
import time

from ..db import DownloadDatabase
from ..db.types import Download, DownloadStatus
from ..exceptions import TranscriptReadError
from ..metrics import MetricEvent, ended_by
from .query import SearchQuery, words_of
from .store import LoadedTranscript, TranscriptStore, transcript_kind
from .transcript import Sentence, TranscriptKind

logger = logging.getLogger(__name__)

INDEX_VERSION = 5
"""Bump when the schema, the tokenizer or how transcripts are chunked changes."""

CHUNK_SECONDS = 40.0
PASSAGE_WORDS = 30
PASSAGES_PER_EPISODE = 3

_TOKENIZER = "unicode61 remove_diacritics 2"
_SCHEMA = f"""
CREATE TABLE episode (
    id INTEGER PRIMARY KEY,
    feed_id TEXT NOT NULL,
    download_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    -- The digest of the reading indexed; NULL for the source's captions.
    reading TEXT,
    tenths INTEGER NOT NULL,
    first_chunk INTEGER,
    last_chunk INTEGER,
    UNIQUE (feed_id, download_id)
);
-- Each of anypod's episodes as transcribed, to tell which corrections change it.
CREATE TABLE heard (
    episode_id INTEGER PRIMARY KEY,
    text TEXT NOT NULL
);
CREATE TABLE sentence (
    episode_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    start REAL NOT NULL,
    "end" REAL NOT NULL,
    -- Unrounded, from its earliest word to its latest; start and end when
    -- the transcript does not time its words.
    words_start REAL NOT NULL,
    words_end REAL NOT NULL,
    speaker TEXT,
    text TEXT NOT NULL,
    PRIMARY KEY (episode_id, position)
) WITHOUT ROWID;
CREATE TABLE chunk (
    id INTEGER PRIMARY KEY,
    episode_id INTEGER NOT NULL,
    first_sentence INTEGER NOT NULL,
    last_sentence INTEGER NOT NULL,
    speaker TEXT
);
CREATE INDEX chunk_episode ON chunk (episode_id);
CREATE VIRTUAL TABLE chunk_text USING fts5(
    text, content='', contentless_delete=1, tokenize='{_TOKENIZER}'
);
CREATE VIRTUAL TABLE episode_text USING fts5(
    text, content='', contentless_delete=1, tokenize='{_TOKENIZER}'
);
CREATE TABLE episode_speaker (
    id INTEGER PRIMARY KEY,
    episode_id INTEGER NOT NULL,
    speaker TEXT NOT NULL
);
CREATE INDEX episode_speaker_episode ON episode_speaker (episode_id);
CREATE VIRTUAL TABLE speaker_text USING fts5(
    text, content='', contentless_delete=1, tokenize='{_TOKENIZER}'
);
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


def _chunks(sentences: Sequence[Sentence]) -> list[tuple[int, int]]:
    """Group sentences into chunks of about 40 seconds that keep to one speaker.

    Returns:
        Each chunk's first and last sentence position.
    """
    chunks: list[tuple[int, int]] = []
    first = 0
    for i, sentence in enumerate(sentences):
        if i > first and sentence.speaker != sentences[first].speaker:
            chunks.append((first, i - 1))
            first = i
        if sentence.end - sentences[first].start >= CHUNK_SECONDS:
            chunks.append((first, i))
            first = i + 1
    if first < len(sentences):
        chunks.append((first, len(sentences) - 1))
    return chunks


def _like_pattern(text: str) -> str:
    """Write a LIKE pattern that matches text containing ``text``."""
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _indexed_text(texts: Iterable[str]) -> str:
    """Return the words of ``texts`` split as a search's are.

    SQLite's tokenizer alone would keep letters that ``words_of`` takes apart,
    such as й and Korean syllables, so a search would never match them.
    """
    return " ".join(word for text in texts for word in words_of(text))


type _SentenceRow = tuple[float, float, str | None, str]
"""A stored sentence's start, end, speaker and text."""


def _passage(sentences: Sequence[_SentenceRow], query: SearchQuery) -> Passage | None:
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
    for i, (_, _, _, text) in enumerate(sentences):
        found = words_of(text)
        words += found
        owner += [i] * len(found)
    spans = [(r, owner[a], owner[b]) for r, a, b in query.matches(words)]
    if not spans:
        return None
    met = [{r for r, a, b in spans if a <= i <= b} for i in range(len(sentences))]
    best = max(range(len(sentences)), key=lambda i: len(met[i]))
    first = min(a for _, a, b in spans if a <= best <= b)
    last = max(b for _, a, b in spans if a <= best <= b)
    count = sum(len(sentences[i][3].split()) for i in range(first, last + 1))
    while count < PASSAGE_WORDS and (first > 0 or last < len(sentences) - 1):
        if last < len(sentences) - 1:
            last += 1
            count += len(sentences[last][3].split())
        if count < PASSAGE_WORDS and first > 0:
            first -= 1
            count += len(sentences[first][3].split())
    return Passage(
        start=sentences[first][0],
        end=sentences[last][1],
        speaker=sentences[best][2],
        text=" ".join(text for _, _, _, text in sentences[first : last + 1]),
    )


class TranscriptIndex:
    """Search every stored transcript for words, keeping the index up to date.

    One sync writes the index at a time; searches read it beside a sync. Each
    step runs on a worker thread with a connection of its own.

    Attributes:
        _path: The index's file.
        _store: Loads transcripts and their fingerprints.
        _download_db: Lists the downloads that have transcripts.
        _lock: Lets one sync write the index at a time.
        _synced: Whether a sync has finished since the server started.
        _requested: The feeds a sync was asked for since the background
            worker last took one, None for every feed.
        _worker: The background task running the syncs asked for, if any.
        _unreadable: The fingerprint of each transcript that could not be
            read, by feed ID and download ID, so it is tried again only once
            it changes.
    """

    def __init__(
        self, path: Path, store: TranscriptStore, download_db: DownloadDatabase
    ) -> None:
        self._path = path
        self._store = store
        self._download_db = download_db
        self._lock = asyncio.Lock()
        self._synced = False
        self._requested: set[str | None] = set()
        self._worker: asyncio.Task[None] | None = None
        self._unreadable: dict[tuple[str, str], str] = {}

    @contextmanager
    def _connect(self) -> Generator[sqlite3.Connection]:
        """Open the index, rebuilding it when its version is not this module's."""
        connection = sqlite3.connect(self._path)
        try:
            [version] = connection.execute("PRAGMA user_version").fetchone()
            if version != INDEX_VERSION:
                connection.close()
                for suffix in ("", "-wal", "-shm"):
                    Path(f"{self._path}{suffix}").unlink(missing_ok=True)
                connection = sqlite3.connect(self._path)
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

    def _indexed(self, feed_id: str | None) -> dict[tuple[str, str], tuple[int, str]]:
        """Read the ID and fingerprint of each indexed episode of a feed, or of every feed."""
        with self._connect() as connection:
            return {
                (feed_id, download_id): (episode_id, fingerprint)
                for feed_id, download_id, episode_id, fingerprint in connection.execute(
                    "SELECT feed_id, download_id, id, fingerprint FROM episode "
                    "WHERE ?1 IS NULL OR feed_id = ?1",
                    (feed_id,),
                )
            }

    @staticmethod
    def _delete(connection: sqlite3.Connection, episode_id: int) -> None:
        """Delete one episode's rows, inside the caller's transaction."""
        connection.execute(
            "DELETE FROM chunk_text WHERE rowid IN "
            "(SELECT id FROM chunk WHERE episode_id = ?)",
            (episode_id,),
        )
        connection.execute("DELETE FROM chunk WHERE episode_id = ?", (episode_id,))
        connection.execute(
            "DELETE FROM speaker_text WHERE rowid IN "
            "(SELECT id FROM episode_speaker WHERE episode_id = ?)",
            (episode_id,),
        )
        connection.execute(
            "DELETE FROM episode_speaker WHERE episode_id = ?", (episode_id,)
        )
        connection.execute("DELETE FROM sentence WHERE episode_id = ?", (episode_id,))
        connection.execute("DELETE FROM heard WHERE episode_id = ?", (episode_id,))
        connection.execute("DELETE FROM episode_text WHERE rowid = ?", (episode_id,))
        connection.execute("DELETE FROM episode WHERE id = ?", (episode_id,))

    def _remove(self, episode_ids: list[int]) -> None:
        """Drop episodes from the index."""
        with self._connect() as connection, connection:
            for episode_id in episode_ids:
                self._delete(connection, episode_id)

    def _readings(
        self, keys: Iterable[tuple[str, str]]
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Read the digest and the transcribed words each episode of anypod's was indexed with."""
        with self._connect() as connection:
            return {
                key: found
                for key in keys
                if (
                    found := connection.execute(
                        "SELECT reading, heard.text FROM episode "
                        "JOIN heard ON heard.episode_id = episode.id "
                        "WHERE feed_id = ? AND download_id = ?",
                        key,
                    ).fetchone()
                )
            }

    def _keep(
        self, unchanged: dict[tuple[str, str], tuple[str, str]]
    ) -> set[tuple[str, str]]:
        """Give episodes that read as indexed the fingerprint they have now.

        Returns:
            Those it did. An episode a cancelled sync wrote meanwhile (see
            ``_add``) no longer has the reading, and is left out.
        """
        with self._connect() as connection, connection:
            return {
                key
                for key, (fingerprint, reading) in unchanged.items()
                if connection.execute(
                    "UPDATE episode SET fingerprint = ? "
                    "WHERE feed_id = ? AND download_id = ? AND reading = ?",
                    (fingerprint, *key, reading),
                ).rowcount
            }

    def _add(self, key: tuple[str, str], loaded: LoadedTranscript) -> None:
        """Index one episode's transcript, replacing whatever is indexed for it.

        A sync cancelled while this runs on its worker thread, such as a
        first search's whose caller went away, lets the next sync start before
        this commits, so that sync can find the episode missing and index it
        as well; the later of the two replaces the other.
        """
        transcript, reading = loaded.transcript, loaded.reading
        sentences = transcript.sentences
        with self._connect() as connection, connection:
            existing = connection.execute(
                "SELECT id FROM episode WHERE feed_id = ? AND download_id = ?", key
            ).fetchone()
            if existing is not None:
                self._delete(connection, existing[0])
            cursor = connection.execute(
                "INSERT INTO episode (feed_id, download_id, fingerprint, reading, "
                "tenths) VALUES (?, ?, ?, ?, ?)",
                (
                    *key,
                    loaded.fingerprint,
                    reading.digest if reading else None,
                    transcript.tenths,
                ),
            )
            episode_id = cursor.lastrowid
            if reading is not None:
                connection.execute(
                    "INSERT INTO heard (episode_id, text) VALUES (?, ?)",
                    (episode_id, reading.heard),
                )
            connection.executemany(
                'INSERT INTO sentence (episode_id, position, start, "end", '
                "words_start, words_end, speaker, text) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        episode_id,
                        i,
                        s.start,
                        s.end,
                        min(word.start for word in s.words or (s,)),
                        max(word.end for word in s.words or (s,)),
                        s.speaker,
                        s.text,
                    )
                    for i, s in enumerate(sentences)
                ],
            )
            chunk_ids: list[int] = []
            for first, last in _chunks(sentences):
                cursor = connection.execute(
                    "INSERT INTO chunk (episode_id, first_sentence, last_sentence, "
                    "speaker) VALUES (?, ?, ?, ?)",
                    (episode_id, first, last, sentences[first].speaker),
                )
                assert cursor.lastrowid is not None
                chunk_ids.append(cursor.lastrowid)
                connection.execute(
                    "INSERT INTO chunk_text (rowid, text) VALUES (?, ?)",
                    (
                        cursor.lastrowid,
                        _indexed_text(s.text for s in sentences[first : last + 1]),
                    ),
                )
            connection.execute(
                "UPDATE episode SET first_chunk = ?, last_chunk = ? WHERE id = ?",
                (
                    min(chunk_ids, default=None),
                    max(chunk_ids, default=None),
                    episode_id,
                ),
            )
            connection.execute(
                "INSERT INTO episode_text (rowid, text) VALUES (?, ?)",
                (episode_id, _indexed_text(s.text for s in sentences)),
            )
            said: dict[str, list[str]] = {}
            for sentence in sentences:
                if sentence.speaker is not None:
                    said.setdefault(sentence.speaker, []).append(sentence.text)
            for speaker, texts in said.items():
                cursor = connection.execute(
                    "INSERT INTO episode_speaker (episode_id, speaker) VALUES (?, ?)",
                    (episode_id, speaker),
                )
                connection.execute(
                    "INSERT INTO speaker_text (rowid, text) VALUES (?, ?)",
                    (cursor.lastrowid, _indexed_text(texts)),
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

    async def _reading_as_indexed(
        self, downloads: list[Download]
    ) -> set[tuple[str, str]]:
        """Find the episodes whose changed layers change none of their words.

        They take their new fingerprint, so the next sync does not ask again.

        Args:
            downloads: Indexed episodes of anypod's whose fingerprint changed.

        Returns:
            The feed ID and download ID of each that needs no indexing.
        """
        if not downloads:
            return set()
        readings = await asyncio.to_thread(
            self._readings, [(d.feed_id, d.id) for d in downloads]
        )
        now = await self._store.reread(
            [d for d in downloads if (d.feed_id, d.id) in readings],
            {key: heard for key, (_, heard) in readings.items()},
        )
        unchanged = {
            key: found for key, found in now.items() if found[1] == readings[key][0]
        }
        return await asyncio.to_thread(self._keep, unchanged)

    async def _update(self, feed_id: str | None) -> tuple[int, int, int]:
        """Index what changed in a feed, or in every feed, since its last sync.

        Returns:
            How many episodes it indexed and removed, and how many of the
            feed, or of every feed, have a transcript.
        """
        downloads = await self._transcribed(feed_id)
        fingerprints = await self._store.fingerprints(list(downloads.values()))
        if gone := len(downloads) - len(fingerprints):
            logger.warning(
                "Downloads with a transcript whose file is gone are left out of "
                "transcript search.",
                extra={"count": gone},
            )
        indexed = await asyncio.to_thread(self._indexed, feed_id)
        removed = [
            episode_id
            for key, (episode_id, _) in indexed.items()
            if key not in fingerprints
        ]
        changed = {
            key: fingerprint
            for key, fingerprint in fingerprints.items()
            if not (key in indexed and indexed[key][1] == fingerprint)
            and self._unreadable.get(key) != fingerprint
        }
        unchanged = await self._reading_as_indexed(
            [
                downloads[key]
                for key in changed
                if key in indexed
                and transcript_kind(downloads[key]) == TranscriptKind.ANYPOD
            ]
        )
        added = 0
        for key, fingerprint in changed.items():
            if key in unchanged:
                continue
            try:
                loaded = await self._store.load_with_fingerprint(downloads[key])
            except (FileNotFoundError, TranscriptReadError) as e:
                if isinstance(e, TranscriptReadError):
                    logger.error(
                        "A transcript cannot be read; its episode is left out of "
                        "transcript search until it changes.",
                        extra={"feed_id": key[0], "download_id": key[1]},
                        exc_info=e,
                    )
                    self._unreadable[key] = fingerprint
                if key in indexed:
                    removed.append(indexed[key][0])
                continue
            await asyncio.to_thread(self._add, key, loaded)
            added += 1
        if removed:
            await asyncio.to_thread(self._remove, removed)
        if feed_id is None:
            self._synced = True
        return added, len(removed), len(fingerprints)

    def _search(
        self,
        query: SearchQuery,
        allowed: set[tuple[str, str]],
        speaker: str | None,
        limit: int,
    ) -> tuple[list[tuple[tuple[str, str], bool, list[Passage]]], int]:
        """Run a search against the index, in one read snapshot; see ``search``."""
        with self._connect() as connection:
            connection.execute("BEGIN")
            return self._search_with(connection, query, allowed, speaker, limit)

    def _search_with(
        self,
        connection: sqlite3.Connection,
        query: SearchQuery,
        allowed: set[tuple[str, str]],
        speaker: str | None,
        limit: int,
    ) -> tuple[list[tuple[tuple[str, str], bool, list[Passage]]], int]:
        """Run a search over an open connection; see ``search``."""
        episodes = {
            episode_id: ((feed_id, download_id), bool(tenths), first, last)
            for episode_id, feed_id, download_id, tenths, first, last in (
                connection.execute(
                    "SELECT id, feed_id, download_id, tenths, first_chunk, last_chunk "
                    "FROM episode"
                )
            )
            if (feed_id, download_id) in allowed
        }
        # An episode matches when it says every word somewhere, or, with a
        # speaker, when that speaker says every word.
        matching = {
            episode_id: score
            for episode_id, score in connection.execute(
                "SELECT rowid, bm25(episode_text) FROM episode_text "
                "WHERE episode_text MATCH ?",
                (query.without_excluded(),),
            )
            if episode_id in episodes
        }
        speaker_filter = ""
        speaker_args: tuple[str, ...] = ()
        if speaker is not None:
            speaker_filter = " AND chunk.speaker LIKE ? ESCAPE '\\'"
            speaker_args = (_like_pattern(speaker),)
            said: dict[int, float] = {}
            for episode_id, score in connection.execute(
                "SELECT episode_speaker.episode_id, bm25(speaker_text) "
                "FROM speaker_text JOIN episode_speaker "
                "ON episode_speaker.id = speaker_text.rowid "
                "WHERE speaker_text MATCH ? AND episode_speaker.speaker LIKE ? "
                "ESCAPE '\\'",
                (query.all_of(), *speaker_args),
            ):
                said[episode_id] = min(score, said.get(episode_id, score))
            matching = {e: said[e] for e in matching if e in said}

        # Episodes that say every word within one chunk rank first, by their
        # best chunk; the rest follow, by how well the whole episode matches.
        together: dict[int, list[tuple[float, int]]] = {}
        for chunk_id, episode_id, score in connection.execute(
            "SELECT chunk.id, chunk.episode_id, bm25(chunk_text) FROM chunk_text "
            "JOIN chunk ON chunk.id = chunk_text.rowid "
            f"WHERE chunk_text MATCH ?{speaker_filter}",
            (query.all_of(), *speaker_args),
        ):
            if episode_id in matching:
                together.setdefault(episode_id, []).append((score, chunk_id))
        ranked = sorted(together, key=lambda e: min(together[e])) + sorted(
            (e for e in matching if e not in together), key=lambda e: matching[e]
        )

        results: list[tuple[tuple[str, str], bool, list[Passage]]] = []
        for episode_id in ranked[:limit]:
            key, tenths, first_chunk, last_chunk = episodes[episode_id]
            chunk_ids = [c for _, c in sorted(together.get(episode_id, []))]
            if len(chunk_ids) < PASSAGES_PER_EPISODE:
                chunk_ids += [
                    chunk_id
                    for (chunk_id,) in connection.execute(
                        "SELECT chunk.id FROM chunk_text "
                        "JOIN chunk ON chunk.id = chunk_text.rowid "
                        "WHERE chunk_text MATCH ? AND chunk_text.rowid BETWEEN ? AND ?"
                        f"{speaker_filter} ORDER BY bm25(chunk_text) LIMIT ?",
                        (
                            query.any_of(),
                            first_chunk,
                            last_chunk,
                            *speaker_args,
                            2 * PASSAGES_PER_EPISODE,
                        ),
                    )
                    if chunk_id not in chunk_ids
                ]
            passages = [
                passage
                for chunk_id in chunk_ids
                if (passage := self._chunk_passage(connection, chunk_id, query))
            ][:PASSAGES_PER_EPISODE]
            if not passages:
                # Only a phrase that runs across two chunks leaves no chunk
                # with any of the words; it is found in the whole episode.
                passages = self._episode_passages(
                    connection, episode_id, query, speaker_args
                )
            results.append((key, tenths, passages))
        return results, len(matching)

    @staticmethod
    def _chunk_passage(
        connection: sqlite3.Connection, chunk_id: int, query: SearchQuery
    ) -> Passage | None:
        """Read one chunk's sentences and cut its passage."""
        episode_id, first, last = connection.execute(
            "SELECT episode_id, first_sentence, last_sentence FROM chunk WHERE id = ?",
            (chunk_id,),
        ).fetchone()
        sentences = connection.execute(
            'SELECT start, "end", speaker, text FROM sentence WHERE episode_id = ? '
            "AND position BETWEEN ? AND ? ORDER BY position",
            (episode_id, first, last),
        ).fetchall()
        return _passage(sentences, query)

    @staticmethod
    def _episode_passages(
        connection: sqlite3.Connection,
        episode_id: int,
        query: SearchQuery,
        speaker_args: tuple[str, ...],
    ) -> list[Passage]:
        """Cut one passage from the whole episode, or from what a speaker said."""
        if not speaker_args:
            sentences = connection.execute(
                'SELECT start, "end", speaker, text FROM sentence '
                "WHERE episode_id = ? ORDER BY position",
                (episode_id,),
            ).fetchall()
            passage = _passage(sentences, query)
            return [passage] if passage else []
        by_speaker: dict[str, list[_SentenceRow]] = {}
        for row in connection.execute(
            'SELECT start, "end", speaker, text FROM sentence WHERE episode_id = ? '
            "AND speaker LIKE ? ESCAPE '\\' ORDER BY position",
            (episode_id, *speaker_args),
        ):
            by_speaker.setdefault(row[2], []).append(row)
        for sentences in by_speaker.values():
            if passage := _passage(sentences, query):
                return [passage]
        return []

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
        none is running, and never for a later one.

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
            matched.

        Raises:
            DatabaseOperationError: If listing the downloads fails.
            sqlite3.Error: If the index cannot be read or written.
        """
        if not self._synced:
            async with self._lock:
                if not self._synced:
                    await self._sync(None)
        if not query.required:
            return SearchResult(episodes=[], total=0)
        downloads = await self._transcribed(feed_id)
        allowed = {
            key
            for key, download in downloads.items()
            if (published_after is None or download.published >= published_after)
            and (published_before is None or download.published < published_before)
        }
        found, total = await asyncio.to_thread(
            self._search, query, allowed, speaker, limit
        )
        return SearchResult(
            episodes=[
                EpisodeMatch(downloads[key], tenths, passages)
                for key, tenths, passages in found
            ],
            total=total,
        )

    def _said(
        self,
        fingerprints: dict[tuple[str, str], str],
        spans: list[tuple[tuple[str, str], float, float]],
    ) -> list[list[str] | None]:
        """Read what is said in each span, in one read snapshot; see ``said``."""
        with self._connect() as connection:
            connection.execute("BEGIN")
            current: dict[tuple[str, str], int] = {}
            for key, fingerprint in fingerprints.items():
                found = connection.execute(
                    "SELECT id FROM episode WHERE feed_id = ? AND download_id = ? "
                    "AND fingerprint = ?",
                    (*key, fingerprint),
                ).fetchone()
                if found is not None:
                    current[key] = found[0]
            said: list[list[str] | None] = []
            for key, start, end in spans:
                if key not in current:
                    said.append(None)
                    continue
                found = connection.execute(
                    "SELECT words_start, words_end, text FROM sentence "
                    "WHERE episode_id = ? AND words_end > ? AND words_start < ? "
                    "ORDER BY position",
                    (current[key], start, end),
                ).fetchall()
                # A sentence whose words span the whole span may have none in
                # it, as when another speaker's sentence interleaves with it;
                # only its words could tell.
                ambiguous = len(found) > 1 and any(
                    first <= start and last >= end for first, last, _ in found
                )
                said.append(None if ambiguous else [text for _, _, text in found])
            return said

    async def said(
        self, spans: Sequence[tuple[Download, float, float]]
    ) -> list[list[str] | None]:
        """Read the sentences said in spans of episodes, as indexed.

        Answers only once the first sync since the server started has
        finished, and only for an episode indexed at its transcript's current
        fingerprint, so a transcript changed since it was indexed, as by a
        correction, is never read as it was. It never waits for a sync.

        Args:
            spans: Each span's episode, and where it starts and ends, in
                seconds.

        Returns:
            For each span, in order, the text of every sentence whose words,
            from its earliest to its latest, overlap it, or, in a transcript
            that does not time its words, of every sentence that overlaps it;
            None where the index cannot answer, which includes a span that
            several sentences overlap, one of them from before it starts to
            after it ends.

        Raises:
            DatabaseOperationError: If reading the layers fails.
            sqlite3.Error: If the index cannot be read.
        """
        if not self._synced:
            return [None] * len(spans)
        with_transcript = {
            (download.feed_id, download.id): download
            for download, _, _ in spans
            if transcript_kind(download) != TranscriptKind.NONE
        }
        fingerprints = await self._store.fingerprints(list(with_transcript.values()))
        return await asyncio.to_thread(
            self._said,
            fingerprints,
            [
                ((download.feed_id, download.id), start, end)
                for download, start, end in spans
            ],
        )
