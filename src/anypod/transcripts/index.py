"""The search index over every stored transcript: SQLite FTS5, in its own file.

The index is derived data. It lives in its own SQLite file in the data
directory, apart from the application database, and is brought up to date
from the transcripts before every search: an episode whose transcript
changed, by its fingerprint, is indexed again, and one whose transcript is
gone is dropped. A missing file, or one written by an older version of this
module, is rebuilt from scratch.

Each episode is indexed twice: whole, to decide which episodes have every
word, and in chunks of about 40 seconds of sentences, to rank them and find
the passages. A chunk never spans two speakers.
"""

import asyncio
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
import logging
from pathlib import Path
import sqlite3

from ..db import DownloadDatabase
from ..db.types import Download, DownloadStatus
from .query import SearchQuery
from .store import TranscriptStore, transcript_kind
from .transcript import Sentence, Transcript, TranscriptKind

logger = logging.getLogger(__name__)

INDEX_VERSION = 1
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
    tenths INTEGER NOT NULL,
    first_chunk INTEGER,
    last_chunk INTEGER,
    UNIQUE (feed_id, download_id)
);
CREATE TABLE sentence (
    episode_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    start REAL NOT NULL,
    "end" REAL NOT NULL,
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


def _passage(
    sentences: Sequence[tuple[float, float, str]],
    speaker: str | None,
    query: SearchQuery,
) -> Passage:
    """Cut the passage out of a chunk: the sentence that meets the most of the search.

    That sentence is joined by its neighbours, after it first, until the
    passage holds about 30 words.
    """
    scores = [query.requirements_met(text) for _, _, text in sentences]
    best = scores.index(max(scores))
    first = last = best
    words = len(sentences[best][2].split())
    while words < PASSAGE_WORDS and (first > 0 or last < len(sentences) - 1):
        if last < len(sentences) - 1:
            last += 1
            words += len(sentences[last][2].split())
        if words < PASSAGE_WORDS and first > 0:
            first -= 1
            words += len(sentences[first][2].split())
    return Passage(
        start=sentences[first][0],
        end=sentences[last][1],
        speaker=speaker,
        text=" ".join(text for _, _, text in sentences[first : last + 1]),
    )


class TranscriptIndex:
    """Search every stored transcript for words, keeping the index up to date.

    One sync or search uses the index at a time, each step on a worker thread
    with a connection of its own.

    Attributes:
        _path: The index's file.
        _store: Loads transcripts and their fingerprints.
        _download_db: Lists the downloads that have transcripts.
        _lock: Lets one sync or search use the index at a time.
        _downloads: Each indexed episode's download row, by feed ID and
            download ID, as of the last sync.
    """

    def __init__(
        self, path: Path, store: TranscriptStore, download_db: DownloadDatabase
    ) -> None:
        self._path = path
        self._store = store
        self._download_db = download_db
        self._lock = asyncio.Lock()
        self._downloads: dict[tuple[str, str], Download] = {}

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

    def _indexed(self) -> dict[tuple[str, str], tuple[int, str]]:
        """Read every indexed episode's ID and fingerprint."""
        with self._connect() as connection:
            return {
                (feed_id, download_id): (episode_id, fingerprint)
                for feed_id, download_id, episode_id, fingerprint in connection.execute(
                    "SELECT feed_id, download_id, id, fingerprint FROM episode"
                )
            }

    def _remove(self, episode_ids: list[int]) -> None:
        """Drop episodes from the index."""
        with self._connect() as connection, connection:
            for episode_id in episode_ids:
                connection.execute(
                    "DELETE FROM chunk_text WHERE rowid IN "
                    "(SELECT id FROM chunk WHERE episode_id = ?)",
                    (episode_id,),
                )
                connection.execute(
                    "DELETE FROM chunk WHERE episode_id = ?", (episode_id,)
                )
                connection.execute(
                    "DELETE FROM sentence WHERE episode_id = ?", (episode_id,)
                )
                connection.execute(
                    "DELETE FROM episode_text WHERE rowid = ?", (episode_id,)
                )
                connection.execute("DELETE FROM episode WHERE id = ?", (episode_id,))

    def _add(
        self, key: tuple[str, str], fingerprint: str, transcript: Transcript
    ) -> None:
        """Index one episode's transcript."""
        sentences = transcript.sentences
        with self._connect() as connection, connection:
            cursor = connection.execute(
                "INSERT INTO episode (feed_id, download_id, fingerprint, tenths) "
                "VALUES (?, ?, ?, ?)",
                (*key, fingerprint, transcript.tenths),
            )
            episode_id = cursor.lastrowid
            connection.executemany(
                'INSERT INTO sentence (episode_id, position, start, "end", speaker, '
                "text) VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (episode_id, i, s.start, s.end, s.speaker, s.text)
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
                        " ".join(s.text for s in sentences[first : last + 1]),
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
                (episode_id, " ".join(s.text for s in sentences)),
            )

    async def sync(self) -> None:
        """Bring the index up to date with every download's transcript.

        Raises:
            DatabaseOperationError: If listing the downloads fails.
            sqlite3.Error: If the index cannot be read or written.
        """
        async with self._lock:
            await self._sync()

    async def _sync(self) -> None:
        """Bring the index up to date; the caller holds the lock."""
        downloads = {
            (download.feed_id, download.id): download
            for download in await self._download_db.get_downloads_by_status(
                DownloadStatus.DOWNLOADED
            )
            if transcript_kind(download) != TranscriptKind.NONE
        }
        fingerprints = await self._store.fingerprints(list(downloads.values()))
        if gone := len(downloads) - len(fingerprints):
            logger.warning(
                "Downloads with a transcript whose file is gone are left out of "
                "transcript search.",
                extra={"count": gone},
            )
        indexed = await asyncio.to_thread(self._indexed)
        stale = [
            episode_id
            for key, (episode_id, fingerprint) in indexed.items()
            if fingerprints.get(key) != fingerprint
        ]
        if stale:
            await asyncio.to_thread(self._remove, stale)
        added = 0
        for key, fingerprint in list(fingerprints.items()):
            if key in indexed and indexed[key][1] == fingerprint:
                continue
            try:
                transcript = await self._store.load(downloads[key])
            except FileNotFoundError:
                del fingerprints[key]
                continue
            await asyncio.to_thread(self._add, key, fingerprint, transcript)
            added += 1
        self._downloads = {key: downloads[key] for key in fingerprints}
        if stale or added:
            logger.info(
                "Updated the transcript search index.",
                extra={"indexed": added, "removed": len(stale)},
            )

    def _search(
        self,
        query: SearchQuery,
        allowed: set[tuple[str, str]],
        speaker: str | None,
        limit: int,
    ) -> tuple[list[tuple[tuple[str, str], bool, list[Passage]]], int]:
        """Run a search against the index; see ``search``."""
        with self._connect() as connection:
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
        speaker_filter = ""
        speaker_args: tuple[str, ...] = ()
        if speaker is not None:
            speaker_filter = " AND chunk.speaker LIKE ? ESCAPE '\\'"
            speaker_args = (_like_pattern(speaker),)
            spoken = {
                episode_id
                for (episode_id,) in connection.execute(
                    "SELECT DISTINCT episode_id FROM chunk WHERE speaker LIKE ? "
                    "ESCAPE '\\'",
                    speaker_args,
                )
            }
            episodes = {k: v for k, v in episodes.items() if k in spoken}

        # An episode matches when it says every word somewhere.
        matching = {
            episode_id: score
            for episode_id, score in connection.execute(
                "SELECT rowid, bm25(episode_text) FROM episode_text "
                "WHERE episode_text MATCH ?",
                (query.without_excluded(),),
            )
            if episode_id in episodes
        }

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
                self._chunk_passage(connection, chunk_id, query)
                for chunk_id in chunk_ids[:PASSAGES_PER_EPISODE]
            ]
            results.append((key, tenths, passages))
        return results, len(matching)

    @staticmethod
    def _chunk_passage(
        connection: sqlite3.Connection, chunk_id: int, query: SearchQuery
    ) -> Passage:
        """Read one chunk's sentences and cut its passage."""
        episode_id, first, last, speaker = connection.execute(
            "SELECT episode_id, first_sentence, last_sentence, speaker FROM chunk "
            "WHERE id = ?",
            (chunk_id,),
        ).fetchone()
        sentences = connection.execute(
            'SELECT start, "end", text FROM sentence WHERE episode_id = ? '
            "AND position BETWEEN ? AND ? ORDER BY position",
            (episode_id, first, last),
        ).fetchall()
        return _passage(sentences, speaker, query)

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

        Brings the index up to date first.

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
        async with self._lock:
            await self._sync()
            if not query.required:
                return SearchResult(episodes=[], total=0)
            allowed = {
                key
                for key, download in self._downloads.items()
                if (feed_id is None or download.feed_id == feed_id)
                and (published_after is None or download.published >= published_after)
                and (published_before is None or download.published < published_before)
            }
            found, total = await asyncio.to_thread(
                self._search, query, allowed, speaker, limit
            )
            return SearchResult(
                episodes=[
                    EpisodeMatch(self._downloads[key], tenths, passages)
                    for key, tenths, passages in found
                ],
                total=total,
            )
