"""Correction operations: name a speaker, fix a spelling, and list and remove a podcast's spellings.

A correction writes to the layers the editor writes to, so it shows at once
wherever a transcript is read: ``read_transcript``, search, the RSS
transcript and new clips. Each is one transaction, after which the search
index reads the episodes it changed again in the background. A dry run goes
through the same transaction and rolls it back, so it reports exactly what
the change would do.

Only a transcript anypod made can be corrected; the source's captions have
no layers. Everything stays inside the episode's podcast: its speakers and
its remembered spellings.
"""

import asyncio
from bisect import bisect_left
from collections.abc import Sequence
from datetime import datetime

from pydantic import BaseModel

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase, LayerDatabase
from ..db.layer_db import FeedLayers, SpeakerNamed, SpeakerNotShown
from ..db.types import Download, Layers, Spelling
from ..exceptions import (
    FeedNotFoundError,
    InvalidArgumentsError,
    OperationRefusedError,
    TranscriptChangedError,
)
from ..path_manager import PathManager
from ..transcripts import TranscriptIndex, TranscriptKind, transcript_kind
from ..transcripts.edit import CONTEXT_WORDS, LABEL
from ..transcripts.layers import SpokenWord, apply_spellings, correct
from ..transcripts.raw import RawTranscript
from ..transcripts.render import label_numbers, spoken_words
from ..transcripts.store import read_raw
from .feed_checks import require_downloads, require_known_feed
from .transcripts import NO_TRANSCRIPT

CONTEXTS = 5
"""The most places ``fix_spelling`` shows."""

NO_SPEAKERS = (
    "This episode's transcript is the source's captions, which name no speakers."
)
NOT_CORRECTABLE = (
    "This episode's transcript is the source's captions, which cannot be corrected."
)
NOT_REMEMBERING = (
    "This feed does not remember spellings. Give a download_id to fix one episode."
)
VOICES_PENDING = "This episode's voices are not recognised yet. Try again in a minute."


class SpeakerNameResult(BaseModel):
    """What naming a speaker did, or would do.

    Attributes:
        speaker: What the episode shows for the speaker now.
        episodes: The episodes whose transcript changes.
        note: When the name was another speaker's, that the two were combined.
    """

    speaker: str
    episodes: int
    note: str | None


class SpellingFixResult(BaseModel):
    """What fixing a spelling did, or would do.

    Attributes:
        places: How many places the words are replaced in.
        episodes: How many episodes those places are in.
        contexts: Up to five of the places as they read after it, from
            different episodes when there are that many.
    """

    places: int
    episodes: int
    contexts: list[str]


class SpellingView(BaseModel):
    """One spelling a podcast remembers.

    Attributes:
        wrong: The words as transcribed.
        right: What they read as.
        download_id: The episode whose edit remembered it; None for one set
            with ``fix_spelling``.
        created: When it was remembered.
    """

    wrong: str
    right: str
    download_id: str | None
    created: datetime


class SpellingList(BaseModel):
    """The spellings a podcast remembers, newest first.

    Attributes:
        spellings: The spellings returned.
        total: How many match.
        truncated: When more match than are returned, how many.
    """

    spellings: list[SpellingView]
    total: int
    truncated: str | None


class RemovedSpelling(BaseModel):
    """A spelling a podcast no longer remembers.

    Attributes:
        wrong: The words as transcribed.
        right: What they had read as.
        episodes: The episodes whose transcript changed.
    """

    wrong: str
    right: str
    episodes: int


def _and(items: Sequence[str]) -> str:
    """Join items as ``a``, ``a and b`` or ``a, b and c``."""
    if len(items) < 2:
        return "".join(items)
    return f"{', '.join(items[:-1])} and {items[-1]}"


def _words(text: str) -> str:
    """Collapse runs of white space, as the transcript shows words."""
    return " ".join(text.split())


def _other_episodes(count: int) -> str:
    """Say how many other episodes, as the combine note words it."""
    match count:
        case 0:
            return "no other episode"
        case 1:
            return "1 other episode"
        case _:
            return f"{count:,} other episodes"


def _context(words: Sequence[SpokenWord], first: int, count: int) -> str:
    """The words around a place, as they read after the change."""
    around = words[max(0, first - CONTEXT_WORDS) : first + count + CONTEXT_WORDS]
    return " ".join(word.text for word in around)


def _contexts(places: Sequence[Sequence[str]]) -> list[str]:
    """Pick up to ``CONTEXTS`` places, one from each episode in turn."""
    picked: list[str] = []
    for round_ in range(CONTEXTS):
        for episode in places:
            if len(picked) == CONTEXTS:
                return picked
            if round_ < len(episode):
                picked.append(episode[round_])
    return picked


class _Episodes:
    """Find the episodes a correction acts on, and read their raw transcripts.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _download_db: Download database.
        _paths: Locates raw transcripts.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        paths: PathManager,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._download_db = download_db
        self._paths = paths

    async def anypod(self, feed_id: str, download_id: str, source: str) -> Download:
        """Return an episode that has anypod's transcript.

        Raises:
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            OperationRefusedError: If it has no transcript, or the source's,
                with ``source`` as the refusal.
        """
        await require_known_feed(self._config_store, self._feed_db, feed_id)
        [download] = await require_downloads(self._download_db, feed_id, [download_id])
        match transcript_kind(download):
            case TranscriptKind.NONE:
                raise OperationRefusedError(NO_TRANSCRIPT)
            case TranscriptKind.SOURCE:
                raise OperationRefusedError(source)
            case TranscriptKind.ANYPOD:
                return download

    async def raw(self, download: Download) -> RawTranscript:
        """Read an episode's raw transcript.

        Raises:
            OperationRefusedError: If it is gone, such as when a run pruned
                the episode after its row was read.
        """
        path = self._paths.raw_transcript_path(download.feed_id, download.id)
        try:
            return await asyncio.to_thread(read_raw, path)
        except FileNotFoundError as e:
            raise OperationRefusedError(NO_TRANSCRIPT) from e

    async def heard(
        self, downloads: Sequence[Download]
    ) -> list[tuple[Download, list[SpokenWord], str]]:
        """Read each episode's words as transcribed, with their labels and the transcript's digest.

        An episode whose raw transcript is gone, pruned since its row was
        read, is left out.
        """
        heard: list[tuple[Download, list[SpokenWord], str]] = []
        for download in downloads:
            path = self._paths.raw_transcript_path(download.feed_id, download.id)
            try:
                raw = await asyncio.to_thread(read_raw, path)
            except FileNotFoundError:
                continue
            heard.append((download, spoken_words(raw), raw.digest))
        return heard


class NameSpeaker:
    """Name, rename or unname a speaker an episode shows.

    Attributes:
        _episodes: Finds and reads episodes.
        _layer_db: Writes speakers and voices.
        _index: The search index, brought up to date after a change.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        layer_db: LayerDatabase,
        paths: PathManager,
        index: TranscriptIndex,
    ) -> None:
        self._episodes = _Episodes(config_store, feed_db, download_db, paths)
        self._layer_db = layer_db
        self._index = index

    async def __call__(
        self,
        feed_id: str,
        download_id: str,
        speaker: str,
        name: str | None,
        dry_run: bool,
    ) -> SpeakerNameResult:
        """Give the speaker an episode shows as ``speaker`` a name, or remove its name.

        A speaker with a voice print in the episode is renamed in every
        episode of the podcast it is in; one under 5 % of the words, without
        a print, in this episode alone. A name another speaker of the podcast
        has combines the two into that one.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            speaker: The speaker as the episode shows it, ignoring case.
            name: The name; None removes it.
            dry_run: Report what the change would do and change nothing.

        Returns:
            What the episode shows for the speaker now, the episodes whose
            transcript changed, and a note when two speakers were combined.

        Raises:
            InvalidArgumentsError: If ``name`` is empty or a label such as
                ``Speaker 6``.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            OperationRefusedError: If the episode has no transcript of
                anypod's, its voices are not recognised yet, or it shows no
                such speaker.
            DatabaseOperationError: If a database operation fails.
        """
        if name is not None:
            name = _words(name)
            if not name:
                raise InvalidArgumentsError(
                    "name cannot be an empty string. Give a name, or null to remove "
                    "the speaker's name."
                )
            if LABEL.fullmatch(name):
                raise InvalidArgumentsError(
                    f'"{name}" is a label, not a name. Give the speaker\'s name, '
                    "or null to remove it."
                )
        download = await self._episodes.anypod(feed_id, download_id, NO_SPEAKERS)
        raw = await self._episodes.raw(download)
        voices = await self._layer_db.episode_speakers(feed_id, download_id)
        if {voice.label for voice in raw.voices} - voices.printed.keys():
            raise OperationRefusedError(VOICES_PENDING)
        assert download.transcribed_at is not None
        heard = spoken_words(raw)
        numbers = label_numbers(heard)

        def numbers_shown(layers: Layers) -> dict[str, str]:
            present = {word.label for word in correct(heard, layers, raw.digest)}
            return {label: n for label, n in numbers.items() if label in present}

        result = await self._layer_db.name_speaker(
            feed_id,
            download_id,
            download.transcribed_at,
            numbers_shown,
            speaker,
            name,
            dry_run,
        )
        match result:
            case SpeakerNotShown(shown=shown):
                raise OperationRefusedError(
                    f"This episode has no speaker shown as {_words(speaker)}. "
                    f"Its speakers are {_and(shown)}."
                )
            case SpeakerNamed(speaker=shown, episodes=episodes, combined=combined):
                if not dry_run and episodes:
                    self._index.request_sync(feed_id)
                note = (
                    None
                    if combined is None
                    else f"{'Would combine' if dry_run else 'Combined'} with the "
                    f"speaker already named {combined.name}, who is in "
                    f"{_other_episodes(combined.other_episodes)}."
                )
                return SpeakerNameResult(speaker=shown, episodes=episodes, note=note)


def _remembered_places(
    change: FeedLayers,
    heard: Sequence[tuple[Download, Sequence[SpokenWord], str]],
    spelling: Spelling,
) -> SpellingFixResult:
    """Count where a spelling the podcast now remembers replaces words, episode by episode."""
    places: list[list[str]] = []
    for download, words, transcript in heard:
        # The owner's remembered spellings are the first pass, this one among them.
        owners = [
            s
            for s in change.after[download.feed_id, download.id].remembered
            if s.by_owner
        ]
        index = owners.index(spelling)
        out, replacements = apply_spellings(words, owners)
        # The episode's own fixes apply after its remembered spellings, so
        # each place is found again, by its time, in the text as it will read.
        reads = correct(words, change.after[download.feed_id, download.id], transcript)
        starts = [word.start for word in reads]
        found: list[str] = []
        for r in replacements:
            if r.spelling != index:
                continue
            first = bisect_left(starts, out[r.first].start)
            last = bisect_left(starts, out[r.first + r.count - 1].end)
            found.append(_context(reads, first, max(1, last - first)))
        if found:
            places.append(found)
    return SpellingFixResult(
        places=sum(map(len, places)),
        episodes=len(places),
        contexts=_contexts(places),
    )


class FixSpelling:
    """Replace a misspelling in one episode, or in every episode of a podcast.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _episodes: Finds and reads episodes.
        _layer_db: Reads and writes spellings.
        _index: The search index, brought up to date after a change.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        layer_db: LayerDatabase,
        paths: PathManager,
        index: TranscriptIndex,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._episodes = _Episodes(config_store, feed_db, download_db, paths)
        self._layer_db = layer_db
        self._index = index

    async def _fix_in_episode(
        self, feed_id: str, download_id: str, spelling: Spelling, dry_run: bool
    ) -> SpellingFixResult:
        """Match a spelling in one episode as it reads, and add it after the episode's fixes.

        Raises:
            OperationRefusedError: If the episode has no transcript of
                anypod's, or does not have the words.
            TranscriptChangedError: If the episode's transcript or layers
                changed between reading and writing them.
        """
        download = await self._episodes.anypod(feed_id, download_id, NOT_CORRECTABLE)
        raw = await self._episodes.raw(download)
        heard = spoken_words(raw)
        key = (feed_id, download_id)
        layers = (await self._layer_db.layers([key]))[key]
        words, replacements = await asyncio.to_thread(
            lambda: apply_spellings(correct(heard, layers, raw.digest), [spelling])
        )
        if not replacements:
            raise OperationRefusedError(
                f'"{spelling.wrong}" is not in this episode\'s transcript, so '
                "nothing changed."
            )
        if not dry_run:
            assert download.transcribed_at is not None
            await self._layer_db.add_episode_fix(
                feed_id, download_id, download.transcribed_at, layers.digest(), spelling
            )
            self._index.request_sync(feed_id)
        return SpellingFixResult(
            places=len(replacements),
            episodes=1,
            contexts=[
                _context(words, r.first, r.count) for r in replacements[:CONTEXTS]
            ],
        )

    async def _in_episode(
        self, feed_id: str, download_id: str, spelling: Spelling, dry_run: bool
    ) -> SpellingFixResult:
        """Fix a spelling in one episode, matching it again once if an edit lands first.

        The fix is matched before it is written; an edit of the episode
        committed between the two makes the write refuse, and the fix is
        matched again on the text that edit left.

        Raises:
            TranscriptChangedError: If the episode changed again before the
                second write.
        """
        try:
            return await self._fix_in_episode(feed_id, download_id, spelling, dry_run)
        except TranscriptChangedError:
            return await self._fix_in_episode(feed_id, download_id, spelling, dry_run)

    async def __call__(
        self,
        feed_id: str,
        download_id: str | None,
        wrong: str,
        right: str,
        dry_run: bool,
    ) -> SpellingFixResult:
        """Replace ``wrong`` with ``right``, as whole words, ignoring case.

        With ``download_id``, in that episode alone, after every fix it has;
        refused when the words are not in it. Without it, the podcast
        remembers the spelling, replacing one with the same wrong side, and
        every episode of it, new ones too, applies it first.

        Args:
            feed_id: The feed identifier.
            download_id: The episode; None for the whole podcast.
            wrong: The words as the transcript has them.
            right: What they should read.
            dry_run: Report what the change would do and change nothing.

        Returns:
            How many places and episodes change, with up to five places.

        Raises:
            InvalidArgumentsError: If ``wrong`` or ``right`` is empty.
            UnknownFeedError: If the feed does not exist.
            UnknownDownloadError: If the download does not exist.
            OperationRefusedError: If the episode has no transcript of
                anypod's or does not have the words, or, for the whole
                podcast, the feed does not remember spellings.
            DatabaseOperationError: If a database operation fails.
        """
        spelling = Spelling(_words(wrong), _words(right), by_owner=True)
        if not spelling.wrong:
            raise InvalidArgumentsError(
                "wrong is empty. Copy the misspelling from the transcript."
            )
        if not spelling.right:
            raise InvalidArgumentsError(
                "right is empty. Give the words that replace wrong."
            )
        if download_id is not None:
            return await self._in_episode(feed_id, download_id, spelling, dry_run)
        await require_known_feed(self._config_store, self._feed_db, feed_id)

        async def measure(change: FeedLayers) -> SpellingFixResult:
            heard = await self._episodes.heard(change.downloads)
            return await asyncio.to_thread(_remembered_places, change, heard, spelling)

        try:
            result = await self._layer_db.remember_spelling(
                feed_id, spelling, dry_run, measure
            )
        except FeedNotFoundError as e:
            # Removed since it was checked, which checking again refuses as
            # unknown, or configured and never set up.
            await require_known_feed(self._config_store, self._feed_db, feed_id)
            raise OperationRefusedError(NOT_REMEMBERING) from e
        if result is None:
            raise OperationRefusedError(NOT_REMEMBERING)
        if not dry_run:
            self._index.request_sync(feed_id)
        return result


def _changed(
    words: Sequence[SpokenWord], transcript: str, before: Layers, after: Layers
) -> bool:
    """Whether an episode's words read differently under two sets of layers."""
    return [w.text for w in correct(words, before, transcript)] != [
        w.text for w in correct(words, after, transcript)
    ]


class ListSpellings:
    """List the spellings a podcast remembers.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _layer_db: Reads spellings.
    """

    def __init__(
        self, config_store: ConfigStore, feed_db: FeedDatabase, layer_db: LayerDatabase
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._layer_db = layer_db

    async def __call__(self, feed_id: str, query: str | None) -> SpellingList:
        """Return the podcast's remembered spellings, newest first, 50 at most.

        Args:
            feed_id: The feed identifier.
            query: Only spellings either side of which contains this,
                ignoring case; None for every one.

        Returns:
            The spellings, how many match, and how many when not all are shown.

        Raises:
            UnknownFeedError: If the feed does not exist.
            DatabaseOperationError: If a database query fails.
        """
        await require_known_feed(self._config_store, self._feed_db, feed_id)
        rows, total = await self._layer_db.list_spellings(feed_id, query)
        return SpellingList(
            spellings=[
                SpellingView(
                    wrong=row.wrong,
                    right=row.right,
                    download_id=row.download_id,
                    created=row.created_at,
                )
                for row in rows
            ],
            total=total,
            truncated=f"{total} spellings match." if total > len(rows) else None,
        )


class RemoveSpelling:
    """Remove a spelling a podcast remembers, for good until it is set again.

    Attributes:
        _config_store: Source of every feed's configuration.
        _feed_db: Feed database.
        _episodes: Reads episodes.
        _layer_db: Writes spellings.
        _index: The search index, brought up to date after a change.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        layer_db: LayerDatabase,
        paths: PathManager,
        index: TranscriptIndex,
    ) -> None:
        self._config_store = config_store
        self._feed_db = feed_db
        self._episodes = _Episodes(config_store, feed_db, download_db, paths)
        self._layer_db = layer_db
        self._index = index

    async def __call__(self, feed_id: str, wrong: str) -> RemovedSpelling:
        """Stop applying a remembered spelling, so its words read as transcribed.

        The spelling is kept as removed: the editor does not remember it
        again, and ``fix_spelling`` without a ``download_id`` sets it again.

        Args:
            feed_id: The feed identifier.
            wrong: Its wrong side, ignoring case.

        Returns:
            The spelling, and the episodes whose transcript changed.

        Raises:
            UnknownFeedError: If the feed does not exist.
            OperationRefusedError: If the podcast remembers no such spelling.
            DatabaseOperationError: If a database operation fails.
        """
        await require_known_feed(self._config_store, self._feed_db, feed_id)

        async def measure(spelling: Spelling, change: FeedLayers) -> RemovedSpelling:
            heard = await self._episodes.heard(change.downloads)
            episodes = await asyncio.to_thread(
                lambda: sum(
                    _changed(
                        words,
                        transcript,
                        change.before[d.feed_id, d.id],
                        change.after[d.feed_id, d.id],
                    )
                    for d, words, transcript in heard
                )
            )
            return RemovedSpelling(
                wrong=spelling.wrong, right=spelling.right, episodes=episodes
            )

        removed = await self._layer_db.remove_spelling(feed_id, _words(wrong), measure)
        if removed is None:
            raise OperationRefusedError(
                f'This podcast remembers no spelling for "{_words(wrong)}".'
            )
        self._index.request_sync(feed_id)
        return removed
