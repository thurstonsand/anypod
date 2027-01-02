"""Database access for the layers over raw transcripts: speakers, voices, spellings and moves.

Speakers, voices, remembered spellings, fixes and moves all belong to one
feed: a speaker to the podcast it speaks on, and the rest to the episodes
and feeds they came from. ``TranscriptStore`` reads them to render each episode, the
transcription queue writes an episode's voices when it is transcribed, an
editor's whole edit of an episode is written at once by ``commit_edit``, and
the owner's corrections each write in one transaction of their own.
"""

from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import (
    delete,
    exists,
    func,
    select as select_columns,
    text,
    tuple_,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from ..exceptions import FeedNotFoundError, TranscriptChangedError
from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import (
    Download,
    DownloadStatus,
    EpisodeFix,
    Event,
    Feed,
    Layers,
    Move,
    PassageMove,
    RememberedSpelling,
    Speaker,
    Spelling,
    Voice,
    spelling_key,
)

NAMES_USED_LIMIT = 300
"""The most names ``EpisodeSpeakers.used`` holds."""

SPELLINGS_LISTED = 50
"""The most spellings ``list_spellings`` returns."""

type EpisodeKey = tuple[str, str]
"""An episode, as its feed ID and download ID."""


@dataclass(frozen=True, slots=True)
class EpisodeVoice:
    """A label of a newly transcribed episode with a voice print, and the speaker it matched.

    Attributes:
        label: The diarizer's label.
        voiceprint: Its print, as float32 values.
        speaker_id: The known speaker it matched; None to start a new speaker.
        similarity: How alike it was to that speaker; None for a new one.
    """

    label: str
    voiceprint: bytes
    speaker_id: int | None
    similarity: float | None


@dataclass(frozen=True, slots=True)
class EpisodeSpeakers:
    """Who an episode's voices are, as an edit of it starts from.

    Attributes:
        printed: For each label with a voice print, its speaker and that
            speaker's name, if any.
        printless: For each label without a print that was named, its
            speaker and that speaker's name.
        names: The name of every named speaker of the episode's podcast, by
            its ID.
        used: The names this episode's podcast has used before: its named
            speakers and the right sides of the spellings it remembers, most
            used first.
    """

    printed: dict[str, tuple[int, str | None]]
    printless: dict[str, tuple[int, str]]
    names: dict[int, str]
    used: list[str]


@dataclass(frozen=True, slots=True)
class ScopedSpelling:
    """A spelling, and where it applies.

    Attributes:
        feed_id: The feed.
        download_id: The one episode it applies to; None for every episode of
            the feed.
        wrong: The words it replaces.
        right: What they read as.
    """

    feed_id: str
    download_id: str | None
    wrong: str
    right: str


@dataclass(frozen=True, slots=True)
class SpellingRules:
    """What an edit of one podcast's episode may remember.

    Attributes:
        remembers: Whether the podcast remembers spellings at all, by its
            ``remember_spellings``.
        settled: The ``spelling_key`` of each wrong side of the spellings the owner
            set with ``fix_spelling`` or removed with ``remove_spelling``;
            the editor fixes them in its episode alone.
    """

    remembers: bool
    settled: frozenset[str]


@dataclass(frozen=True, slots=True)
class ReviewedSpelling:
    """A remembered spelling the editor reviewed.

    Attributes:
        id: Its row's identifier.
        spelling: The spelling, as the review read it.
        becomes: What the podcast remembers in its place: the spelling
            itself when it is kept, others when it is replaced, and none
            when it is removed.
        overruled: How many episodes overruled it at the review.
    """

    id: int
    spelling: Spelling
    becomes: tuple[Spelling, ...]
    overruled: int


@dataclass(frozen=True, slots=True)
class NewSpeaker:
    """Add a speaker with a name.

    Attributes:
        ref: A negative number the later changes of the same edit refer to it by.
        name: Its name.
    """

    ref: int
    name: str


@dataclass(frozen=True, slots=True)
class NameSpeaker:
    """Name a speaker that has no name.

    Attributes:
        speaker: The speaker.
        name: Its name.
    """

    speaker: int
    name: str


@dataclass(frozen=True, slots=True)
class MergeSpeaker:
    """Make every voice of an unnamed speaker another's, and delete the first.

    Attributes:
        speaker: The speaker whose voices move.
        into: The speaker they move to, or a ``NewSpeaker.ref``.
        name: The name ``into`` has.
    """

    speaker: int
    into: int
    name: str


@dataclass(frozen=True, slots=True)
class NameLabel:
    """Make a label without a voice print a speaker's, in its episode alone.

    Attributes:
        label: The label.
        speaker: The speaker, or a ``NewSpeaker.ref``.
        name: The name the speaker has.
    """

    label: str
    speaker: int
    name: str


type SpeakerChange = NewSpeaker | NameSpeaker | MergeSpeaker | NameLabel

type Recogniser = Callable[[list[tuple[int, bytes]]], Awaitable[Sequence[EpisodeVoice]]]
"""Match an episode's voices against its podcast's stored prints, each given with its speaker."""


@dataclass(frozen=True, slots=True)
class Combined:
    """The speaker a name joined another to.

    Attributes:
        name: Its name.
        other_episodes: The episodes with an anypod transcript it was in,
            other than the one the name was given in.
    """

    name: str
    other_episodes: int


@dataclass(frozen=True, slots=True)
class SpeakerNamed:
    """What naming a speaker shown in an episode changed, or would change.

    Attributes:
        speaker: What the episode shows for it now.
        episodes: The episodes with an anypod transcript whose text changed.
        combined: The speaker it was joined to, when the name was another's.
    """

    speaker: str
    episodes: int
    combined: Combined | None


@dataclass(frozen=True, slots=True)
class SpeakerNotShown:
    """No speaker of the episode is shown as the one asked for.

    Attributes:
        shown: Every speaker the episode shows, in the order they first speak.
    """

    shown: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FeedLayers:
    """The layers of a podcast's episodes before and after a change to them.

    Attributes:
        before: The layers before the change of each episode with an anypod
            transcript, by its key, newest first.
        after: Each one's layers after it.
    """

    before: dict[EpisodeKey, Layers]
    after: dict[EpisodeKey, Layers]


async def _take_write_lock(session: AsyncSession) -> None:
    """Take the database's write lock for the rest of the transaction.

    A transaction that reads before it writes cannot start writing once
    another writer has committed, so a correction takes the lock first and
    reads what it decides by under it.
    """
    await session.execute(text("UPDATE speaker SET id = id WHERE 0"))


async def _require_transcript(
    session: AsyncSession, feed_id: str, download_id: str, transcribed_at: datetime
) -> None:
    """Refuse a change made on a transcript the episode no longer has.

    Raises:
        TranscriptChangedError: If it was transcribed again or removed.
    """
    current = await session.scalar(
        select(col(Download.transcribed_at)).where(
            col(Download.feed_id) == feed_id, col(Download.id) == download_id
        )
    )
    if current != transcribed_at:
        raise TranscriptChangedError(
            "The episode's transcript changed while it was being edited.",
            feed_id=feed_id,
            download_id=download_id,
        )


async def _require_name(
    session: AsyncSession, speaker_id: int, name: str, feed_id: str, download_id: str
) -> None:
    """Refuse an edit whose speaker no longer has the name the edit knew it by.

    Raises:
        TranscriptChangedError: If it does not.
    """
    stored = await session.scalar(
        select(col(Speaker.name)).where(
            col(Speaker.id) == speaker_id, col(Speaker.feed_id) == feed_id
        )
    )
    if stored != name:
        raise TranscriptChangedError(
            "A speaker the edit names was removed or renamed while it was being "
            "edited.",
            feed_id=feed_id,
            download_id=download_id,
        )


async def _printed_speakers(
    session: AsyncSession, feed_id: str, download_id: str
) -> dict[str, int]:
    """The speaker of each of an episode's labels with a voice print, among its feed's."""
    return dict(
        (
            await session.execute(
                select(col(Voice.label), col(Voice.speaker_id))
                .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                .where(
                    col(Voice.feed_id) == feed_id,
                    col(Voice.download_id) == download_id,
                    col(Voice.voiceprint).is_not(None),
                    col(Speaker.feed_id) == feed_id,
                )
            )
        ).all()
    )


async def _may_remember(
    session: AsyncSession, feed_id: str, keys: Sequence[str]
) -> bool:
    """Whether a podcast remembers spellings and none of these the owner settled."""
    if not await session.scalar(
        select(col(Feed.remember_spellings)).where(col(Feed.id) == feed_id)
    ):
        return False
    settled = await session.scalar(
        select(func.count())
        .select_from(RememberedSpelling)
        .where(
            col(RememberedSpelling.feed_id) == feed_id,
            col(RememberedSpelling.wrong_key).in_(keys),
            col(RememberedSpelling.download_id).is_(None)
            | col(RememberedSpelling.removed_at).is_not(None),
        )
    )
    return not settled


async def _speaker_named(
    session: AsyncSession, feed_id: str, name: str
) -> Speaker | None:
    """Return the feed's speaker with a name, ignoring case, if any."""
    folded = name.casefold()
    return next(
        (
            speaker
            for speaker in (
                await session.execute(
                    select(Speaker).where(
                        col(Speaker.feed_id) == feed_id, col(Speaker.name).is_not(None)
                    )
                )
            ).scalars()
            if speaker.name is not None and speaker.name.casefold() == folded
        ),
        None,
    )


async def _require_free_name(
    session: AsyncSession, name: str, feed_id: str, download_id: str
) -> None:
    """Refuse an edit that gives a speaker a name another took since it opened.

    Raises:
        TranscriptChangedError: If a speaker of the feed has the name.
    """
    if await _speaker_named(session, feed_id, name) is not None:
        raise TranscriptChangedError(
            "A name the edit gives was given to another speaker while it was "
            "being edited.",
            feed_id=feed_id,
            download_id=download_id,
        )


async def _drop_speakers_without_voices(session: AsyncSession) -> None:
    """Delete every speaker no voice belongs to any more."""
    await session.execute(
        delete(Speaker).where(~exists().where(col(Voice.speaker_id) == Speaker.id))
    )


async def _write_fixes(
    session: AsyncSession, feed_id: str, download_id: str, fixes: Sequence[Spelling]
) -> None:
    """Store an episode's fixes in place of the ones it has."""
    await session.execute(
        delete(EpisodeFix).where(
            col(EpisodeFix.feed_id) == feed_id,
            col(EpisodeFix.download_id) == download_id,
        )
    )
    session.add_all(
        EpisodeFix(
            feed_id=feed_id,
            download_id=download_id,
            wrong=fix.wrong,
            right=fix.right,
            by_owner=fix.by_owner,
        )
        for fix in fixes
    )


async def _episodes_of(
    session: AsyncSession, speaker_id: int, excluding: str | None = None
) -> int:
    """Count the episodes with an anypod transcript that a speaker has a voice in."""
    where = [
        col(Voice.speaker_id) == speaker_id,
        col(Download.status) == DownloadStatus.DOWNLOADED,
        col(Download.transcribed_at).is_not(None),
    ]
    if excluding is not None:
        where.append(col(Voice.download_id) != excluding)
    count = await session.scalar(
        select(func.count(func.distinct(Voice.download_id)))
        .join(
            Download,
            (col(Download.feed_id) == col(Voice.feed_id))
            & (col(Download.id) == col(Voice.download_id)),
        )
        .where(*where)
    )
    return count or 0


async def _transcribed(session: AsyncSession, feed_id: str) -> list[EpisodeKey]:
    """Return the key of each of a feed's episodes with an anypod transcript, newest first."""
    rows = await session.execute(
        select(col(Download.feed_id), col(Download.id))
        .where(
            col(Download.feed_id) == feed_id,
            col(Download.status) == DownloadStatus.DOWNLOADED,
            col(Download.transcribed_at).is_not(None),
        )
        .order_by(col(Download.published).desc(), col(Download.id))
    )
    return [(feed, download_id) for feed, download_id in rows.all()]


async def _read_moves(
    session: AsyncSession, keys: Collection[EpisodeKey]
) -> dict[EpisodeKey, list[Move]]:
    """Read the moves of each episode that has any, in the order they were made."""
    moves: dict[EpisodeKey, list[Move]] = defaultdict(list)
    for feed_id, download_id, first, last, label, transcript in (
        await session.execute(
            select_columns(
                col(PassageMove.feed_id),
                col(PassageMove.download_id),
                col(PassageMove.first_word),
                col(PassageMove.last_word),
                col(PassageMove.label),
                col(PassageMove.transcript),
            )
            .where(
                tuple_(col(PassageMove.feed_id), col(PassageMove.download_id)).in_(keys)
            )
            .order_by(col(PassageMove.id))
        )
    ).all():
        moves[feed_id, download_id].append(
            Move(first=first, last=last, label=label, transcript=transcript)
        )
    return moves


async def read_layers(
    session: AsyncSession, keys: Collection[EpisodeKey]
) -> dict[EpisodeKey, Layers]:
    """Read the layers of each episode.

    A removed spelling applies nowhere. A feed with ``remember_spellings``
    off applies none of its remembered spellings, except each in the episode
    whose edit made it, as a fix of that episode's own.

    Args:
        session: An open session.
        keys: Each episode.

    Returns:
        Each episode's layers, by its key.
    """
    if not keys:
        return {}
    feeds = {feed_id for feed_id, _ in keys}
    remembers: dict[str, bool] = dict(
        (
            await session.execute(
                select(col(Feed.id), col(Feed.remember_spellings)).where(
                    col(Feed.id).in_(feeds)
                )
            )
        ).all()
    )
    remembered: dict[str, list[Spelling]] = defaultdict(list)
    fixes: dict[EpisodeKey, list[Spelling]] = defaultdict(list)
    names: dict[EpisodeKey, dict[str, str]] = defaultdict(dict)
    for feed_id, download_id, wrong, right, by_owner in (
        await session.execute(
            select_columns(
                col(EpisodeFix.feed_id),
                col(EpisodeFix.download_id),
                col(EpisodeFix.wrong),
                col(EpisodeFix.right),
                col(EpisodeFix.by_owner),
            )
            .where(
                tuple_(col(EpisodeFix.feed_id), col(EpisodeFix.download_id)).in_(keys)
            )
            .order_by(col(EpisodeFix.id))
        )
    ).all():
        fixes[feed_id, download_id].append(Spelling(wrong, right, by_owner=by_owner))
    for feed_id, download_id, wrong, right in (
        await session.execute(
            select_columns(
                col(RememberedSpelling.feed_id),
                col(RememberedSpelling.download_id),
                col(RememberedSpelling.wrong),
                col(RememberedSpelling.right),
            )
            .where(
                col(RememberedSpelling.feed_id).in_(feeds),
                col(RememberedSpelling.removed_at).is_(None),
            )
            .order_by(col(RememberedSpelling.id))
        )
    ).all():
        spelling = Spelling(wrong, right, by_owner=download_id is None)
        if remembers.get(feed_id):
            remembered[feed_id].append(spelling)
        elif download_id is not None:
            fixes[feed_id, download_id].append(spelling)
    moves = await _read_moves(session, keys)
    for feed_id, download_id, label, name in (
        await session.execute(
            select(
                col(Voice.feed_id),
                col(Voice.download_id),
                col(Voice.label),
                col(Speaker.name),
            )
            .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
            .where(
                tuple_(col(Voice.feed_id), col(Voice.download_id)).in_(keys),
                col(Speaker.name).is_not(None),
            )
        )
    ).all():
        assert name is not None
        names[feed_id, download_id][label] = name

    rules = {feed_id: tuple(spellings) for feed_id, spellings in remembered.items()}
    return {
        key: Layers(
            remembered=rules.get(key[0], ()),
            fixes=tuple(fixes.get(key, ())),
            moves=tuple(moves.get(key, ())),
            names=names.get(key, {}),
        )
        for key in keys
    }


async def replace_voices(
    session: AsyncSession,
    feed_id: str,
    download_id: str,
    recognise: Recogniser,
) -> None:
    """Recognise a newly transcribed episode's voices and store them in place of its last transcript's.

    The episode's earlier voices, fixes and moves are deleted first, since
    its labels and words are new, and speakers left with no voice go with them,
    names included; so its voices are recognised against the prints of its
    podcast's other episodes alone, and a redo cannot keep a voice its earlier
    transcript got wrong.

    Args:
        session: The open transaction, which the caller commits.
        feed_id: The episode's feed.
        download_id: The episode.
        recognise: Matches its voices against the prints stored now.
    """
    # Writing first takes the database's write lock, so no edit can merge or
    # delete a speaker between reading the prints and storing the matches.
    await session.execute(
        delete(Voice).where(
            col(Voice.feed_id) == feed_id, col(Voice.download_id) == download_id
        )
    )
    await _drop_speakers_without_voices(session)
    for table in (EpisodeFix, PassageMove):
        await session.execute(
            delete(table).where(
                col(table.feed_id) == feed_id, col(table.download_id) == download_id
            )
        )
    prints = [
        (speaker_id, voiceprint)
        for speaker_id, voiceprint in (
            await session.execute(
                select(col(Voice.speaker_id), col(Voice.voiceprint)).where(
                    col(Voice.feed_id) == feed_id, col(Voice.voiceprint).is_not(None)
                )
            )
        ).all()
        if voiceprint is not None
    ]
    voices = await recognise(prints)
    now = datetime.now(UTC)
    for voice in voices:
        speaker_id = voice.speaker_id
        if speaker_id is None:
            speaker = Speaker(feed_id=feed_id, created_at=now)
            session.add(speaker)
            await session.flush()
            assert speaker.id is not None
            speaker_id = speaker.id
        session.add(
            Voice(
                feed_id=feed_id,
                download_id=download_id,
                label=voice.label,
                speaker_id=speaker_id,
                voiceprint=voice.voiceprint,
                similarity=voice.similarity,
            )
        )
    await session.flush()


async def delete_feed_layers(session: AsyncSession, feed_id: str) -> None:
    """Delete a feed's speakers, voices, remembered spellings, fixes and moves.

    Args:
        session: The open transaction, which the caller commits.
        feed_id: The feed.
    """
    for table in (Voice, RememberedSpelling, EpisodeFix, PassageMove, Speaker):
        await session.execute(delete(table).where(col(table.feed_id) == feed_id))


async def _name_printed(
    session: AsyncSession,
    download_id: str,
    speaker: Speaker,
    name: str | None,
    number: str,
) -> SpeakerNamed:
    """Name a speaker with a voice print in the episode, in every episode it is in."""
    assert speaker.id is not None
    if name is None:
        if speaker.name is None:
            return SpeakerNamed(number, 0, None)
        episodes = await _episodes_of(session, speaker.id)
        speaker.name = None
        # A voice without a print only carries a name, so it goes with it.
        await session.execute(
            delete(Voice).where(
                col(Voice.speaker_id) == speaker.id, col(Voice.voiceprint).is_(None)
            )
        )
        return SpeakerNamed(number, episodes, None)
    owner = await _speaker_named(session, speaker.feed_id, name)
    if owner is None or owner.id == speaker.id:
        if speaker.name == name:
            return SpeakerNamed(name, 0, None)
        speaker.name = name
        return SpeakerNamed(name, await _episodes_of(session, speaker.id), None)
    assert owner.id is not None and owner.name is not None
    episodes = await _episodes_of(session, speaker.id)
    combined = Combined(owner.name, await _episodes_of(session, owner.id, download_id))
    await session.execute(
        update(Voice)
        .where(col(Voice.speaker_id) == speaker.id)
        .values(speaker_id=owner.id)
    )
    await session.delete(speaker)
    return SpeakerNamed(owner.name, episodes, combined)


async def _name_in_episode(
    session: AsyncSession,
    feed_id: str,
    download_id: str,
    labels: Mapping[str, Voice | None],
    name: str | None,
    number: str,
) -> SpeakerNamed:
    """Name labels without a voice print, in their episode alone."""
    if name is None:
        named = [voice for voice in labels.values() if voice is not None]
        for voice in named:
            await session.delete(voice)
        await session.flush()
        await _drop_speakers_without_voices(session)
        return SpeakerNamed(number, 1 if named else 0, None)
    owner = await _speaker_named(session, feed_id, name)
    existed = owner is not None
    if owner is None:
        owner = Speaker(feed_id=feed_id, name=name, created_at=datetime.now(UTC))
        session.add(owner)
        await session.flush()
    assert owner.id is not None and owner.name is not None
    moved = [
        label
        for label, voice in labels.items()
        if voice is None or voice.speaker_id != owner.id
    ]
    combined = (
        Combined(owner.name, await _episodes_of(session, owner.id, download_id))
        if existed and moved
        else None
    )
    for label in moved:
        voice = labels[label]
        if voice is None:
            session.add(
                Voice(
                    feed_id=feed_id,
                    download_id=download_id,
                    label=label,
                    speaker_id=owner.id,
                )
            )
        else:
            voice.speaker_id = owner.id
    await session.flush()
    await _drop_speakers_without_voices(session)
    return SpeakerNamed(owner.name, 1 if moved else 0, combined)


class LayerDatabase:
    """Read and write speakers, voices and spellings.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("record voices")
    async def record_voices(
        self, feed_id: str, download_id: str, recognise: Recogniser
    ) -> None:
        """Recognise and store an episode's voices; see ``replace_voices``.

        Raises:
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await replace_voices(session, feed_id, download_id, recognise)
            await session.commit()

    @handle_db_errors("list episodes without voices")
    async def transcribed_without_voices(self) -> list[Download]:
        """Return the transcribed episodes that have no voice stored, first transcribed first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            rows = await session.execute(
                select(Download)
                .where(
                    col(Download.transcribed_at).is_not(None),
                    ~exists().where(
                        col(Voice.feed_id) == Download.feed_id,
                        col(Voice.download_id) == Download.id,
                    ),
                )
                .order_by(col(Download.transcribed_at), col(Download.id))
            )
            return list(rows.scalars().all())

    @handle_db_errors("read transcript layers")
    async def layers(self, keys: Collection[EpisodeKey]) -> dict[EpisodeKey, Layers]:
        """Read the layers of each episode; see ``read_layers``.

        One podcast is read at a time, so that reading every podcast's leaves
        the event loop free in between.

        Args:
            keys: Each episode, as its feed ID and download ID.

        Returns:
            Each episode's layers, by its key.
        """
        by_feed: dict[str, list[EpisodeKey]] = defaultdict(list)
        for key in keys:
            by_feed[key[0]].append(key)
        async with self._db.session() as session:
            return {
                key: layers
                for feed_keys in by_feed.values()
                for key, layers in (await read_layers(session, feed_keys)).items()
            }

    @handle_db_errors("read the moves of transcripts")
    async def moves(
        self, keys: Collection[EpisodeKey]
    ) -> dict[EpisodeKey, tuple[Move, ...]]:
        """Read the passages given to another label in each episode.

        Args:
            keys: Each episode, as its feed ID and download ID.

        Returns:
            Each episode's moves in the order they were made, by its key; an
            episode without any is left out.
        """
        async with self._db.session() as session:
            return {
                key: tuple(moves)
                for key, moves in (await _read_moves(session, keys)).items()
            }

    @handle_db_errors("find spellings by their words")
    async def spellings_with(self, words: Collection[str]) -> list[ScopedSpelling]:
        """Find every spelling that applies and has one of these words on either side.

        Args:
            words: The start of a word each, as ``words_of`` splits them.

        Returns:
            The spellings, in no order. One of a podcast that remembers no
            spellings applies only in the episode whose edit made it.
        """
        if not words:
            return []
        match = {"match": " OR ".join(f'"{word}"*' for word in sorted(set(words)))}
        found: list[ScopedSpelling] = []
        async with self._db.session() as session:
            for feed_id, download_id, remembers, wrong, right in (
                await session.execute(
                    text(
                        "SELECT s.feed_id, s.download_id, "
                        "feed.remember_spellings, s.wrong, s.right "
                        "FROM remembered_spelling_words AS w "
                        "JOIN remembered_spelling AS s ON s.id = w.rowid "
                        "JOIN feed ON feed.id = s.feed_id "
                        "WHERE remembered_spelling_words MATCH :match "
                        "AND s.removed_at IS NULL"
                    ),
                    match,
                )
            ).all():
                if remembers:
                    found.append(ScopedSpelling(feed_id, None, wrong, right))
                elif download_id is not None:
                    found.append(ScopedSpelling(feed_id, download_id, wrong, right))
            found += [
                ScopedSpelling(*row)
                for row in (
                    await session.execute(
                        text(
                            "SELECT s.feed_id, s.download_id, s.wrong, s.right "
                            "FROM episode_fix_words AS w "
                            "JOIN episode_fix AS s ON s.id = w.rowid "
                            "WHERE episode_fix_words MATCH :match"
                        ),
                        match,
                    )
                ).all()
            ]
        return found

    @handle_db_errors("read the names of episodes' voices")
    async def voice_names(
        self, feed_id: str | None
    ) -> dict[EpisodeKey, dict[str, str]]:
        """Read the name of each voice that has one.

        Args:
            feed_id: Only this feed's episodes; None for every feed's.

        Returns:
            Each label's name, by the episode's key.
        """
        query = (
            select(
                col(Voice.feed_id),
                col(Voice.download_id),
                col(Voice.label),
                col(Speaker.name),
            )
            .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
            .where(col(Speaker.name).is_not(None))
        )
        if feed_id is not None:
            query = query.where(col(Voice.feed_id) == feed_id)
        names: dict[EpisodeKey, dict[str, str]] = defaultdict(dict)
        async with self._db.session() as session:
            for feed, download_id, label, name in (await session.execute(query)).all():
                assert name is not None
                names[feed, download_id][label] = name
        return dict(names)

    @handle_db_errors("read an episode's speakers")
    async def episode_speakers(self, feed_id: str, download_id: str) -> EpisodeSpeakers:
        """Read who an episode's voices are, for an edit of it.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.

        Returns:
            The speakers of its labels, every named speaker of its podcast,
            and the names its podcast has used.
        """
        async with self._db.session() as session:
            printed: dict[str, tuple[int, str | None]] = {}
            printless: dict[str, tuple[int, str]] = {}
            for voice, speaker in (
                await session.execute(
                    select(Voice, Speaker)
                    .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                    .where(
                        col(Voice.feed_id) == feed_id,
                        col(Voice.download_id) == download_id,
                    )
                )
            ).all():
                if voice.voiceprint is not None:
                    printed[voice.label] = (voice.speaker_id, speaker.name)
                elif speaker.name is not None:
                    printless[voice.label] = (voice.speaker_id, speaker.name)
            names: dict[int, str] = {}
            for speaker in (
                await session.execute(
                    select(Speaker).where(
                        col(Speaker.feed_id) == feed_id, col(Speaker.name).is_not(None)
                    )
                )
            ).scalars():
                assert speaker.name is not None and speaker.id is not None
                names[speaker.id] = speaker.name
            remembers = await session.scalar(
                select(col(Feed.remember_spellings)).where(col(Feed.id) == feed_id)
            )
            uses: dict[str, tuple[str, int]] = {}
            speaker_uses = await session.execute(
                select(col(Speaker.name), func.count(func.distinct(Voice.download_id)))
                .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                .where(col(Voice.feed_id) == feed_id, col(Speaker.name).is_not(None))
                .group_by(col(Speaker.id))
            )
            spelling_uses = await session.execute(
                select(col(RememberedSpelling.right), func.count())
                .where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.removed_at).is_(None),
                )
                .group_by(col(RememberedSpelling.right))
            )
            counted: list[tuple[str | None, int]] = [
                (name, count) for name, count in speaker_uses.all()
            ]
            if remembers:
                counted += [(name, count) for name, count in spelling_uses.all()]
            for name, count in counted:
                assert name is not None
                shown, total = uses.get(name.casefold(), (name, 0))
                uses[name.casefold()] = (shown, total + count)
        used = sorted(uses.values(), key=lambda use: (-use[1], use[0].casefold()))
        return EpisodeSpeakers(
            printed=printed,
            printless=printless,
            names=names,
            used=[name for name, _ in used[:NAMES_USED_LIMIT]],
        )

    @handle_db_errors("read a podcast's spelling rules")
    async def spelling_rules(self, feed_id: str) -> SpellingRules:
        """Read what an edit of one of a podcast's episodes may remember.

        Args:
            feed_id: The podcast's feed.

        Returns:
            Whether it remembers spellings, and the wrong sides the owner settled.
        """
        async with self._db.session() as session:
            remembers = await session.scalar(
                select(col(Feed.remember_spellings)).where(col(Feed.id) == feed_id)
            )
            settled = await session.execute(
                select(col(RememberedSpelling.wrong_key)).where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.download_id).is_(None)
                    | col(RememberedSpelling.removed_at).is_not(None),
                )
            )
            return SpellingRules(
                remembers=bool(remembers),
                settled=frozenset(settled.scalars()),
            )

    @handle_db_errors("commit a transcript edit")
    async def commit_edit(
        self,
        feed_id: str,
        download_id: str,
        transcribed_at: datetime,
        opened: str,
        speakers: Mapping[str, int],
        fixes: Sequence[Spelling],
        remembered: Sequence[Spelling],
        contradicted: Collection[str],
        moves: Sequence[Move],
        changes: Sequence[SpeakerChange],
        event: Event,
    ) -> None:
        """Write one whole edit of an episode, in one transaction.

        The edit's fixes take the place of the episode's, remembered
        spellings are added to its podcast's, and its moves come after the
        episode's own.
        Speaker changes are made in order. The
        episode is marked edited, its chapters are queued to be written from
        the edited transcript, and ``event`` is recorded, in the same
        transaction.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.
            transcribed_at: When the transcript the edit was made on was
                published; the edit is refused if the episode no longer has it.
            opened: The digest of the episode's layers when the edit opened;
                the edit is refused if they changed since.
            speakers: The speaker of each label with a voice print when the
                edit opened; an edit that changes speakers is refused unless
                each label still has the same one, of this feed.
            fixes: Every fix of the episode, the ones it had included.
            remembered: Spellings its podcast now remembers too.
            contradicted: The ``spelling_key`` of the wrong side of each
                remembered spelling the edit contradicted, to be reviewed
                unless it was before.
            moves: The passages it gave to another label, in order.
            changes: The speakers named, added and joined.
            event: The event that records the edit.

        Raises:
            TranscriptChangedError: If the episode was transcribed again or
                removed since the edit was opened; or a correction changed
                its spellings or names meanwhile; or a speaker the edit joins
                a label to no longer has the name the edit knew it by, as
                when another episode's redo deleted it and a new speaker
                took its ID, or a name the edit gives was given to another
                speaker of the podcast meanwhile; or, for an edit that
                changes speakers, a label with a print has another speaker
                than when it opened, as when a correction combined the
                label's speaker into another. Nothing is written.
            DatabaseOperationError: If the write fails.
        """
        now = datetime.now(UTC)
        key = (feed_id, download_id)
        async with self._db.session() as session:
            # Writing first takes the database's write lock, so the episode
            # cannot change between the checks below and the commit.
            await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id, col(Download.id) == download_id
                )
                .values(edited_at=now, chapters_queued_at=now)
            )
            await _require_transcript(session, feed_id, download_id, transcribed_at)
            if (await read_layers(session, [key]))[key].digest() != opened:
                raise TranscriptChangedError(
                    "The episode's transcript was corrected while it was being edited.",
                    feed_id=feed_id,
                    download_id=download_id,
                )
            if remembered and not await _may_remember(
                session, feed_id, [spelling_key(s.wrong) for s in remembered]
            ):
                raise TranscriptChangedError(
                    "The podcast's spellings were corrected while it was being edited.",
                    feed_id=feed_id,
                    download_id=download_id,
                )
            await _write_fixes(session, feed_id, download_id, fixes)
            session.add_all(
                RememberedSpelling(
                    feed_id=feed_id,
                    wrong=s.wrong,
                    wrong_key=spelling_key(s.wrong),
                    right=s.right,
                    download_id=download_id,
                    created_at=now,
                )
                for s in remembered
            )
            await session.execute(
                update(RememberedSpelling)
                .where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.wrong_key).in_(contradicted),
                    col(RememberedSpelling.download_id).is_not(None),
                    col(RememberedSpelling.overruled_at_review).is_(None),
                )
                .values(review_queued_at=now)
            )
            session.add_all(
                PassageMove(
                    feed_id=feed_id,
                    download_id=download_id,
                    first_word=move.first,
                    last_word=move.last,
                    label=move.label,
                    transcript=move.transcript,
                )
                for move in moves
            )
            if changes and await _printed_speakers(
                session, feed_id, download_id
            ) != dict(speakers):
                raise TranscriptChangedError(
                    "A speaker of the episode was changed while it was being edited.",
                    feed_id=feed_id,
                    download_id=download_id,
                )
            refs: dict[int, int] = {}
            for change in changes:
                match change:
                    case NewSpeaker(ref=ref, name=name):
                        await _require_free_name(session, name, feed_id, download_id)
                        speaker = Speaker(feed_id=feed_id, name=name, created_at=now)
                        session.add(speaker)
                        await session.flush()
                        assert speaker.id is not None
                        refs[ref] = speaker.id
                    case NameSpeaker(speaker=speaker_id, name=name):
                        await _require_free_name(session, name, feed_id, download_id)
                        await session.execute(
                            update(Speaker)
                            .where(col(Speaker.id) == speaker_id)
                            .values(name=name)
                        )
                    case MergeSpeaker(speaker=speaker_id, into=into, name=name):
                        into = refs.get(into, into)
                        await _require_name(session, into, name, feed_id, download_id)
                        await session.execute(
                            update(Voice)
                            .where(col(Voice.speaker_id) == speaker_id)
                            .values(speaker_id=into)
                        )
                    case NameLabel(label=label, speaker=speaker_id, name=name):
                        speaker_id = refs.get(speaker_id, speaker_id)
                        await _require_name(
                            session, speaker_id, name, feed_id, download_id
                        )
                        session.add(
                            Voice(
                                feed_id=feed_id,
                                download_id=download_id,
                                label=label,
                                speaker_id=speaker_id,
                            )
                        )
                await session.flush()
            await _drop_speakers_without_voices(session)
            session.add(event)
            await session.commit()

    @handle_db_errors("name a speaker")
    async def name_speaker(
        self,
        feed_id: str,
        download_id: str,
        transcribed_at: datetime,
        numbers: Callable[[Layers], Mapping[str, str]],
        speaker: str,
        name: str | None,
        dry_run: bool,
    ) -> SpeakerNamed | SpeakerNotShown:
        """Name, rename or unname a speaker shown in one episode, in one transaction.

        The speaker is found among those the episode shows, by its name or
        number, ignoring case. When it has a voice print in the episode, its
        name changes in every episode it is in; when the name is another
        speaker's of the podcast, every voice of it joins that speaker. When
        it has none, being under 5 % of the words, only this episode's labels
        shown as it change.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.
            transcribed_at: When the transcript the numbers are read from was
                published.
            numbers: ``Speaker N`` by label, for each numbered label the
                episode shows under the given layers; called with its layers
                as they are under the write lock, so a label a move left
                without words is not found.
            speaker: The speaker as the episode shows it.
            name: Its new name; None removes the name.
            dry_run: Roll the change back instead of committing it.

        Returns:
            What changed, or the episode's speakers when none is shown as asked.

        Raises:
            TranscriptChangedError: If the episode was transcribed again or
                removed since ``numbers`` were read.
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await _take_write_lock(session)
            await _require_transcript(session, feed_id, download_id, transcribed_at)
            key = (feed_id, download_id)
            shown_numbers = numbers((await read_layers(session, [key]))[key])
            voices = {
                voice.label: (voice, speaker_row)
                for voice, speaker_row in (
                    await session.execute(
                        select(Voice, Speaker)
                        .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                        .where(
                            col(Voice.feed_id) == feed_id,
                            col(Voice.download_id) == download_id,
                        )
                    )
                ).all()
            }
            shown: dict[str, str] = {}
            for label, number in shown_numbers.items():
                found = voices.get(label)
                shown[label] = found[1].name if found and found[1].name else number
            asked = " ".join(speaker.split()).casefold()
            labels = [label for label, s in shown.items() if s.casefold() == asked]
            if not labels:
                return SpeakerNotShown(tuple(dict.fromkeys(shown.values())))
            number = shown_numbers[labels[0]]
            printed = [
                voices[label][1]
                for label in labels
                if label in voices and voices[label][0].voiceprint is not None
            ]
            if printed:
                result = await _name_printed(
                    session, download_id, printed[0], name, number
                )
            else:
                result = await _name_in_episode(
                    session,
                    feed_id,
                    download_id,
                    {label: voices.get(label, (None, None))[0] for label in labels},
                    name,
                    number,
                )
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
            return result

    @handle_db_errors("fix a spelling in an episode")
    async def set_episode_fixes(
        self,
        feed_id: str,
        download_id: str,
        transcribed_at: datetime,
        read: str,
        fixes: Sequence[Spelling],
    ) -> None:
        """Store an episode's fixes, with one of the owner's among them, in place of the ones it has.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.
            transcribed_at: When the transcript the fix was made on was published.
            read: The digest of the episode's layers the fix was matched on.
            fixes: Every fix of the episode.

        Raises:
            TranscriptChangedError: If the episode was transcribed again or
                removed since, or its layers changed.
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await _take_write_lock(session)
            await _require_transcript(session, feed_id, download_id, transcribed_at)
            key = (feed_id, download_id)
            if (await read_layers(session, [key]))[key].digest() != read:
                raise TranscriptChangedError(
                    "The episode's transcript changed while it was being corrected.",
                    feed_id=feed_id,
                    download_id=download_id,
                )
            await _write_fixes(session, feed_id, download_id, fixes)
            await session.commit()

    @handle_db_errors("remember a spelling")
    async def remember_spelling[T](
        self,
        feed_id: str,
        spelling: Spelling,
        dry_run: bool,
        measure: Callable[[FeedLayers], Awaitable[T]],
    ) -> T | None:
        """Make a podcast remember the owner's spelling, in one transaction.

        It replaces a spelling the podcast remembers or removed with the same
        ``spelling_key``, and wins over the editor's in every episode. The feed is
        read after the write lock is taken, so a feed removed or set to
        remember nothing meanwhile is never written to.

        Args:
            feed_id: The podcast's feed.
            spelling: The spelling.
            dry_run: Roll the change back instead of committing it.
            measure: What the change does, from its episodes' layers before
                and after it; it runs before the commit, so a change it
                cannot measure is not made.

        Returns:
            What ``measure`` returned; None when the podcast does not
            remember spellings, and nothing is written.

        Raises:
            FeedNotFoundError: If the feed was removed.
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await _take_write_lock(session)
            remembers = await session.scalar(
                select(col(Feed.remember_spellings)).where(col(Feed.id) == feed_id)
            )
            if remembers is None:
                raise FeedNotFoundError("Feed not found.", feed_id=feed_id)
            if not remembers:
                return None
            keys = await _transcribed(session, feed_id)
            before = await read_layers(session, keys)
            row = await session.scalar(
                select(RememberedSpelling).where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.wrong_key) == spelling_key(spelling.wrong),
                )
            )
            if row is None:
                row = RememberedSpelling(
                    feed_id=feed_id,
                    wrong=spelling.wrong,
                    wrong_key=spelling_key(spelling.wrong),
                    right=spelling.right,
                    download_id=None,
                    created_at=datetime.now(UTC),
                )
                session.add(row)
            else:
                row.wrong = spelling.wrong
                row.right = spelling.right
                row.download_id = None
                row.created_at = datetime.now(UTC)
                row.removed_at = None
                row.review_queued_at = None
                row.overruled_at_review = None
            await session.flush()
            measured = await measure(
                FeedLayers(before, await read_layers(session, keys))
            )
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
            return measured

    @handle_db_errors("list remembered spellings")
    async def list_spellings(
        self, feed_id: str, query: str | None
    ) -> tuple[list[RememberedSpelling], int]:
        """List the spellings a podcast remembers, newest first, ``SPELLINGS_LISTED`` at most.

        Args:
            feed_id: The podcast's feed.
            query: Only spellings either side of which contains this, ignoring
                case; None for every one.

        Returns:
            The spellings, and how many match.
        """
        where = [
            col(RememberedSpelling.feed_id) == feed_id,
            col(RememberedSpelling.removed_at).is_(None),
        ]
        if query:
            where.append(
                col(RememberedSpelling.wrong).icontains(query, autoescape=True)
                | col(RememberedSpelling.right).icontains(query, autoescape=True)
            )
        async with self._db.session() as session:
            page = await session.execute(
                select(RememberedSpelling)
                .where(*where)
                .order_by(
                    col(RememberedSpelling.created_at).desc(),
                    col(RememberedSpelling.id).desc(),
                )
                .limit(SPELLINGS_LISTED)
            )
            total = await session.scalar(select(func.count()).where(*where))
            return list(page.scalars().all()), total or 0

    @handle_db_errors("remove a remembered spelling")
    async def remove_spelling[T](
        self,
        feed_id: str,
        wrong: str,
        measure: Callable[[Spelling, FeedLayers], Awaitable[T]],
    ) -> T | None:
        """Mark a spelling a podcast remembers removed, in one transaction.

        Args:
            feed_id: The podcast's feed.
            wrong: Its wrong side, compared by ``spelling_key``.
            measure: What the removal does, from the spelling and its
                episodes' layers before and after; it runs before the commit,
                so a removal it cannot measure is not made.

        Returns:
            What ``measure`` returned; None when the podcast remembers no
            spelling with that wrong side.

        Raises:
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await _take_write_lock(session)
            row = await session.scalar(
                select(RememberedSpelling).where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.wrong_key) == spelling_key(wrong),
                    col(RememberedSpelling.removed_at).is_(None),
                )
            )
            if row is None:
                return None
            keys = await _transcribed(session, feed_id)
            before = await read_layers(session, keys)
            row.removed_at = datetime.now(UTC)
            await session.flush()
            measured = await measure(
                Spelling(row.wrong, row.right, by_owner=row.download_id is None),
                FeedLayers(before, await read_layers(session, keys)),
            )
            await session.commit()
            return measured

    @handle_db_errors("read a podcast's spellings")
    async def feed_spellings(
        self, feed_id: str
    ) -> tuple[list[RememberedSpelling], list[tuple[str, Spelling]]]:
        """Read every spelling a podcast remembers and every fix of its episodes' own.

        Args:
            feed_id: The podcast's feed.

        Returns:
            The live remembered spellings, and each fix with its episode's
            download ID. Both are empty when the podcast remembers none.
        """
        async with self._db.session() as session:
            remembered = await session.execute(
                select(RememberedSpelling)
                .join(Feed, col(Feed.id) == col(RememberedSpelling.feed_id))
                .where(
                    col(RememberedSpelling.feed_id) == feed_id,
                    col(RememberedSpelling.removed_at).is_(None),
                    col(Feed.remember_spellings),
                )
                .order_by(col(RememberedSpelling.id))
            )
            rows = list(remembered.scalars())
            if not rows:
                return [], []
            fixes = await session.execute(
                select_columns(
                    col(EpisodeFix.download_id),
                    col(EpisodeFix.wrong),
                    col(EpisodeFix.right),
                    col(EpisodeFix.by_owner),
                )
                .where(col(EpisodeFix.feed_id) == feed_id)
                .order_by(col(EpisodeFix.id))
            )
            return rows, [
                (download_id, Spelling(wrong, right, by_owner=by_owner))
                for download_id, wrong, right, by_owner in fixes.all()
            ]

    @handle_db_errors("list a podcast's speaker names")
    async def speaker_names(self, feed_id: str, limit: int) -> list[str]:
        """List the names of a podcast's speakers, the one in the most episodes first.

        Args:
            feed_id: The podcast's feed.
            limit: The most names.

        Returns:
            The names.
        """
        async with self._db.session() as session:
            names = await session.execute(
                select(col(Speaker.name))
                .join(Voice, col(Voice.speaker_id) == col(Speaker.id))
                .where(col(Speaker.feed_id) == feed_id, col(Speaker.name).is_not(None))
                .group_by(col(Speaker.id))
                .order_by(
                    func.count(func.distinct(Voice.download_id)).desc(), col(Speaker.id)
                )
                .limit(limit)
            )
            return [name for name in names.scalars() if name is not None]

    @handle_db_errors("write a review of spellings")
    async def write_review(
        self, feed_id: str, reviewed: Sequence[ReviewedSpelling], event: Event
    ) -> bool:
        """Write what the editor's review made of some remembered spellings, in one transaction.

        One replaced by others is marked removed like one removed, unless
        one of them has its wrong side, which takes its row. The others are
        the same episode's, and count as reviewed with it.

        Args:
            feed_id: The podcast's feed.
            reviewed: Each spelling reviewed, and what it becomes.
            event: The event that records the review.

        Returns:
            Whether it was written; False when one of the spellings was
            changed, set by the owner or removed meanwhile, and nothing is.

        Raises:
            DatabaseOperationError: If the write fails.
        """
        now = datetime.now(UTC)
        async with self._db.session() as session:
            await _take_write_lock(session)
            added: list[RememberedSpelling] = []
            for review in reviewed:
                row = await session.get(RememberedSpelling, review.id)
                if (
                    row is None
                    or row.feed_id != feed_id
                    or row.download_id is None
                    or row.removed_at is not None
                    or (row.wrong, row.right)
                    != (review.spelling.wrong, review.spelling.right)
                ):
                    return False
                row.review_queued_at = None
                row.overruled_at_review = review.overruled
                row.removed_at = now
                for spelling in review.becomes:
                    if spelling_key(spelling.wrong) == row.wrong_key:
                        row.wrong, row.right = spelling.wrong, spelling.right
                        row.removed_at = None
                        continue
                    added.append(
                        RememberedSpelling(
                            feed_id=feed_id,
                            wrong=spelling.wrong,
                            wrong_key=spelling_key(spelling.wrong),
                            right=spelling.right,
                            download_id=row.download_id,
                            created_at=now,
                            overruled_at_review=review.overruled,
                        )
                    )
            await session.flush()
            session.add_all(added)
            session.add(event)
            await session.commit()
            return True
