"""Database access for the layers over raw transcripts: speakers, voices and spellings.

Speakers belong to the server; voices, remembered spellings and fixes belong
to the episodes and feeds they came from. ``TranscriptStore`` reads them to
render each episode, the transcription queue writes an episode's voices when
it is transcribed, and an editor's whole edit of an episode is written at
once by ``commit_edit``.
"""

from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import delete, exists, func, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from ..exceptions import TranscriptChangedError
from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import (
    Download,
    EpisodeFix,
    Event,
    Layers,
    RememberedSpelling,
    Speaker,
    Spelling,
    Voice,
)

NAMES_USED_LIMIT = 300
"""The most names ``EpisodeSpeakers.used`` holds."""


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
        names: The name of every named speaker on the server, by its ID.
        used: The names this episode's podcast has used before: its named
            speakers and the right sides of its remembered spellings, most
            used first.
    """

    printed: dict[str, tuple[int, str | None]]
    names: dict[int, str]
    used: list[str]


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
"""Match an episode's voices against every stored print, given with its speaker."""


async def _require_name(
    session: AsyncSession, speaker_id: int, name: str, feed_id: str, download_id: str
) -> None:
    """Refuse an edit whose speaker no longer has the name the edit knew it by.

    Raises:
        TranscriptChangedError: If it does not.
    """
    stored = await session.scalar(
        select(col(Speaker.name)).where(col(Speaker.id) == speaker_id)
    )
    if stored != name:
        raise TranscriptChangedError(
            "A speaker the edit names was removed while it was being edited.",
            feed_id=feed_id,
            download_id=download_id,
        )


async def _drop_speakers_without_voices(session: AsyncSession) -> None:
    """Delete every speaker no voice belongs to any more."""
    await session.execute(
        delete(Speaker).where(~exists().where(col(Voice.speaker_id) == Speaker.id))
    )


async def _release_remembered(
    session: AsyncSession, feed_id: str, download_id: str
) -> None:
    """Make the spellings an episode's edit remembered apply to it first, outside its fixes."""
    await session.execute(
        update(RememberedSpelling)
        .where(
            col(RememberedSpelling.feed_id) == feed_id,
            col(RememberedSpelling.download_id) == download_id,
        )
        .values(batch=None)
    )


async def replace_voices(
    session: AsyncSession,
    feed_id: str,
    download_id: str,
    recognise: Recogniser,
) -> None:
    """Recognise a newly transcribed episode's voices and store them in place of its last transcript's.

    The episode's earlier voices and fixes are deleted first, since its
    labels and words are new, and speakers left with no voice go with them,
    names included; so its voices are recognised against other episodes'
    prints alone, and a redo cannot keep a voice its earlier transcript got
    wrong. The spellings it remembered apply to it first, like any other
    episode's.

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
    await session.execute(
        delete(EpisodeFix).where(
            col(EpisodeFix.feed_id) == feed_id,
            col(EpisodeFix.download_id) == download_id,
        )
    )
    await _release_remembered(session, feed_id, download_id)
    prints = [
        (speaker_id, voiceprint)
        for speaker_id, voiceprint in (
            await session.execute(
                select(col(Voice.speaker_id), col(Voice.voiceprint)).where(
                    col(Voice.voiceprint).is_not(None)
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
            speaker = Speaker(created_at=now)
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
    """Delete a feed's voices, remembered spellings and fixes, and speakers left without a voice.

    Args:
        session: The open transaction, which the caller commits.
        feed_id: The feed.
    """
    for table in (Voice, RememberedSpelling, EpisodeFix):
        await session.execute(delete(table).where(col(table.feed_id) == feed_id))
    await _drop_speakers_without_voices(session)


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
    async def layers(
        self, keys: Collection[tuple[str, str]]
    ) -> dict[tuple[str, str], Layers]:
        """Read the layers of each episode.

        Args:
            keys: Each episode, as its feed ID and download ID.

        Returns:
            Each episode's layers, by its key.
        """
        if not keys:
            return {}
        feeds = {feed_id for feed_id, _ in keys}
        remembered: dict[str, list[RememberedSpelling]] = defaultdict(list)
        fixes: dict[tuple[str, str], dict[int, list[Spelling]]] = defaultdict(
            lambda: defaultdict(list)
        )
        names: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        async with self._db.session() as session:
            for spelling in (
                await session.execute(
                    select(RememberedSpelling)
                    .where(col(RememberedSpelling.feed_id).in_(feeds))
                    .order_by(col(RememberedSpelling.id))
                )
            ).scalars():
                remembered[spelling.feed_id].append(spelling)
            for fix in (
                await session.execute(
                    select(EpisodeFix)
                    .where(
                        tuple_(
                            col(EpisodeFix.feed_id), col(EpisodeFix.download_id)
                        ).in_(keys)
                    )
                    .order_by(col(EpisodeFix.batch), col(EpisodeFix.id))
                )
            ).scalars():
                fixes[fix.feed_id, fix.download_id][fix.batch].append(
                    Spelling(fix.wrong, fix.right)
                )
            for voice, speaker in (
                await session.execute(
                    select(Voice, Speaker)
                    .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                    .where(
                        tuple_(col(Voice.feed_id), col(Voice.download_id)).in_(keys),
                        col(Speaker.name).is_not(None),
                    )
                )
            ).all():
                assert speaker.name is not None
                names[voice.feed_id, voice.download_id][voice.label] = speaker.name
        wanted = set(keys)
        for spellings in remembered.values():
            for s in spellings:
                if s.batch is not None and (s.feed_id, s.download_id) in wanted:
                    fixes[s.feed_id, s.download_id][s.batch].append(
                        Spelling(s.wrong, s.right)
                    )
        return {
            key: Layers(
                remembered=tuple(
                    Spelling(s.wrong, s.right)
                    for s in remembered[key[0]]
                    if s.batch is None or s.download_id != key[1]
                ),
                fixes=tuple(
                    tuple(batch) for _, batch in sorted(fixes.get(key, {}).items())
                ),
                names=names.get(key, {}),
            )
            for key in keys
        }

    @handle_db_errors("read remembered spellings")
    async def remembered_spellings(self, feed_id: str) -> tuple[Spelling, ...]:
        """Read every spelling a podcast remembers, oldest first.

        Args:
            feed_id: The podcast's feed.

        Returns:
            Its remembered spellings.
        """
        async with self._db.session() as session:
            return tuple(
                Spelling(s.wrong, s.right)
                for s in (
                    await session.execute(
                        select(RememberedSpelling)
                        .where(col(RememberedSpelling.feed_id) == feed_id)
                        .order_by(col(RememberedSpelling.id))
                    )
                ).scalars()
            )

    @handle_db_errors("read an episode's speakers")
    async def episode_speakers(self, feed_id: str, download_id: str) -> EpisodeSpeakers:
        """Read who an episode's voices are, for an edit of it.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.

        Returns:
            The speakers of its labels with prints, every named speaker, and
            the names its podcast has used.
        """
        async with self._db.session() as session:
            printed = {
                voice.label: (voice.speaker_id, speaker.name)
                for voice, speaker in (
                    await session.execute(
                        select(Voice, Speaker)
                        .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                        .where(
                            col(Voice.feed_id) == feed_id,
                            col(Voice.download_id) == download_id,
                            col(Voice.voiceprint).is_not(None),
                        )
                    )
                ).all()
            }
            names: dict[int, str] = {}
            for speaker in (
                await session.execute(
                    select(Speaker).where(col(Speaker.name).is_not(None))
                )
            ).scalars():
                assert speaker.name is not None and speaker.id is not None
                names[speaker.id] = speaker.name
            uses: dict[str, tuple[str, int]] = {}
            speaker_uses = await session.execute(
                select(col(Speaker.name), func.count(func.distinct(Voice.download_id)))
                .join(Speaker, col(Speaker.id) == col(Voice.speaker_id))
                .where(col(Voice.feed_id) == feed_id, col(Speaker.name).is_not(None))
                .group_by(col(Speaker.id))
            )
            spelling_uses = await session.execute(
                select(col(RememberedSpelling.right), func.count())
                .where(col(RememberedSpelling.feed_id) == feed_id)
                .group_by(col(RememberedSpelling.right))
            )
            for name, count in [*speaker_uses.all(), *spelling_uses.all()]:
                assert name is not None
                shown, total = uses.get(name.casefold(), (name, 0))
                uses[name.casefold()] = (shown, total + count)
        used = sorted(uses.values(), key=lambda use: (-use[1], use[0].casefold()))
        return EpisodeSpeakers(
            printed=printed,
            names=names,
            used=[name for name, _ in used[:NAMES_USED_LIMIT]],
        )

    @handle_db_errors("commit a transcript edit")
    async def commit_edit(
        self,
        feed_id: str,
        download_id: str,
        transcribed_at: datetime,
        fixes: Sequence[Sequence[Spelling]],
        remembered: Sequence[tuple[int, Spelling]],
        changes: Sequence[SpeakerChange],
        event: Event,
    ) -> None:
        """Write one whole edit of an episode, in one transaction.

        The edit replaces the episode's own layer: its earlier fixes and the
        names of its labels without prints. Remembered spellings are added to
        its podcast's, replacing any with the same wrong side; this episode
        applies each in the batch it was made in, after that batch's fixes,
        and the ones an earlier edit of it remembered first. Speaker changes
        are made in order. The episode is marked edited, and ``event``
        recorded, in the same transaction.

        Args:
            feed_id: The episode's feed.
            download_id: The episode.
            transcribed_at: When the transcript the edit was made on was
                published; the edit is refused if the episode no longer has it.
            fixes: The episode's fixes, batch by batch.
            remembered: Spellings its podcast now remembers, each with the
                batch it was made in.
            changes: The speakers named, added and joined.
            event: The event that records the edit.

        Raises:
            TranscriptChangedError: If the episode was transcribed again or
                removed since the edit was opened, or a speaker it joins a
                label to no longer has the name the edit knew it by, as
                when another episode's redo deleted it and a new speaker
                took its ID; nothing is written.
            DatabaseOperationError: If the write fails, such as for a name
                another speaker took since the edit started.
        """
        now = datetime.now(UTC)
        async with self._db.session() as session:
            # Writing first takes the database's write lock, so the episode
            # cannot change between the check below and the commit.
            await session.execute(
                delete(EpisodeFix).where(
                    col(EpisodeFix.feed_id) == feed_id,
                    col(EpisodeFix.download_id) == download_id,
                )
            )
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
            for batch, spellings in enumerate(fixes):
                session.add_all(
                    EpisodeFix(
                        feed_id=feed_id,
                        download_id=download_id,
                        batch=batch,
                        wrong=s.wrong,
                        right=s.right,
                    )
                    for s in spellings
                )
            await _release_remembered(session, feed_id, download_id)
            for batch, s in remembered:
                await session.execute(
                    delete(RememberedSpelling).where(
                        col(RememberedSpelling.feed_id) == feed_id,
                        col(RememberedSpelling.wrong) == s.wrong,
                    )
                )
                await session.flush()
                session.add(
                    RememberedSpelling(
                        feed_id=feed_id,
                        wrong=s.wrong,
                        right=s.right,
                        download_id=download_id,
                        batch=batch,
                        created_at=now,
                    )
                )
                await session.flush()
            await session.execute(
                delete(Voice).where(
                    col(Voice.feed_id) == feed_id,
                    col(Voice.download_id) == download_id,
                    col(Voice.voiceprint).is_(None),
                )
            )
            refs: dict[int, int] = {}
            for change in changes:
                match change:
                    case NewSpeaker(ref=ref, name=name):
                        speaker = Speaker(name=name, created_at=now)
                        session.add(speaker)
                        await session.flush()
                        assert speaker.id is not None
                        refs[ref] = speaker.id
                    case NameSpeaker(speaker=speaker_id, name=name):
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
            await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == feed_id, col(Download.id) == download_id
                )
                .values(edited_at=now)
            )
            session.add(event)
            await session.commit()
