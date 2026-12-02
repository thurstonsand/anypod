"""Database access for the layers over raw transcripts: speakers, voices and spellings.

Speakers belong to the server; voices, remembered spellings and fixes belong
to the episodes and feeds they came from. ``TranscriptStore`` reads them to
render each episode, the transcription queue writes an episode's voices when
it is transcribed, and an editor's whole edit of an episode is written at
once by ``commit_edit``.
"""

from collections import defaultdict
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import delete, exists, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import (
    Download,
    EpisodeFix,
    Layers,
    RememberedSpelling,
    Speaker,
    Spelling,
    Voice,
)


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


async def _drop_speakers_without_voices(session: AsyncSession) -> None:
    """Delete every speaker no voice belongs to any more."""
    await session.execute(
        delete(Speaker).where(~exists().where(col(Voice.speaker_id) == Speaker.id))
    )


async def replace_voices(
    session: AsyncSession,
    feed_id: str,
    download_id: str,
    voices: Sequence[EpisodeVoice],
) -> None:
    """Store a newly transcribed episode's voices, in place of anything its last transcript had.

    The episode's earlier voices and fixes are deleted, since its labels and
    words are new; speakers left with no voice go with them.

    Args:
        session: The open transaction, which the caller commits.
        feed_id: The episode's feed.
        download_id: The episode.
        voices: Each label with a voice print and the speaker it matched.
    """
    await session.execute(
        delete(Voice).where(
            col(Voice.feed_id) == feed_id, col(Voice.download_id) == download_id
        )
    )
    await session.execute(
        delete(EpisodeFix).where(
            col(EpisodeFix.feed_id) == feed_id,
            col(EpisodeFix.download_id) == download_id,
        )
    )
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
    await _drop_speakers_without_voices(session)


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

    @handle_db_errors("read voice prints")
    async def voiceprints(self) -> list[tuple[int, bytes]]:
        """Return every stored voice print with the speaker it belongs to.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            voices = await session.execute(
                select(Voice).where(col(Voice.voiceprint).is_not(None))
            )
            return [
                (voice.speaker_id, voice.voiceprint)
                for voice in voices.scalars()
                if voice.voiceprint is not None
            ]

    @handle_db_errors("record voices")
    async def record_voices(
        self, feed_id: str, download_id: str, voices: Sequence[EpisodeVoice]
    ) -> None:
        """Store an episode's voices; see ``replace_voices``.

        Raises:
            DatabaseOperationError: If the write fails.
        """
        async with self._db.session() as session:
            await replace_voices(session, feed_id, download_id, voices)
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
        remembered: dict[str, list[Spelling]] = defaultdict(list)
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
                remembered[spelling.feed_id].append(
                    Spelling(spelling.wrong, spelling.right)
                )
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
        return {
            key: Layers(
                remembered=tuple(remembered[key[0]]),
                fixes=tuple(
                    tuple(batch) for _, batch in sorted(fixes.get(key, {}).items())
                ),
                names=names.get(key, {}),
            )
            for key in keys
        }
