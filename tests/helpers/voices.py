"""Store and read episodes' voices in tests without running the matcher."""

from collections.abc import Sequence

from sqlmodel import col, select

from anypod.db.layer_db import EpisodeVoice, Recogniser
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Voice
from anypod.transcripts.raw import VOICEPRINT_VALUES


def voiceprint(*head: float) -> list[float]:
    """Return a voice print of the right size that starts with ``head`` and is 0 after.

    Args:
        head: Its first values.

    Returns:
        The print.
    """
    return [*head, *[0.0] * (VOICEPRINT_VALUES - len(head))]


def recognised_as(voices: Sequence[EpisodeVoice]) -> Recogniser:
    """Return a recogniser that ignores the stored prints and gives ``voices``.

    Args:
        voices: What the episode's voices are recognised as.

    Returns:
        The recogniser.
    """

    async def recognise(_prints: list[tuple[int, bytes]]) -> Sequence[EpisodeVoice]:
        return voices

    return recognise


async def stored_prints(core: SqlalchemyCore) -> list[tuple[int, bytes]]:
    """Read every stored voice print with its speaker, in the order stored.

    Args:
        core: The test database.

    Returns:
        Each print's speaker and bytes.
    """
    async with core.session() as session:
        rows = await session.execute(
            select(col(Voice.speaker_id), col(Voice.voiceprint))
            .where(col(Voice.voiceprint).is_not(None))
            .order_by(col(Voice.feed_id), col(Voice.download_id), col(Voice.label))
        )
        return [(speaker, data) for speaker, data in rows.all() if data is not None]
