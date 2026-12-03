# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Speaker and voice tables mapped with SQLModel.

A speaker is one person on one podcast: the same person on two feeds is two
speakers, named apart. A voice is one diarizer label of one transcribed
episode that belongs to a speaker of the episode's feed: every label with a
voice print gets one when its episode is transcribed, and a label without a
print gets one only when it is named.
"""

from datetime import datetime

from sqlalchemy import Column, ForeignKey, Index, Integer, LargeBinary, String
from sqlmodel import Field, SQLModel

from .timezone_aware_datetime import TimezoneAwareDatetime


class Speaker(SQLModel, table=True):
    """ORM model of one speaker.

    Attributes:
        id: The speaker's identifier.
        feed_id: The podcast it speaks on.
        name: What every episode with one of its voices calls it, unique
            within its feed ignoring case; None until it is named, and its
            voices are numbered.
        created_at: When it was first heard or named (UTC).
    """

    id: int | None = Field(default=None, sa_column=Column(Integer, primary_key=True))
    feed_id: str
    name: str | None = Field(
        default=None, sa_column=Column(String(collation="NOCASE"), nullable=True)
    )
    created_at: datetime = Field(
        sa_column=Column(TimezoneAwareDatetime, nullable=False)
    )

    __table_args__ = (Index("idx_speaker_name", "feed_id", "name", unique=True),)


class Voice(SQLModel, table=True):
    """ORM model of one episode's label that belongs to a speaker.

    Attributes:
        feed_id: The feed of the episode.
        download_id: The episode.
        label: The diarizer's label in the episode's raw transcript.
        speaker_id: The speaker it is, one of its feed's.
        voiceprint: Its voice print, as float32 values; None for a label
            under 5 % of the episode, which is named for its episode alone.
        similarity: How alike its print was to the speaker's when matched to
            one already known; None when it started a speaker or was named.
    """

    feed_id: str = Field(primary_key=True)
    download_id: str = Field(primary_key=True)
    label: str = Field(primary_key=True)
    speaker_id: int = Field(
        sa_column=Column(Integer, ForeignKey("speaker.id"), nullable=False)
    )
    voiceprint: bytes | None = Field(
        default=None, sa_column=Column(LargeBinary, nullable=True)
    )
    similarity: float | None = None

    __table_args__ = (Index("idx_voice_speaker", "speaker_id"),)
