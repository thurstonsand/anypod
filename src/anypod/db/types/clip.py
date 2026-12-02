# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Clip table mapped with SQLModel.

A clip is a stretch of one episode, cut into a media file of its own and
shared as a public page. Its row outlives the episode's media: the clip's
file is its own copy.
"""

from datetime import datetime
from enum import StrEnum

from sqlalchemy import Column, Index
from sqlmodel import Field, SQLModel

from .str_enum_column import str_enum_column
from .timezone_aware_datetime import TimezoneAwareDatetime


class ClipCaptions(StrEnum):
    """Captions burned into a clip's picture."""

    HIGHLIGHT = "highlight"
    SPEAKERS = "speakers"
    POP = "pop"
    NONE = "none"


class ClipStatus(StrEnum):
    """Whether a clip's file is ready to play."""

    RENDERING = "rendering"
    READY = "ready"


class Clip(SQLModel, table=True):
    """ORM model of one clip.

    What it was cut as (feed, download, start, end, title, ``audio_only`` and
    its captions) identifies it: the same arguments cut it again only when
    they come to the same, so cutting the same again returns this clip.

    Attributes:
        id: The clip's random, unguessable identifier.
        feed_id: The feed of the episode it was cut from.
        download_id: The episode it was cut from.
        start: Where it was cut to start in the episode, in seconds, to a tenth.
        end: Where it was cut to end in the episode, in seconds, to a tenth.
        title: Shown on its page.
        audio_only: Whether the sound alone was asked for.
        captions: The captions burned into its picture.
        video: Whether its file has a picture: the episode's, or its podcast's
            artwork under captions.
        ext: Its media file's extension: ``mp4`` or ``m4a``.
        status: Whether its file is ready.
        created_at: When it was cut (UTC).
        last_opened_at: When its page or file was last opened, or when it was
            cut if never (UTC).
    """

    id: str = Field(primary_key=True)
    feed_id: str
    download_id: str
    start: float
    end: float
    title: str
    audio_only: bool
    captions: ClipCaptions = Field(
        sa_column=str_enum_column(ClipCaptions, nullable=False)
    )
    video: bool
    ext: str
    status: ClipStatus = Field(sa_column=str_enum_column(ClipStatus, nullable=False))
    created_at: datetime = Field(
        sa_column=Column(TimezoneAwareDatetime, nullable=False)
    )
    last_opened_at: datetime = Field(
        sa_column=Column(TimezoneAwareDatetime, nullable=False)
    )

    __table_args__ = (
        Index(
            "idx_clip_arguments",
            "feed_id",
            "download_id",
            "start",
            "end",
            "audio_only",
            "title",
            "captions",
            unique=True,
        ),
        Index("idx_clip_created_at", "created_at"),
    )
