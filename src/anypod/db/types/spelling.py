# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Spelling tables mapped with SQLModel: a podcast's remembered spellings and an episode's fixes."""

from datetime import datetime

from sqlalchemy import Boolean, Column, Index, Integer, String
from sqlmodel import Field, SQLModel

from .timezone_aware_datetime import TimezoneAwareDatetime


class RememberedSpelling(SQLModel, table=True):
    """ORM model of one spelling a podcast remembers, applied to all its episodes.

    Attributes:
        id: The row's identifier.
        feed_id: The podcast.
        wrong: The words as transcribed.
        wrong_key: ``spelling_key`` of ``wrong``, unique within the feed: two
            wrong sides that match the same words are one spelling.
        right: What they read as.
        download_id: The episode whose edit added it; None for one set by
            ``fix_spelling`` for the whole podcast.
        created_at: When it was added (UTC).
        removed_at: When ``remove_spelling`` or the editor's review removed
            it (UTC); None while it applies. A removed spelling applies
            nowhere, and the editor cannot remember its wrong side again:
            only ``fix_spelling`` sets it again.
        review_queued_at: When an episode's edit contradicted it (UTC), until
            the editor reviews it; None when no review was asked for.
        overruled_at_review: How many episodes overruled it when the editor
            last reviewed it; None when it never has.
    """

    __tablename__ = "remembered_spelling"  # pyright: ignore[reportAssignmentType]

    id: int | None = Field(default=None, sa_column=Column(Integer, primary_key=True))
    feed_id: str
    wrong: str = Field(sa_column=Column(String(collation="NOCASE"), nullable=False))
    wrong_key: str
    right: str
    download_id: str | None
    created_at: datetime = Field(
        sa_column=Column(TimezoneAwareDatetime, nullable=False)
    )
    removed_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    review_queued_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    overruled_at_review: int | None = None

    __table_args__ = (
        Index(
            "idx_remembered_spelling_wrong",
            "feed_id",
            "wrong_key",
            unique=True,
        ),
    )


class EpisodeFix(SQLModel, table=True):
    """ORM model of one spelling fixed in one episode alone.

    Attributes:
        id: The row's identifier.
        feed_id: The episode's feed.
        download_id: The episode.
        wrong: The words as transcribed.
        right: What they read as.
        by_owner: Whether the owner made it with ``fix_spelling``; the words
            it writes are the owner's, and the editor's fixes leave them
            alone.
    """

    __tablename__ = "episode_fix"  # pyright: ignore[reportAssignmentType]

    id: int | None = Field(default=None, sa_column=Column(Integer, primary_key=True))
    feed_id: str
    download_id: str
    wrong: str
    right: str
    by_owner: bool = Field(
        sa_column=Column(Boolean, nullable=False, server_default="0"),
    )

    __table_args__ = (Index("idx_episode_fix_download", "feed_id", "download_id"),)
