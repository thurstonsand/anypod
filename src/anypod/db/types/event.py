# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Event table mapped with SQLModel, and the vocabulary of its details.

An event is one thing that happened to a feed, written by the code that
made it happen at the moment it happened. Rows are only ever appended, and
removed only by history retention.
"""

from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import JSON, Column, Index
from sqlmodel import Field, SQLModel

from .str_enum_column import str_enum_column
from .timezone_aware_datetime import TimezoneAwareDatetime


class EventType(StrEnum):
    """What happened."""

    SEEN = "seen"
    REJECTED = "rejected"
    UPCOMING = "upcoming"
    QUEUED = "queued"
    CONVERTING = "converting"
    DOWNLOADED = "downloaded"
    FAILED = "failed"
    ARCHIVED = "archived"
    SKIPPED = "skipped"
    METADATA_REFRESHED = "metadata_refreshed"
    TRANSCRIBED = "transcribed"
    TRANSCRIPT_EDITED = "transcript_edited"
    TRANSCRIPT_FAILED = "transcript_failed"
    TRANSCRIPT_EDIT_FAILED = "transcript_edit_failed"
    SPELLING_RULES_REVIEWED = "spelling_rules_reviewed"
    SPELLING_REVIEW_FAILED = "spelling_review_failed"
    CHAPTERS_WRITTEN = "chapters_written"
    CHAPTERS_FAILED = "chapters_failed"
    CURSOR_MOVED = "cursor_moved"
    CONFIG_APPLIED = "config_applied"
    FEED_RETIRED = "feed_retired"
    FEED_PURGED = "feed_purged"
    REQUEST_REJECTED = "request_rejected"
    RUN_STARTED = "run_started"
    RUN_FINISHED = "run_finished"


class QueueCause(StrEnum):
    """Why a download was queued."""

    DISCOVERED = "discovered"
    RETRY = "retry"
    IMPORT = "import"
    RESTORED = "restored"


class RejectionRule(StrEnum):
    """Why a sync did not take an entry it saw in the source.

    FILTER is what remains once anypod's own checks pass: yt-dlp returned the
    entry and the feed's ``yt_args`` dropped it.
    """

    FILTER = "filter"
    BEFORE_CURSOR = "before_cursor"
    BEFORE_SINCE = "before_since"
    DUPLICATE = "duplicate"
    UNAVAILABLE = "unavailable"


class ArchiveRule(StrEnum):
    """Why a download was archived."""

    KEEP_LAST = "keep_last"
    SINCE = "since"


class CursorCause(StrEnum):
    """Why a feed's sync cursor moved."""

    SYNC = "sync"
    REWIND = "rewind"
    URL_CHANGED = "url_changed"
    SINCE_CHANGED = "since_changed"
    KEEP_LAST_CHANGED = "keep_last_changed"
    ENABLED = "enabled"


@dataclass(frozen=True, slots=True)
class Rejection:
    """A sync's decision not to take an entry, and the rule behind it.

    Attributes:
        rule: The rule that turned the entry down.
        detail: Facts the rule was decided on, such as the cursor compared.
    """

    rule: RejectionRule
    detail: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Sighting:
    """One entry a sync saw in the source.

    Attributes:
        download_id: The entry's ID, which is its download's ID once taken.
        title: The entry's title, when yt-dlp reported one.
        source_url: The entry's URL, when yt-dlp reported one.
        upload_date: When the source says the entry was uploaded, if it says.
        rejection: Why the sync did not take it; None when it was taken.
    """

    download_id: str
    title: str | None
    source_url: str | None
    upload_date: date | None
    rejection: Rejection | None


class Event(SQLModel, table=True):
    """ORM model of one event in a feed's history.

    Attributes:
        id: Insertion order, which breaks ties between events at one instant.
        at: When it happened (UTC).
        type: What happened.
        feed_id: The feed it happened to.
        download_id: The download or source entry it concerns, if any.
        run_id: The run it happened in, if any.
        title: The download's or entry's title, if known.
        source_url: The download's or entry's URL, if known; matched by queries
            and not part of the event anypod returns.
        summary: One sentence saying what happened.
        detail: Facts specific to the event's type.
    """

    id: int | None = Field(default=None, primary_key=True)
    at: datetime = Field(sa_column=Column(TimezoneAwareDatetime, nullable=False))
    type: EventType = Field(sa_column=str_enum_column(EventType, nullable=False))
    feed_id: str
    download_id: str | None = None
    run_id: str | None = None
    title: str | None = None
    source_url: str | None = None
    summary: str
    detail: dict[str, Any] = Field(
        default_factory=dict, sa_column=Column(JSON, nullable=False)
    )

    __table_args__ = (
        Index("idx_event_feed_at", "feed_id", "at"),
        Index("idx_event_download_at", "download_id", "at"),
        Index("idx_event_run_at", "run_id", "at"),
        Index("idx_event_at", "at"),
    )
