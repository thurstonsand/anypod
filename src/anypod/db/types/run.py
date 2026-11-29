# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Run table mapped with SQLModel.

A run is one operation Anypod executes on a feed, such as a sync or a retry.
Its row is written when the run is requested and updated as it works, so a
reader sees the phase, the download in hand, and the counts while it runs.
"""

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, TypeAdapter
from sqlalchemy import JSON, Column, Enum, Index, Integer, TypeDecorator
from sqlmodel import Field, SQLModel

from .timezone_aware_datetime import TimezoneAwareDatetime


class RunKind(StrEnum):
    """What a run does to its feed."""

    SYNC = "sync"
    IMPORT = "import"
    RETRY = "retry"
    REFRESH_METADATA = "refresh_metadata"


class RunTrigger(StrEnum):
    """What asked for a run."""

    SCHEDULE = "schedule"
    API = "api"
    BOOT = "boot"


class RunStatus(StrEnum):
    """Where a run is in its lifecycle.

    QUEUED runs wait for the feed lock behind another run. INTERRUPTED runs
    were still queued or running when the process stopped.
    """

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    INTERRUPTED = "interrupted"

    @property
    def finished(self) -> bool:
        """Whether a run in this status will not change again."""
        return self not in (RunStatus.QUEUED, RunStatus.RUNNING)


class RunPhase(StrEnum):
    """The step of feed processing a run is in."""

    ENQUEUE = "enqueue"
    DOWNLOAD = "download"
    PRUNE = "prune"
    RSS = "rss"


class RunError(BaseModel):
    """One error a run hit.

    Attributes:
        phase: The phase the error happened in, or None before any phase began.
        download_id: The download the error concerns, if any.
        message: What failed.
    """

    phase: RunPhase | None
    download_id: str | None
    message: str


_RUN_ERRORS = TypeAdapter(list[RunError])


class RunErrorsType(TypeDecorator[list[RunError]]):
    """SQLAlchemy type that stores a run's errors as a JSON list."""

    impl = JSON
    cache_ok = True

    def process_bind_param(
        self, value: list[RunError] | None, dialect: Any
    ) -> list[dict[str, Any]] | None:
        """Convert errors to JSON-compatible dicts for storage."""
        if value is None:
            return None
        return _RUN_ERRORS.dump_python(value, mode="json")

    def process_result_value(self, value: Any, dialect: Any) -> list[RunError] | None:
        """Convert stored JSON back to errors."""
        if value is None:
            return None
        return _RUN_ERRORS.validate_python(value)


def _enum_values(enum: type[StrEnum]) -> list[str]:
    """Return an enum's member values, which the column stores instead of names."""
    return [member.value for member in enum]


def _enum_column(enum: type[StrEnum], nullable: bool) -> Column[Any]:
    """Build a column that stores a StrEnum by value, not by member name."""
    return Column(Enum(enum, values_callable=_enum_values), nullable=nullable)


class Run(SQLModel, table=True):
    """ORM model of one operation on a feed.

    Attributes:
        id: The run identifier, such as ``run_8f3k2a0b1c``.
        feed_id: The feed the run operates on.
        kind: What the run does.
        trigger: What asked for the run.
        status: Where the run is in its lifecycle.
        phase: The phase the run is in, or last reached once finished.
        current_download_id: The download being worked on during ``download``.
        current_title: Title of the download being worked on.
        current_started_at: When work on the current download began (UTC).
        seen_count: Entries the sync saw in the source.
        queued_count: Downloads the run queued.
        downloaded_count: Downloads the run fetched.
        failed_count: Downloads that failed during the run.
        archived_count: Downloads the run archived.
        errors: Errors the run hit, in the order they happened.
        config_revision: The config revision the run used, once revisions exist.
        sync_cursor_before: The sync cursor a sync fetched from.
        sync_cursor_after: The sync cursor after a successful sync.
        queued_at: When the run was requested (UTC).
        started_at: When the run took the feed lock (UTC).
        finished_at: When the run ended (UTC).
    """

    id: str = Field(primary_key=True)
    feed_id: str
    kind: RunKind = Field(sa_column=_enum_column(RunKind, nullable=False))
    trigger: RunTrigger = Field(sa_column=_enum_column(RunTrigger, nullable=False))
    status: RunStatus = Field(sa_column=_enum_column(RunStatus, nullable=False))
    phase: RunPhase | None = Field(
        default=None, sa_column=_enum_column(RunPhase, nullable=True)
    )

    current_download_id: str | None = None
    current_title: str | None = None
    current_started_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime)
    )

    seen_count: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )
    queued_count: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )
    downloaded_count: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )
    failed_count: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )
    archived_count: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )

    errors: list[RunError] = Field(
        default_factory=list, sa_column=Column(RunErrorsType, nullable=False)
    )

    config_revision: str | None = None
    sync_cursor_before: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime)
    )
    sync_cursor_after: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime)
    )

    queued_at: datetime = Field(sa_column=Column(TimezoneAwareDatetime, nullable=False))
    started_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime)
    )
    finished_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime)
    )

    __table_args__ = (
        Index("idx_run_feed_queued_at", "feed_id", "queued_at"),
        Index("idx_run_status", "status"),
    )
