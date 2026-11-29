"""The Run object every operation that starts or reads a run returns."""

from datetime import UTC, datetime

from pydantic import BaseModel

from ..db.types import Run, RunError, RunKind, RunPhase, RunStatus, RunTrigger


class CurrentDownload(BaseModel):
    """The download a run is working on.

    Attributes:
        download_id: The download identifier.
        title: The download's title.
        started_at: When the run started on it.
    """

    download_id: str
    title: str | None
    started_at: datetime | None


class RunCounts(BaseModel):
    """What a run has counted so far.

    Attributes:
        seen: Entries the sync saw in the source.
        queued: Downloads the run queued.
        downloaded: Downloads the run fetched.
        failed: Downloads that failed during the run.
        archived: Downloads the run archived.
    """

    seen: int
    queued: int
    downloaded: int
    failed: int
    archived: int


class SyncCursor(BaseModel):
    """The sync cursor around a sync.

    Attributes:
        before: The cursor the sync fetched from.
        after: The cursor after the sync; null until it succeeds.
    """

    before: datetime | None
    after: datetime | None


class RunResult(BaseModel):
    """One run, in whatever state it has reached.

    Attributes:
        run_id: The run identifier.
        feed_id: The feed the run operates on.
        kind: What the run does.
        trigger: What asked for the run.
        status: Where the run is in its lifecycle.
        phase: The phase the run is in, or last reached once finished.
        current: The download being worked on during ``download``.
        counts: What the run has counted so far.
        errors: Errors the run hit, in the order they happened.
        config_revision: The config revision the run used.
        sync_cursor: The sync cursor around a sync.
        queued_at: When the run was requested.
        started_at: When the run started working.
        finished_at: When the run ended.
        elapsed_seconds: Seconds the run has worked, or worked in total.
        note: For a run still queued or running, how to follow it.
    """

    run_id: str
    feed_id: str
    kind: RunKind
    trigger: RunTrigger
    status: RunStatus
    phase: RunPhase | None
    current: CurrentDownload | None
    counts: RunCounts
    errors: list[RunError]
    config_revision: str | None
    sync_cursor: SyncCursor
    queued_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    elapsed_seconds: int | None
    note: str | None

    @classmethod
    def from_run(cls, run: Run) -> RunResult:
        """Build the result from a run's row.

        Args:
            run: The run's database row.

        Returns:
            The run as callers see it.
        """
        current = (
            CurrentDownload(
                download_id=run.current_download_id,
                title=run.current_title,
                started_at=run.current_started_at,
            )
            if run.current_download_id is not None
            else None
        )
        elapsed_seconds = (
            int(
                (
                    (run.finished_at or datetime.now(UTC)) - run.started_at
                ).total_seconds()
            )
            if run.started_at is not None
            else None
        )
        note = (
            None
            if run.status.finished
            else f"This run is still going. get_run with run_id {run.id} returns its progress."
        )
        return cls(
            run_id=run.id,
            feed_id=run.feed_id,
            kind=run.kind,
            trigger=run.trigger,
            status=run.status,
            phase=run.phase,
            current=current,
            counts=RunCounts(
                seen=run.seen_count,
                queued=run.queued_count,
                downloaded=run.downloaded_count,
                failed=run.failed_count,
                archived=run.archived_count,
            ),
            errors=run.errors,
            config_revision=run.config_revision,
            sync_cursor=SyncCursor(
                before=run.sync_cursor_before, after=run.sync_cursor_after
            ),
            queued_at=run.queued_at,
            started_at=run.started_at,
            finished_at=run.finished_at,
            elapsed_seconds=elapsed_seconds,
            note=note,
        )
