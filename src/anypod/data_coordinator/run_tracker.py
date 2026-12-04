"""Progress recording for a run while it works.

The DataCoordinator reports each step of a run here: the phase it enters,
the download it starts and finishes, what it counted, and every error. Each
report is stored on the run's row at once, so a reader of the run sees its
progress while it is still going.
"""

from datetime import UTC, datetime
import time

from ..db import RunDatabase
from ..db.types import Download, Run, RunError, RunPhase
from ..exceptions import describe_error


class RunTracker:
    """Record a running run's progress and store it as it changes.

    Attributes:
        _run_db: Database that stores the run.
        _run: The run's row, updated in memory and then stored.
        _phase_started: When the current phase, or the run, started.
        _phase_seconds: The seconds spent in each phase that ended.
    """

    def __init__(self, run_db: RunDatabase, run: Run) -> None:
        self._run_db = run_db
        self._run = run
        self._phase_started = time.monotonic()
        self._phase_seconds: dict[RunPhase, float] = {}

    @property
    def run_id(self) -> str:
        """Return the run's identifier."""
        return self._run.id

    @property
    def has_errors(self) -> bool:
        """Return whether the run has recorded any error."""
        return bool(self._run.errors)

    @property
    def run(self) -> Run:
        """Return the run's row as recorded so far."""
        return self._run

    async def enter_phase(self, phase: RunPhase) -> None:
        """Record that the run moved on to ``phase``.

        Args:
            phase: The phase the run is starting.
        """
        self._end_phase()
        self._run.phase = phase
        await self._run_db.save_progress(self._run)

    def _end_phase(self) -> None:
        """Add the time since the current phase started to that phase's."""
        now = time.monotonic()
        if (phase := self._run.phase) is not None:
            self._phase_seconds[phase] = (
                self._phase_seconds.get(phase, 0.0) + now - self._phase_started
            )
        self._phase_started = now

    def phase_seconds(self) -> dict[str, float]:
        """Return the seconds the run has spent in each phase, until now.

        Returns:
            Seconds by ``<phase>_seconds``, such as ``download_seconds``.
        """
        self._end_phase()
        return {
            f"{phase}_seconds": round(seconds, 3)
            for phase, seconds in self._phase_seconds.items()
        }

    async def start_download(self, download: Download) -> None:
        """Record that the run started working on ``download``.

        Args:
            download: The download being worked on.
        """
        self._run.current_download_id = download.id
        self._run.current_title = download.title
        self._run.current_started_at = datetime.now(UTC)
        await self._run_db.save_progress(self._run)

    async def end_download(self) -> None:
        """Record that the run finished with its current download."""
        self._run.current_download_id = None
        self._run.current_title = None
        self._run.current_started_at = None
        await self._run_db.save_progress(self._run)

    async def count(
        self,
        *,
        seen: int = 0,
        queued: int = 0,
        downloaded: int = 0,
        failed: int = 0,
        archived: int = 0,
    ) -> None:
        """Add to the run's counts.

        Args:
            seen: Entries the sync saw in the source.
            queued: Downloads queued.
            downloaded: Downloads fetched.
            failed: Downloads that failed.
            archived: Downloads archived.
        """
        self._run.seen_count += seen
        self._run.queued_count += queued
        self._run.downloaded_count += downloaded
        self._run.failed_count += failed
        self._run.archived_count += archived
        await self._run_db.save_progress(self._run)

    async def record_error(
        self, error: BaseException | str, download_id: str | None = None
    ) -> None:
        """Record an error in the run's current phase.

        Args:
            error: The error the run hit, or a sentence saying what failed.
            download_id: The download the error concerns, if any.
        """
        message = error if isinstance(error, str) else describe_error(error)
        self._run.errors = [
            *self._run.errors,
            RunError(phase=self._run.phase, download_id=download_id, message=message),
        ]
        await self._run_db.save_progress(self._run)

    async def record_sync_cursor(
        self, before: datetime | None, after: datetime | None
    ) -> None:
        """Record the sync cursor a sync fetched from and the one it moved to.

        Args:
            before: The cursor the sync fetched from.
            after: The cursor after the sync, or None if it did not move.
        """
        self._run.sync_cursor_before = before
        self._run.sync_cursor_after = after
        await self._run_db.save_progress(self._run)
