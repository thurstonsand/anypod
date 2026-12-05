# pyright: reportPrivateUsage=false

"""Tests for the FeedScheduler class.

This module contains unit tests for the FeedScheduler class, which is responsible
for managing scheduled feed processing jobs using APScheduler with async support,
graceful error handling, and proper lifecycle management.
"""

import asyncio
from asyncio import Semaphore
from datetime import UTC, datetime, timedelta
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from helpers.config_store import config_store_with_feeds
from pydantic import ValidationError
import pytest
from pytest_mock import MockerFixture

from anypod.config import FeedConfig
from anypod.config.types import FeedMetadataOverrides
from anypod.db.types import Run, RunKind, RunStatus, RunTrigger
from anypod.logging_config import RunContextFilter, set_run_context
from anypod.run_manager import RunManager
from anypod.schedule import apscheduler_core, scheduler
from anypod.schedule.scheduler import FeedScheduler

# --- Fixtures ---


@pytest.fixture
def mock_run_manager() -> MagicMock:
    """Provides a mock RunManager."""
    return MagicMock(spec=RunManager)


def _scheduler(
    run_manager: MagicMock, feed_configs: dict[str, FeedConfig]
) -> FeedScheduler:
    return FeedScheduler(
        config_store=config_store_with_feeds(feed_configs),
        run_manager=run_manager,
        feed_semaphore=Semaphore(1),
    )


@pytest.fixture
def sample_feed_config() -> FeedConfig:
    """Provides a sample FeedConfig object."""
    return FeedConfig(
        url="http://example.com/feed_url",
        yt_args="--format best",  # type: ignore # this gets preprocessed into a dict
        schedule="0 3 * * *",  # type: ignore # this gets preprocessed into a CronExpression
        keep_last=10,
        since=None,
        max_errors=3,
        metadata=FeedMetadataOverrides(title="Test Podcast"),  # type: ignore
    )


@pytest.fixture
def sample_feed_configs(sample_feed_config: FeedConfig) -> dict[str, FeedConfig]:
    """Provides sample feed configurations."""
    return {
        "test_feed": sample_feed_config,
        "another_feed": FeedConfig(
            url="http://example.com/another_feed",
            schedule="*/30 * * * *",  # type: ignore # this gets preprocessed into a CronExpression
            yt_args=None,  # type: ignore
            metadata=None,
        ),
    }


# --- Tests for FeedScheduler.__init__ ---


def test_init_with_valid_feeds_succeeds(
    mock_run_manager: MagicMock,
    sample_feed_configs: dict[str, FeedConfig],
):
    """Test that __init__ succeeds with valid feed configurations."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)

    assert scheduler.running is False  # Should not be running initially
    assert scheduler.get_scheduled_feed_ids() == []


@pytest.mark.parametrize(
    "valid_cron",
    [
        "0 0 * * *",  # Daily at midnight
        "*/5 * * * *",  # Every 5 minutes
        "0 12 * * 1",  # Weekly on Monday at noon
        "30 2 1 * *",  # Monthly on 1st at 2:30 AM
        "0 0 1 1 *",  # Yearly on Jan 1st
    ],
)
def test_schedule_feed_with_valid_cron_succeeds(
    mock_run_manager: MagicMock,
    valid_cron: str,
):
    """Test that schedule_feed succeeds with valid cron expressions."""
    valid_config = {
        "valid_feed": FeedConfig(
            url="http://example.com/feed",
            schedule=valid_cron,
            yt_args=None,  # type: ignore
            metadata=None,
        )
    }

    scheduler = _scheduler(mock_run_manager, valid_config)
    scheduler.schedule_feed("valid_feed", first_run=None)

    assert scheduler.get_scheduled_feed_ids() == ["valid_feed"]


@pytest.mark.parametrize(
    "invalid_cron",
    [
        "invalid cron",
        "* * * *",  # Too few fields
        "* * * * * * *",  # Too many fields (7 fields)
        "99 * * * *",  # Invalid minute
        "* 25 * * *",  # Invalid hour
        "* * 32 * *",  # Invalid day
        "* * * 13 *",  # Invalid month
        "* * * * 8",  # Invalid day of week
    ],
)
def test_init_with_invalid_cron_raises_error(
    invalid_cron: str,
):
    """Test that FeedConfig raises ValidationError for invalid cron expressions."""
    with pytest.raises(ValidationError) as exc_info:
        FeedConfig(
            url="http://example.com/feed",
            schedule=invalid_cron,
            yt_args=None,  # type: ignore
            metadata=None,
        )

    # Check that the error message contains the cron expression
    assert invalid_cron in str(exc_info.value)


# --- Tests for schedule_maintenance_job ---


@pytest.mark.asyncio
async def test_schedule_maintenance_job_dispatches_without_warning(
    mock_run_manager: MagicMock,
    mocker: MockerFixture,
):
    """Test that completing a maintenance job invokes the registered listener without warnings."""
    dispatched = asyncio.Event()
    warning_spy = mocker.spy(apscheduler_core.logger, "warning")
    original_debug = scheduler.logger.debug

    def _debug_and_signal(msg: object, *args: Any, **kwargs: Any) -> None:
        original_debug(msg, *args, **kwargs)
        extra: dict[str, Any] | None = kwargs.get("extra")
        if (
            extra is not None
            and extra.get("job_id") == "yt_dlp_update"
            and extra.get("ran") is True
        ):
            dispatched.set()

    mocker.patch.object(scheduler.logger, "debug", side_effect=_debug_and_signal)

    async def maintenance_cb() -> bool:
        return True

    feed_scheduler = _scheduler(mock_run_manager, {})
    feed_scheduler.schedule_maintenance_job(
        job_id="yt_dlp_update",
        interval=timedelta(hours=12),
        callback=maintenance_cb,
        run_immediately=True,
    )

    await feed_scheduler.start()
    try:
        await asyncio.wait_for(dispatched.wait(), timeout=2.0)
    finally:
        await feed_scheduler.stop(wait_for_jobs=True)

    warning_spy.assert_not_called()


@pytest.mark.asyncio
async def test_a_job_scheduled_inside_a_run_does_not_log_as_that_run(
    mock_run_manager: MagicMock,
    caplog: pytest.LogCaptureFixture,
):
    """A job a run hands to the scheduler logs without the run's ids."""
    caplog.handler.addFilter(RunContextFilter())
    job_logger = logging.getLogger("anypod.test_scheduler_context")
    ran = asyncio.Event()

    async def maintenance_cb() -> bool:
        job_logger.warning("Maintenance job ran.")
        ran.set()
        return True

    feed_scheduler = _scheduler(mock_run_manager, {})
    await feed_scheduler.start()

    async def schedule_inside_run() -> None:
        set_run_context("run_0123456789", "test_feed")
        feed_scheduler.schedule_maintenance_job(
            job_id="retention",
            interval=timedelta(days=1),
            callback=maintenance_cb,
            run_immediately=True,
        )

    try:
        await asyncio.create_task(schedule_inside_run())
        await asyncio.wait_for(ran.wait(), timeout=2.0)
    finally:
        await feed_scheduler.stop(wait_for_jobs=True)

    [record] = [r for r in caplog.records if r.name == job_logger.name]
    assert not hasattr(record, "run_id")
    assert not hasattr(record, "feed_id")


# --- Tests for get_scheduled_feed_ids ---


def test_get_scheduled_feed_ids_returns_correct_feeds(
    mock_run_manager: MagicMock,
    sample_feed_configs: dict[str, FeedConfig],
):
    """Test that get_scheduled_feed_ids returns correct feed IDs."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=None)
    scheduler.schedule_feed("another_feed", first_run=None)

    scheduled_feeds = scheduler.get_scheduled_feed_ids()
    assert set(scheduled_feeds) == {"test_feed", "another_feed"}


# --- Tests for next_run_at ---


@pytest.mark.asyncio
async def test_next_run_at_follows_the_cron_schedule(
    mock_run_manager: MagicMock,
    sample_feed_configs: dict[str, FeedConfig],
):
    """A scheduled feed's next run is its next 03:00; an unscheduled feed has none."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=None)
    await scheduler.start()
    try:
        next_run = scheduler.next_run_at("test_feed")
        unscheduled = scheduler.next_run_at("another_feed")
    finally:
        await scheduler.stop(wait_for_jobs=False)

    assert next_run is not None
    assert (next_run.hour, next_run.minute) == (3, 0)
    assert next_run > datetime.now(UTC)
    assert unscheduled is None


# --- Tests for static helper methods ---


@pytest.mark.parametrize(
    "feed_id,expected_job_id",
    [
        ("my_feed", "feed_my_feed"),
        ("test123", "feed_test123"),
        ("", "feed_"),
    ],
)
def test_feed_to_job_id(feed_id: str, expected_job_id: str):
    """Test feed_to_job_id conversion."""
    assert FeedScheduler._feed_to_job_id(feed_id) == expected_job_id


@pytest.mark.parametrize(
    "job_id,expected_feed_id",
    [
        ("feed_my_feed", "my_feed"),
        ("feed_test123", "test123"),
        ("feed_", ""),
        ("invalid_job", None),
        ("not_a_feed_job", None),
    ],
)
def test_job_to_feed_id(job_id: str, expected_feed_id: str | None):
    """Test job_to_feed_id conversion."""
    assert FeedScheduler._job_to_feed_id(job_id) == expected_feed_id


# --- Tests for _sync_feed ---


@pytest.mark.asyncio
async def test_feed_job_runs_its_boot_sync_first_then_scheduled_syncs(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """A job scheduled to run immediately starts a boot sync, then schedule syncs."""
    queued = Run(
        id="run_1",
        feed_id="test_feed",
        kind=RunKind.SYNC,
        trigger=RunTrigger.BOOT,
        status=RunStatus.QUEUED,
        queued_at=datetime(2026, 11, 29, tzinfo=UTC),
    )
    finished = queued.model_copy(update={"status": RunStatus.SUCCEEDED})
    mock_run_manager.start_sync = AsyncMock(return_value=queued)
    mock_run_manager.wait = AsyncMock(return_value=finished)
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=RunTrigger.BOOT)

    first = await scheduler._sync_feed("test_feed")
    await scheduler._sync_feed("test_feed")

    assert first.status == RunStatus.SUCCEEDED
    assert [c.args for c in mock_run_manager.start_sync.await_args_list] == [
        ("test_feed", RunTrigger.BOOT),
        ("test_feed", RunTrigger.SCHEDULE),
    ]
    mock_run_manager.wait.assert_awaited_with("run_1", timeout=None)


@pytest.mark.asyncio
async def test_rescheduling_on_the_same_cron_keeps_the_pending_first_sync(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """A config change that leaves the schedule alone does not cancel a boot sync."""
    queued = Run(
        id="run_1",
        feed_id="test_feed",
        kind=RunKind.SYNC,
        trigger=RunTrigger.BOOT,
        status=RunStatus.QUEUED,
        queued_at=datetime(2026, 11, 29, tzinfo=UTC),
    )
    mock_run_manager.start_sync = AsyncMock(return_value=queued)
    mock_run_manager.wait = AsyncMock(return_value=queued)
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=RunTrigger.BOOT)

    scheduler.schedule_feed("test_feed", first_run=None)
    await scheduler._sync_feed("test_feed")

    assert [c.args for c in mock_run_manager.start_sync.await_args_list] == [
        ("test_feed", RunTrigger.BOOT)
    ]


@pytest.mark.asyncio
async def test_start_runs_a_first_sync_scheduled_long_before_it(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """A boot sync queued before a slow boot finished runs when the scheduler starts."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=RunTrigger.BOOT)
    scheduler._scheduler._scheduler.modify_job(  # type: ignore
        "feed_test_feed", next_run_time=datetime.now(UTC) - timedelta(minutes=10)
    )
    started_at = datetime.now(UTC)

    await scheduler.start()
    try:
        next_run_at = scheduler.next_run_at("test_feed")
    finally:
        await scheduler.stop(wait_for_jobs=False)

    assert next_run_at is not None
    assert started_at <= next_run_at <= datetime.now(UTC)


@pytest.mark.asyncio
async def test_a_feed_whose_job_cannot_be_created_does_not_stop_the_scheduler(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """A first sync is recorded only once its job exists, so start() has nothing to miss."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler._scheduler.schedule_job = MagicMock(side_effect=ValueError("no"))

    with pytest.raises(ValueError):
        scheduler.schedule_feed("test_feed", first_run=RunTrigger.BOOT)
    await scheduler.start()
    await scheduler.stop(wait_for_jobs=False)

    assert scheduler._first_runs == {}


@pytest.mark.asyncio
async def test_rescheduling_before_start_then_unscheduling_leaves_no_job(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """A cron change before the scheduler starts replaces the job instead of queueing a second."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=None)
    sample_feed_configs["test_feed"] = sample_feed_configs["test_feed"].model_copy(
        update={"schedule": sample_feed_configs["another_feed"].schedule}
    )
    scheduler.schedule_feed("test_feed", first_run=None)

    scheduler.unschedule_feed("test_feed")
    await scheduler.start()
    try:
        job_ids = scheduler._scheduler.get_job_ids()
    finally:
        await scheduler.stop(wait_for_jobs=False)

    assert "feed_test_feed" not in job_ids


def test_unschedule_feed_removes_its_job_and_ignores_unscheduled_feeds(
    mock_run_manager: MagicMock, sample_feed_configs: dict[str, FeedConfig]
):
    """An unscheduled feed has no job; unscheduling a feed without one does nothing."""
    scheduler = _scheduler(mock_run_manager, sample_feed_configs)
    scheduler.schedule_feed("test_feed", first_run=None)
    scheduler.schedule_feed("another_feed", first_run=None)

    scheduler.unschedule_feed("test_feed")
    scheduler.unschedule_feed("test_feed")

    assert scheduler.get_scheduled_feed_ids() == ["another_feed"]
    assert (
        scheduler.is_scheduled("test_feed"),
        scheduler.is_scheduled("another_feed"),
    ) == (False, True)


def test_cron_trigger_posix_sunday_and_timezone():
    """POSIX Sunday (0 or 7) fires on Sunday in the configured timezone, not Monday UTC."""
    from zoneinfo import ZoneInfo

    from anypod.config.types import CronExpression
    from anypod.schedule.apscheduler_core import APSchedulerCore

    ny = ZoneInfo("America/New_York")
    core = APSchedulerCore(timezone=ny)

    # Thursday 2026-11-26 00:00 EST -> next Sunday is 2026-11-29 03:00 EST
    ref = datetime(2026, 11, 26, 0, 0, tzinfo=ny)

    for expr_str in ("0 3 * * 0", "0 3 * * 7", "@weekly"):
        trigger: Any = core._trigger_from_cron_expression(
            CronExpression(expr_str), jitter=0
        )
        next_fire: Any = trigger.get_next_fire_time(None, ref)
        assert isinstance(next_fire, datetime)
        assert next_fire.weekday() == 6  # Python weekday 6 == Sunday
        assert next_fire.tzinfo is not None
        assert next_fire.utcoffset() == ref.utcoffset()
