# pyright: reportPrivateUsage=false

"""Tests for RunManager: runs queue for the feed lock, record progress, and finish."""

import asyncio
from collections.abc import AsyncGenerator
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import DataCoordinator, RunTracker
from anypod.data_coordinator.types import Refresh
from anypod.db import EventDatabase, RunDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    EventType,
    RunPhase,
    RunStatus,
    RunTrigger,
)
from anypod.run_manager import RunManager

FEED_ID = "the-vergecast"


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a freshly migrated database."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    yield core
    await core.close()


@pytest.fixture
def run_db(core: SqlalchemyCore) -> RunDatabase:
    """Provides a RunDatabase over the test database."""
    return RunDatabase(core)


@pytest.fixture
def event_db(core: SqlalchemyCore) -> EventDatabase:
    """Provides an EventDatabase over the test database."""
    return EventDatabase(core)


@pytest.fixture
def feed_configs() -> dict[str, FeedConfig]:
    """Feed configs the run manager reads when a run starts."""
    return {
        FEED_ID: FeedConfig.model_validate(
            {
                "url": "https://example.com/vergecast",
                "schedule": "0 * * * *",
                "keep_last": 5,
            }
        )
    }


@pytest.fixture
def coordinator() -> MagicMock:
    """A DataCoordinator whose work each test supplies."""
    return MagicMock(spec=DataCoordinator)


@pytest_asyncio.fixture
async def run_manager(
    run_db: RunDatabase,
    event_db: EventDatabase,
    coordinator: MagicMock,
    feed_configs: dict[str, FeedConfig],
) -> AsyncGenerator[RunManager]:
    """Provides a RunManager over the test database and a fresh feed lock."""
    manager = RunManager(
        run_db,
        event_db,
        coordinator,
        config_store_with_feeds(feed_configs),
        asyncio.Semaphore(1),
    )
    yield manager
    await manager.shutdown()


async def _wait_for_status(run_db: RunDatabase, run_id: str, status: RunStatus) -> None:
    async with asyncio.timeout(5):
        while (await run_db.get_run(run_id)).status != status:
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_second_run_queues_behind_the_first_and_progress_is_visible(
    run_manager: RunManager, run_db: RunDatabase, coordinator: MagicMock
) -> None:
    """While one run holds the lock and reports progress, the next stays queued."""
    gate = asyncio.Event()
    download = Download(
        feed_id=FEED_ID,
        id="aOHO7o9ZjlM",
        source_url="https://example.com/v",
        title="Episode 1",
        published=datetime.fromisoformat("2026-11-20T00:00:00+00:00"),
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=1,
        status=DownloadStatus.QUEUED,
    )

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        await run.enter_phase(RunPhase.ENQUEUE)
        await run.count(seen=12, queued=1)
        await run.enter_phase(RunPhase.DOWNLOAD)
        await run.start_download(download)
        await gate.wait()
        await run.count(downloaded=1)
        await run.end_download()

    coordinator.sync.side_effect = sync

    first = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    second = await run_manager.start_sync(FEED_ID, RunTrigger.SCHEDULE, since=None)
    await _wait_for_status(run_db, first.id, RunStatus.RUNNING)
    async with asyncio.timeout(5):
        while (await run_db.get_run(first.id)).current_download_id is None:
            await asyncio.sleep(0.01)

    in_progress = await run_db.get_run(first.id)
    waiting = await run_db.get_run(second.id)
    assert in_progress.phase == RunPhase.DOWNLOAD
    assert in_progress.current_download_id == "aOHO7o9ZjlM"
    assert in_progress.current_title == "Episode 1"
    assert (in_progress.seen_count, in_progress.queued_count) == (12, 1)
    assert waiting.status == RunStatus.QUEUED
    assert waiting.started_at is None

    gate.set()
    finished = await run_manager.wait(first.id, timeout=5)
    second_finished = await run_manager.wait(second.id, timeout=5)

    assert finished.status == RunStatus.SUCCEEDED
    assert finished.downloaded_count == 1
    assert finished.current_download_id is None
    assert second_finished.status == RunStatus.SUCCEEDED
    assert second_finished.trigger == RunTrigger.SCHEDULE


@pytest.mark.asyncio
async def test_run_with_recorded_error_fails_and_unexpected_error_is_recorded(
    run_manager: RunManager, coordinator: MagicMock
) -> None:
    """A recorded error fails the run; an exception escaping the work does too."""

    async def retry_with_error(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, ids: list[str] | None
    ) -> None:
        await run.enter_phase(RunPhase.DOWNLOAD)
        await run.record_error("yt-dlp said no.", download_id="vid1")

    async def refresh_that_crashes(*_args: Any) -> None:
        raise RuntimeError("disk vanished")

    coordinator.retry.side_effect = retry_with_error
    coordinator.refresh_metadata.side_effect = refresh_that_crashes

    retry = await run_manager.start_retry(FEED_ID, RunTrigger.API, ["vid1"])
    refresh = await run_manager.start_refresh_metadata(
        FEED_ID, RunTrigger.API, ["vid1"], frozenset({Refresh.METADATA})
    )
    retry_done = await run_manager.wait(retry.id, timeout=5)
    refresh_done = await run_manager.wait(refresh.id, timeout=5)

    assert retry_done.status == RunStatus.FAILED
    assert [(e.phase, e.download_id, e.message) for e in retry_done.errors] == [
        (RunPhase.DOWNLOAD, "vid1", "yt-dlp said no.")
    ]
    assert refresh_done.status == RunStatus.FAILED
    assert [(e.phase, e.message) for e in refresh_done.errors] == [
        (None, "disk vanished.")
    ]


@pytest.mark.asyncio
async def test_queued_run_reads_the_config_current_when_it_starts(
    run_manager: RunManager,
    coordinator: MagicMock,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """A run that waited for the lock uses the config as it is when it starts."""
    gate = asyncio.Event()
    seen_keep_last: list[int | None] = []

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        seen_keep_last.append(feed_config.keep_last)
        await gate.wait()

    coordinator.sync.side_effect = sync
    first = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    second = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    async with asyncio.timeout(5):
        while not seen_keep_last:
            await asyncio.sleep(0.01)
    feed_configs[FEED_ID] = feed_configs[FEED_ID].model_copy(update={"keep_last": 9})

    gate.set()
    await run_manager.wait(first.id, timeout=5)
    await run_manager.wait(second.id, timeout=5)

    assert seen_keep_last == [5, 9]


@pytest.mark.asyncio
async def test_queued_sync_of_a_feed_disabled_while_it_waited_does_nothing(
    run_manager: RunManager,
    coordinator: MagicMock,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """A sync queued before its feed was disabled fails without syncing."""
    gate = asyncio.Event()

    async def sync(*_: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    first = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    second = await run_manager.start_sync(FEED_ID, RunTrigger.SCHEDULE, since=None)
    await _wait_for_status(run_manager._run_db, first.id, RunStatus.RUNNING)
    feed_configs[FEED_ID] = feed_configs[FEED_ID].model_copy(update={"enabled": False})

    gate.set()
    await run_manager.wait(first.id, timeout=5)
    second_done = await run_manager.wait(second.id, timeout=5)

    assert second_done.status == RunStatus.FAILED
    assert coordinator.sync.call_count == 1


@pytest.mark.asyncio
async def test_sync_queued_behind_a_failed_apply_applies_first_and_stops_if_it_fails(
    run_manager: RunManager, coordinator: MagicMock
) -> None:
    """A sync that waited for an apply that failed applies again; failing, it does nothing else."""
    reapplied: list[str] = []

    async def failing_apply(run: RunTracker) -> None:
        await run.record_error(ValueError("The source could not be listed."))

    async def failing_reapply(feed_id: str, run: RunTracker) -> None:
        reapplied.append(run.run_id)
        await run.record_error(ValueError("The source is still down."))

    run_manager.use_applier(failing_reapply)
    apply = await run_manager.start_apply(FEED_ID, RunTrigger.API, failing_apply)
    sync = await run_manager.start_sync(FEED_ID, RunTrigger.SCHEDULE, since=None)

    apply_done = await run_manager.wait(apply.id, timeout=5)
    sync_done = await run_manager.wait(sync.id, timeout=5)

    assert apply_done.status == RunStatus.FAILED
    assert sync_done.status == RunStatus.FAILED
    assert [error.message for error in sync_done.errors] == [
        "The source is still down."
    ]
    assert reapplied == [sync.id]
    coordinator.sync.assert_not_called()
    assert await run_manager.apply_error(FEED_ID) == "The source is still down."


@pytest.mark.asyncio
async def test_sync_whose_own_apply_found_the_feed_removed_does_nothing(
    run_manager: RunManager,
    coordinator: MagicMock,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """A feed removed and added back while the run applied it has a config nothing applied."""
    restored = feed_configs[FEED_ID]

    async def failing_apply(run: RunTracker) -> None:
        await run.record_error(ValueError("The source could not be listed."))

    async def reapply_while_removed(feed_id: str, run: RunTracker) -> None:
        del feed_configs[FEED_ID]
        await asyncio.sleep(0)
        feed_configs[FEED_ID] = restored.model_copy(update={"keep_last": 1})

    run_manager.use_applier(reapply_while_removed)
    await run_manager.wait(
        (await run_manager.start_apply(FEED_ID, RunTrigger.BOOT, failing_apply)).id,
        timeout=5,
    )
    sync = await run_manager.wait(
        (await run_manager.start_sync(FEED_ID, RunTrigger.SCHEDULE, since=None)).id,
        timeout=5,
    )

    assert sync.status == RunStatus.FAILED
    coordinator.sync.assert_not_called()


@pytest.mark.asyncio
async def test_sync_queued_before_a_change_does_nothing_until_it_applies(
    run_manager: RunManager,
    event_db: EventDatabase,
    coordinator: MagicMock,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """A sync that waited while a change was written is refused, in its history too."""
    gate = asyncio.Event()
    seen_keep_last: list[int | None] = []

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        seen_keep_last.append(feed_config.keep_last)
        await gate.wait()

    async def apply(run: RunTracker) -> FeedConfig:
        return feed_configs[FEED_ID]

    coordinator.sync.side_effect = sync
    await run_manager.wait(
        (await run_manager.start_apply(FEED_ID, RunTrigger.BOOT, apply)).id, timeout=5
    )
    running = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    queued = await run_manager.start_sync(FEED_ID, RunTrigger.SCHEDULE, since=None)
    await _wait_for_status(run_manager._run_db, running.id, RunStatus.RUNNING)
    feed_configs[FEED_ID] = feed_configs[FEED_ID].model_copy(update={"keep_last": 1})
    change = await run_manager.start_apply(FEED_ID, RunTrigger.API, apply)

    gate.set()
    await run_manager.wait(running.id, timeout=5)
    queued_done = await run_manager.wait(queued.id, timeout=5)
    change_done = await run_manager.wait(change.id, timeout=5)
    after = await run_manager.wait(
        (await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)).id,
        timeout=5,
    )

    refusals, _ = await event_db.list_events(
        feed_id=FEED_ID,
        download_id=None,
        run_id=None,
        query=None,
        types=[EventType.REQUEST_REJECTED],
        since=None,
        until=None,
        limit=10,
    )

    assert queued_done.status == RunStatus.FAILED
    assert change_done.status == RunStatus.SUCCEEDED
    assert after.status == RunStatus.SUCCEEDED
    assert seen_keep_last == [5, 1]
    assert [(e.run_id, e.detail) for e in refusals] == [
        (
            queued.id,
            {
                "operation": "sync_feed",
                "error": 'Feed "the-vergecast" has a config change that has not '
                "applied yet, so this run did nothing. Its apply run is queued; "
                "try again once it finishes.",
            },
        )
    ]


@pytest.mark.asyncio
async def test_wait_returns_an_unfinished_run_when_time_is_up(
    run_manager: RunManager, coordinator: MagicMock
) -> None:
    """A wait that times out returns the run still running."""
    gate = asyncio.Event()

    async def sync(*_args: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    run = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)

    held = await run_manager.wait(run.id, timeout=0.2)
    gate.set()
    done = await run_manager.wait(run.id, timeout=5)

    assert held.status == RunStatus.RUNNING
    assert done.status == RunStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_shutdown_right_after_start_interrupts_the_run_and_releases_waiters(
    run_manager: RunManager, run_db: RunDatabase, coordinator: MagicMock
) -> None:
    """A run cancelled before its task ever ran is still recorded and not waited on forever."""
    run = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    waiter = asyncio.create_task(run_manager.wait(run.id, timeout=None))

    await run_manager.shutdown()

    async with asyncio.timeout(5):
        released = await waiter
    assert released.status == RunStatus.INTERRUPTED
    assert (await run_db.get_run(run.id)).status == RunStatus.INTERRUPTED
    assert not coordinator.sync.called


@pytest.mark.asyncio
async def test_shutdown_interrupts_running_and_queued_runs(
    run_manager: RunManager, run_db: RunDatabase, coordinator: MagicMock
) -> None:
    """Shutting down records every unfinished run as interrupted before waiters read it."""

    async def sync(*_args: Any) -> None:
        await asyncio.Event().wait()

    coordinator.sync.side_effect = sync
    running = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    queued = await run_manager.start_sync(FEED_ID, RunTrigger.API, since=None)
    await _wait_for_status(run_db, running.id, RunStatus.RUNNING)
    waiter = asyncio.create_task(run_manager.wait(running.id, timeout=None))
    await asyncio.sleep(0)

    await run_manager.shutdown()

    async with asyncio.timeout(5):
        assert (await waiter).status == RunStatus.INTERRUPTED
    assert (await run_db.get_run(running.id)).status == RunStatus.INTERRUPTED
    assert (await run_db.get_run(queued.id)).status == RunStatus.INTERRUPTED
