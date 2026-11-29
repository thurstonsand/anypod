# pyright: reportPrivateUsage=false

"""Tests for RunDatabase against a migrated SQLite database."""

import asyncio
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

from helpers.alembic import run_migrations
import pytest
import pytest_asyncio

from anypod.db import EventDatabase, RunDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    EventType,
    Run,
    RunError,
    RunKind,
    RunPhase,
    RunStatus,
    RunTrigger,
)
from anypod.exceptions import DatabaseOperationError, RunNotFoundError

BASE_TIME = datetime(2026, 11, 20, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a freshly migrated database."""
    run_migrations(tmp_path / "anypod.db")
    db_core = SqlalchemyCore(db_dir=tmp_path)
    yield db_core
    await db_core.close()


@pytest_asyncio.fixture
async def run_db(core: SqlalchemyCore) -> RunDatabase:
    """Provides a RunDatabase over the test database."""
    return RunDatabase(core)


def _queued_run(
    run_id: str,
    feed_id: str = "feed_a",
    kind: RunKind = RunKind.SYNC,
    queued_at: datetime = BASE_TIME,
) -> Run:
    return Run(
        id=run_id,
        feed_id=feed_id,
        kind=kind,
        trigger=RunTrigger.API,
        status=RunStatus.QUEUED,
        queued_at=queued_at,
    )


@pytest.mark.asyncio
async def test_run_lifecycle_keeps_progress_and_clears_current_on_finish(
    run_db: RunDatabase,
) -> None:
    """A run goes queued, running with saved progress, then succeeded."""
    await run_db.create_run(_queued_run("run_1"))

    running = await run_db.start_run("run_1", "3fa9c1")
    running.phase = RunPhase.DOWNLOAD
    running.current_download_id = "vid1"
    running.current_title = "Episode 1"
    running.current_started_at = BASE_TIME
    running.seen_count = 12
    running.queued_count = 1
    running.errors = [
        RunError(phase=RunPhase.ENQUEUE, download_id=None, message="source flaked")
    ]
    await run_db.save_progress(running)

    in_progress = await run_db.get_run("run_1")
    assert in_progress.status == RunStatus.RUNNING
    assert in_progress.config_revision == "3fa9c1"
    assert in_progress.started_at is not None
    assert in_progress.phase == RunPhase.DOWNLOAD
    assert in_progress.current_download_id == "vid1"
    assert in_progress.current_started_at == BASE_TIME
    assert (in_progress.seen_count, in_progress.queued_count) == (12, 1)
    assert in_progress.errors == [
        RunError(phase=RunPhase.ENQUEUE, download_id=None, message="source flaked")
    ]

    finished = await run_db.finish_run("run_1", RunStatus.SUCCEEDED)
    assert finished.status == RunStatus.SUCCEEDED
    assert finished.finished_at is not None
    assert finished.phase == RunPhase.DOWNLOAD
    assert finished.current_download_id is None
    assert finished.seen_count == 12


async def _run_events(core: SqlalchemyCore, run_id: str) -> list[tuple[EventType, str]]:
    events, _ = await EventDatabase(core).list_events(
        feed_id=None,
        download_id=None,
        run_id=run_id,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    return [(e.type, e.summary) for e in reversed(events)]


@pytest.mark.asyncio
async def test_starting_and_finishing_a_run_records_both(
    run_db: RunDatabase, core: SqlalchemyCore
) -> None:
    """run_started and run_finished name the run's trigger, outcome and counts."""
    await run_db.create_run(_queued_run("run_1"))
    running = await run_db.start_run("run_1", "3fa9c1")
    running.seen_count, running.queued_count, running.downloaded_count = 3, 1, 1
    await run_db.save_progress(running)
    await run_db.finish_run("run_1", RunStatus.SUCCEEDED)

    assert await _run_events(core, "run_1") == [
        (EventType.RUN_STARTED, "Sync started, asked for by api."),
        (
            EventType.RUN_FINISHED,
            "Sync succeeded: saw 3, queued 1, downloaded 1, failed 0, archived 0.",
        ),
    ]


@pytest.mark.asyncio
async def test_interrupting_unfinished_runs_records_each_end(
    run_db: RunDatabase, core: SqlalchemyCore
) -> None:
    """A run left unfinished by a stopped process ends with run_finished too."""
    await run_db.create_run(_queued_run("run_1", kind=RunKind.REFRESH_METADATA))
    await run_db.start_run("run_1", "3fa9c1")

    await run_db.interrupt_unfinished_runs()

    assert (await _run_events(core, "run_1"))[-1] == (
        EventType.RUN_FINISHED,
        "Refresh metadata was interrupted before it finished: saw 0, queued 0, "
        "downloaded 0, failed 0, archived 0.",
    )


@pytest.mark.asyncio
async def test_a_write_whose_caller_is_cancelled_still_finishes(
    run_db: RunDatabase,
) -> None:
    """Cancelling a caller mid-write lets the write finish and leaves the database writable.

    The caller sees its cancellation even when the write then fails.
    """
    await run_db.create_run(_queued_run("run_1"))
    await run_db.create_run(_queued_run("run_2"))
    starting = asyncio.ensure_future(run_db.start_run("run_1", "rev"))
    missing = asyncio.ensure_future(run_db.start_run("run_missing", "rev"))
    await asyncio.sleep(0)

    starting.cancel()
    missing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting
    with pytest.raises(asyncio.CancelledError):
        await missing
    async with asyncio.timeout(5):
        await run_db.start_run("run_2", "rev")

    assert (await run_db.get_run("run_1")).status == RunStatus.RUNNING


@pytest.mark.asyncio
async def test_delete_finished_before_keeps_recent_and_unfinished_runs(
    run_db: RunDatabase,
) -> None:
    """Retention deletes runs that finished before the cutoff, never a run still going."""
    for run_id in ("run_old", "run_going"):
        await run_db.create_run(_queued_run(run_id))
        await run_db.start_run(run_id, "rev")
    old = await run_db.finish_run("run_old", RunStatus.SUCCEEDED)
    assert old.finished_at is not None

    deleted = await run_db.delete_finished_before(
        old.finished_at + timedelta(microseconds=1)
    )

    assert deleted == 1
    assert (await run_db.get_run("run_going")).status == RunStatus.RUNNING
    with pytest.raises(RunNotFoundError):
        await run_db.get_run("run_old")


@pytest.mark.asyncio
async def test_transitions_refuse_runs_in_the_wrong_status(
    run_db: RunDatabase,
) -> None:
    """Starting twice, finishing a queued run, or saving progress after finish fails."""
    await run_db.create_run(_queued_run("run_1"))

    with pytest.raises(DatabaseOperationError):
        await run_db.finish_run("run_1", RunStatus.SUCCEEDED)

    running = await run_db.start_run("run_1", "rev")
    with pytest.raises(DatabaseOperationError):
        await run_db.start_run("run_1", "rev")
    with pytest.raises(DatabaseOperationError):
        await run_db.finish_run("run_1", RunStatus.INTERRUPTED)

    await run_db.finish_run("run_1", RunStatus.FAILED)
    with pytest.raises(DatabaseOperationError):
        await run_db.save_progress(running)
    assert (await run_db.get_run("run_1")).status == RunStatus.FAILED


@pytest.mark.asyncio
async def test_unknown_run_raises_not_found(run_db: RunDatabase) -> None:
    """Reading or starting a run that does not exist raises RunNotFoundError."""
    with pytest.raises(RunNotFoundError):
        await run_db.get_run("run_missing")
    with pytest.raises(RunNotFoundError):
        await run_db.start_run("run_missing", "rev")


@pytest.mark.asyncio
async def test_interrupt_unfinished_runs_leaves_finished_runs_alone(
    run_db: RunDatabase,
) -> None:
    """At boot, queued and running runs become interrupted; finished ones stay."""
    for run_id in ("run_queued", "run_running", "run_done"):
        await run_db.create_run(_queued_run(run_id))
    await run_db.start_run("run_running", "rev")
    await run_db.start_run("run_done", "rev")
    await run_db.finish_run("run_done", RunStatus.SUCCEEDED)

    count = await run_db.interrupt_unfinished_runs()

    assert count == 2
    statuses = {
        run_id: (await run_db.get_run(run_id)).status
        for run_id in ("run_queued", "run_running", "run_done")
    }
    assert statuses == {
        "run_queued": RunStatus.INTERRUPTED,
        "run_running": RunStatus.INTERRUPTED,
        "run_done": RunStatus.SUCCEEDED,
    }


@pytest.mark.asyncio
async def test_list_runs_filters_and_orders_newest_first(run_db: RunDatabase) -> None:
    """Filters combine, results are newest first, and limit cuts the oldest."""
    await run_db.create_run(_queued_run("run_old", queued_at=BASE_TIME))
    await run_db.create_run(
        _queued_run("run_mid", queued_at=BASE_TIME + timedelta(hours=1))
    )
    await run_db.create_run(
        _queued_run(
            "run_retry", kind=RunKind.RETRY, queued_at=BASE_TIME + timedelta(hours=2)
        )
    )
    await run_db.create_run(
        _queued_run(
            "run_other", feed_id="feed_b", queued_at=BASE_TIME + timedelta(hours=3)
        )
    )

    feed_a = await run_db.list_runs(
        feed_id="feed_a", kind=None, status=None, since=None, limit=10
    )
    syncs_since = await run_db.list_runs(
        feed_id="feed_a",
        kind=RunKind.SYNC,
        status=None,
        since=BASE_TIME + timedelta(minutes=30),
        limit=10,
    )
    newest_two = await run_db.list_runs(
        feed_id=None, kind=None, status=RunStatus.QUEUED, since=None, limit=2
    )

    assert [r.id for r in feed_a] == ["run_retry", "run_mid", "run_old"]
    assert [r.id for r in syncs_since] == ["run_mid"]
    assert [r.id for r in newest_two] == ["run_other", "run_retry"]


@pytest.mark.asyncio
async def test_last_finished_runs_picks_latest_finish_per_feed(
    run_db: RunDatabase,
) -> None:
    """Each feed maps to the run that finished last; unfinished runs are ignored."""
    for run_id, feed_id in (
        ("run_a1", "feed_a"),
        ("run_a2", "feed_a"),
        ("run_a3", "feed_a"),
        ("run_b1", "feed_b"),
    ):
        await run_db.create_run(_queued_run(run_id, feed_id=feed_id))
    for run_id, status in (
        ("run_a1", RunStatus.SUCCEEDED),
        ("run_a2", RunStatus.FAILED),
        ("run_b1", RunStatus.SUCCEEDED),
    ):
        await run_db.start_run(run_id, "rev")
        await run_db.finish_run(run_id, status)
    await run_db.start_run("run_a3", "rev")

    last = await run_db.get_last_finished_runs(None)

    assert {feed_id: run.id for feed_id, run in last.items()} == {
        "feed_a": "run_a2",
        "feed_b": "run_b1",
    }
    assert await run_db.count_runs(RunStatus.RUNNING) == 1


@pytest.mark.asyncio
async def test_get_last_finished_runs_of_one_kind_skips_later_runs_of_others(
    run_db: RunDatabase,
) -> None:
    """A feed's last apply is found even when a sync finished after it."""
    for run_id, kind, status in (
        ("run_apply", RunKind.APPLY, RunStatus.FAILED),
        ("run_sync", RunKind.SYNC, RunStatus.SUCCEEDED),
    ):
        await run_db.create_run(_queued_run(run_id, kind=kind))
        await run_db.start_run(run_id, "rev")
        await run_db.finish_run(run_id, status)

    last_apply = await run_db.get_last_finished_runs(RunKind.APPLY)
    last_any = await run_db.get_last_finished_runs(None)

    assert {feed_id: run.id for feed_id, run in last_apply.items()} == {
        "feed_a": "run_apply"
    }
    assert {feed_id: run.id for feed_id, run in last_any.items()} == {
        "feed_a": "run_sync"
    }


@pytest.mark.asyncio
async def test_delete_feed_runs_keeps_unfinished_runs_and_other_feeds(
    run_db: RunDatabase,
) -> None:
    """A purge deletes the feed's finished runs, not the purge or a run queued behind it."""
    for run_id, feed_id in (
        ("run_done", "feed_a"),
        ("run_queued", "feed_a"),
        ("run_purge", "feed_a"),
        ("run_b1", "feed_b"),
    ):
        await run_db.create_run(_queued_run(run_id, feed_id=feed_id))
    for run_id in ("run_done", "run_b1"):
        await run_db.start_run(run_id, "rev")
        await run_db.finish_run(run_id, RunStatus.SUCCEEDED)
    await run_db.start_run("run_purge", "rev")

    deleted = await run_db.delete_feed_runs("feed_a")

    remaining = await run_db.list_runs(
        feed_id=None, kind=None, status=None, since=None, limit=10
    )
    assert deleted == 1
    assert sorted(run.id for run in remaining) == ["run_b1", "run_purge", "run_queued"]
