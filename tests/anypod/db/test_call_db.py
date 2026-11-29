"""Tests for CallDatabase against a migrated SQLite database."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

from helpers.alembic import run_migrations
import pytest
import pytest_asyncio

from anypod.db import CallDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Call, CallInterface, CallOutcome

NOW = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def call_db(tmp_path: Path) -> AsyncGenerator[CallDatabase]:
    """Provides a CallDatabase over a freshly migrated database."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    yield CallDatabase(core)
    await core.close()


def _call(name: str, at: datetime) -> Call:
    return Call(
        at=at,
        interface=CallInterface.MCP,
        name=name,
        client="claude-code 2.1.332",
        arguments={"feed_id": "the-vergecast"},
        outcome=CallOutcome.OK,
        error=None,
        duration_ms=3,
        run_id=None,
    )


@pytest.mark.asyncio
async def test_delete_calls_before_keeps_the_cutoff_and_later(
    call_db: CallDatabase,
) -> None:
    """Calls before the cutoff are deleted; one at the cutoff is kept."""
    cutoff = NOW - timedelta(days=90)
    for name, at in [
        ("older", cutoff - timedelta(seconds=1)),
        ("at_cutoff", cutoff),
        ("recent", NOW),
    ]:
        await call_db.record_call(_call(name, at))

    deleted = await call_db.delete_calls_before(cutoff)

    remaining = await call_db.list_calls(
        interface=None, name=None, outcome=None, since=None, limit=10
    )
    assert deleted == 1
    assert [call.name for call in remaining] == ["recent", "at_cutoff"]
