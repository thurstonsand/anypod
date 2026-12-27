# pyright: reportPrivateUsage=false

"""Tests for SqlalchemyCore functionality."""

from collections.abc import AsyncGenerator
from pathlib import Path

from helpers.alembic import run_migrations
import pytest
import pytest_asyncio
from sqlalchemy import text

from anypod.db.sqlalchemy_core import SqlalchemyCore


@pytest_asyncio.fixture
async def db_core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """Provides a SqlalchemyCore instance."""
    # Run Alembic migrations to set up the database schema
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)

    # Create SqlalchemyCore instance
    core = SqlalchemyCore(db_dir=tmp_path)
    yield core
    await core.close()


@pytest.mark.asyncio
async def test_sqlite_triggers_are_created(
    db_core: SqlalchemyCore, subtests: pytest.Subtests
):
    """Test that SQLite triggers for timestamp management are created."""
    async with db_core.engine.begin() as conn:
        result = await conn.execute(
            text("SELECT name FROM sqlite_master WHERE type='trigger' ORDER BY name")
        )
        triggers = [row[0] for row in result]

    expected_triggers = [
        "downloads_update_updated_at",
        "downloads_update_downloaded_at",
        "feeds_update_updated_at",
        "downloads_after_insert_total_downloads",
        "downloads_after_delete_total_downloads",
        "downloads_status_to_downloaded_total_downloads",
        "downloads_status_from_downloaded_total_downloads",
    ]

    for trigger in expected_triggers:
        with subtests.test(msg=f"trigger {trigger} exists"):
            assert trigger in triggers


@pytest.mark.asyncio
async def test_connections_use_wal_and_enforce_foreign_keys(db_core: SqlalchemyCore):
    """The connect listener turns on WAL mode and foreign key constraints."""
    async with db_core.engine.begin() as conn:
        result = await conn.execute(text("PRAGMA journal_mode"))
        assert result.scalar() == "wal"

        result = await conn.execute(text("PRAGMA foreign_keys"))
        assert result.scalar() == 1
