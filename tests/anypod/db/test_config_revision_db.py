"""Tests for ConfigRevisionDatabase against a migrated SQLite database."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

from helpers.alembic import run_migrations
import pytest
import pytest_asyncio

from anypod.db import ConfigRevisionDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import ConfigRevision, ConfigSource
from anypod.exceptions import ConfigRevisionNotFoundError

BASE_TIME = datetime(2026, 11, 20, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def revision_db(tmp_path: Path) -> AsyncGenerator[ConfigRevisionDatabase]:
    """Provides a ConfigRevisionDatabase over a freshly migrated database."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    yield ConfigRevisionDatabase(core)
    await core.close()


def _revision(
    revision: str, minutes: int, source: ConfigSource, text: str
) -> ConfigRevision:
    return ConfigRevision(
        revision=revision,
        at=BASE_TIME + timedelta(minutes=minutes),
        source=source,
        reason=f"reason {revision}",
        text=text,
    )


@pytest.mark.asyncio
async def test_revisions_list_newest_first_by_when_they_took_effect(
    revision_db: ConfigRevisionDatabase,
) -> None:
    """A hand edit recorded after the API write it preceded still lists before it."""
    await revision_db.add_revision(_revision("a", 0, ConfigSource.BOOT, "a"))
    await revision_db.add_revision(_revision("c", 2, ConfigSource.API, "c"))
    await revision_db.add_revision(_revision("b", 1, ConfigSource.FILE, "b"))

    listed = await revision_db.list_revisions(limit=2)

    assert [(r.revision, r.source) for r in listed] == [
        ("c", ConfigSource.API),
        ("b", ConfigSource.FILE),
    ]


@pytest.mark.asyncio
async def test_get_revision_returns_its_latest_row_and_text(
    revision_db: ConfigRevisionDatabase,
) -> None:
    """A revision written back later is read as its most recent row."""
    await revision_db.add_revision(_revision("a", 0, ConfigSource.BOOT, "feeds: {}\n"))
    await revision_db.add_revision(_revision("b", 1, ConfigSource.API, "other\n"))
    written_back = _revision("a", 2, ConfigSource.MCP, "feeds: {}\n")
    await revision_db.add_revision(written_back)

    row = await revision_db.get_revision("a")

    assert (row.source, row.at, row.text) == (
        ConfigSource.MCP,
        BASE_TIME + timedelta(minutes=2),
        "feeds: {}\n",
    )


@pytest.mark.asyncio
async def test_get_revision_of_an_unrecorded_revision_raises(
    revision_db: ConfigRevisionDatabase,
) -> None:
    """A revision never recorded is not found."""
    await revision_db.add_revision(_revision("a", 0, ConfigSource.BOOT, "a"))

    with pytest.raises(ConfigRevisionNotFoundError):
        await revision_db.get_revision("b")
