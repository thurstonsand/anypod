"""Reading back and breaking a test's database."""

from sqlalchemy import text

from anypod.db import EventDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Event


async def events_of(
    core: SqlalchemyCore, feed_id: str, download_id: str, run_id: str
) -> list[Event]:
    """Return what a run recorded about an entry, oldest first."""
    events, _ = await EventDatabase(core).list_events(
        feed_id=feed_id,
        download_id=download_id,
        run_id=run_id,
        query=None,
        types=None,
        since=None,
        until=None,
        limit=10,
    )
    return events[::-1]


async def lose_table(core: SqlalchemyCore, name: str) -> None:
    """Make every later use of a table fail, as a broken database would."""
    async with core.session() as session:
        await session.execute(text(f"ALTER TABLE {name} RENAME TO lost"))
        await session.commit()
