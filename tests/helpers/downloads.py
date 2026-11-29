"""Seeding of download rows for tests."""

from sqlalchemy.dialects.sqlite import insert

from anypod.db import DownloadDatabase
from anypod.db.types import Download


async def seed_download(download_db: DownloadDatabase, download: Download) -> None:
    """Store a download row as given, inserting it or replacing the existing row.

    Tests use this to put a download in any status before exercising the
    code under test, so it writes no event.

    Args:
        download_db: The database to store it in.
        download: The download, in the status the test needs.
    """
    data = download.model_dump_for_insert()
    update = {k: v for k, v in data.items() if k not in ("feed_id", "id")}
    async with download_db.session() as session:
        await session.execute(
            insert(Download)
            .values(**data)
            .on_conflict_do_update(index_elements=["feed_id", "id"], set_=update)
        )
        await session.commit()
