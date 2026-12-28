# pyright: reportPrivateUsage=false

"""Seeding of download rows for tests."""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy.dialects.sqlite import insert

from anypod.db import DownloadDatabase
from anypod.db.types import Download, DownloadStatus


def make_episode(
    feed_id: str, id: str, status: DownloadStatus, **values: Any
) -> Download:
    """Build a ten-minute video of a feed, with ``values`` in place of its defaults."""
    defaults: dict[str, Any] = {
        "source_url": f"https://example.com/{feed_id}/{id}",
        "title": f"Episode {id}",
        "published": datetime(2024, 9, 1, tzinfo=UTC),
        "ext": "mp4",
        "mime_type": "video/mp4",
        "filesize": 1,
        "duration": 600,
    }
    return Download(feed_id=feed_id, id=id, status=status, **(defaults | values))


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
    async with download_db._db.session() as session:
        await session.execute(
            insert(Download)
            .values(**data)
            .on_conflict_do_update(index_elements=["feed_id", "id"], set_=update)
        )
        await session.commit()


async def queue_untranscribed(download_db: DownloadDatabase, feed_id: str) -> int:
    """Queue every downloaded episode of a feed that anypod has not transcribed and is not queued.

    Args:
        download_db: The database.
        feed_id: The feed.

    Returns:
        How many episodes joined the queue.
    """
    waiting = [
        d.id
        for d in await download_db.get_downloads_by_status(
            DownloadStatus.DOWNLOADED, feed_id
        )
        if d.transcribed_at is None and d.transcription_queued_at is None
    ]
    return await download_db.queue_transcriptions(feed_id, waiting)
