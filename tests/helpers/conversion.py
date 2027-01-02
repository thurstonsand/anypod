"""Build a conversion queue for tests."""

from asyncio import Semaphore

from anypod.data_coordinator import ConversionQueue, Downloader
from anypod.db import EventDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from helpers.config_store import config_store_with_feeds


def conversion_queue(core: SqlalchemyCore, downloader: Downloader) -> ConversionQueue:
    """Return a conversion queue over the test database, with a feed lock of its own.

    Args:
        core: The test's database.
        downloader: Converts and publishes what the queue is given.

    Returns:
        The queue, which does nothing until its ``run`` is started.
    """
    return ConversionQueue(
        downloader, config_store_with_feeds({}), EventDatabase(core), Semaphore(1)
    )
