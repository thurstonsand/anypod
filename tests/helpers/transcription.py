"""Build a transcription queue for tests that only read its state."""

from datetime import timedelta
from unittest.mock import MagicMock

from anypod.config import ConfigStore
from anypod.db import DownloadDatabase, FeedDatabase
from anypod.path_manager import PathManager
from anypod.rss import RSSFeedGenerator
from anypod.transcription.queue import TranscriptionQueue


def idle_transcription_queue(
    download_db: DownloadDatabase,
    feed_db: FeedDatabase,
    config_store: ConfigStore,
    path_manager: PathManager,
) -> TranscriptionQueue:
    """Return a transcription queue over the test database that is never run.

    Its status reports the episodes the database has queued, with none in
    progress.

    Args:
        download_db: The test's download database.
        feed_db: The test's feed database.
        config_store: The test's config.
        path_manager: The test's paths.

    Returns:
        The queue.
    """
    return TranscriptionQueue(
        download_db,
        feed_db,
        config_store,
        path_manager,
        MagicMock(spec=RSSFeedGenerator),
        threads=1,
        poll_interval=timedelta(seconds=1),
        model_retry=timedelta(seconds=1),
    )
