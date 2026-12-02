"""Build a transcription queue for tests that only read its state."""

from datetime import timedelta
from unittest.mock import MagicMock

from anypod.config import ConfigStore
from anypod.data_coordinator import DataCoordinator
from anypod.db import DownloadDatabase, LayerDatabase
from anypod.path_manager import PathManager
from anypod.transcription.queue import TranscriptionQueue
from anypod.transcripts import TranscriptIndex


def idle_transcription_queue(
    download_db: DownloadDatabase,
    layer_db: LayerDatabase,
    config_store: ConfigStore,
    path_manager: PathManager,
) -> TranscriptionQueue:
    """Return a transcription queue over the test database that is never run.

    Its status reports the episodes the database has queued, with none in
    progress.

    Args:
        download_db: The test's download database.
        layer_db: The test's speakers and spellings.
        config_store: The test's config.
        path_manager: The test's paths.

    Returns:
        The queue.
    """
    return TranscriptionQueue(
        download_db,
        layer_db,
        config_store,
        path_manager,
        MagicMock(spec=DataCoordinator),
        MagicMock(spec=TranscriptIndex),
        threads=1,
        poll_interval=timedelta(seconds=1),
        model_retry=timedelta(seconds=1),
    )
