"""The queue that converts media whose conversion can take hours, one at a time.

A run fetches such media and hands it over, so the run ends and the feed
lock is free while ffmpeg or the custom hook works. The queue is kept in
memory: a conversion cannot be resumed, and its download stays in the
status it was fetched in until it finishes, so after a restart a QUEUED one
is simply fetched again.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
import logging

from ..config import ConfigStore
from ..db import EventDatabase, events
from ..db.types import Download
from ..exceptions import DownloadError, MediaProcessingError
from .downloader import Downloader
from .types import StagedMedia

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ConversionStatus:
    """What the conversion queue is doing.

    Attributes:
        queued: How many downloads wait to be converted.
        current: The download being converted, if any.
    """

    queued: int
    current: Download | None


class ConversionQueue:
    """Convert and publish media that runs handed over, in the order they came.

    Attributes:
        _downloader: Converts the media and puts it in place.
        _config_store: Holds each feed's configuration when its media is done.
        _event_db: Records each download that joins the queue.
        _feed_lock: The lock runs hold, held here while media is published.
        _waiting: The media waiting to be converted.
        _held: The feed ID and download ID of everything waiting or in progress.
        _current: The media being converted or published.
    """

    def __init__(
        self,
        downloader: Downloader,
        config_store: ConfigStore,
        event_db: EventDatabase,
        feed_lock: asyncio.Semaphore,
    ) -> None:
        self._downloader = downloader
        self._config_store = config_store
        self._event_db = event_db
        self._feed_lock = feed_lock
        self._waiting: asyncio.Queue[StagedMedia] = asyncio.Queue()
        self._held: set[tuple[str, str]] = set()
        self._current: StagedMedia | None = None

    def status(self) -> ConversionStatus:
        """Report how many downloads wait and which is being converted."""
        return ConversionStatus(
            queued=self._waiting.qsize(),
            current=self._current.download if self._current is not None else None,
        )

    def holds(self, feed_id: str, download_id: str) -> bool:
        """Return whether a download's media is here, so it must not be fetched again.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
        """
        return (feed_id, download_id) in self._held

    async def add(self, staged: StagedMedia) -> None:
        """Take over media to convert and publish, and its staging directory.

        Args:
            staged: The media, as ``Downloader.download_one`` returned it.

        Raises:
            DatabaseOperationError: If recording the event fails; the media is
                queued all the same.
        """
        download = staged.download
        self._held.add((download.feed_id, download.id))
        self._waiting.put_nowait(staged)
        await self._event_db.append(events.converting(download, staged.run_id))

    async def run(self, publish_rss: Callable[[str], Awaitable[None]]) -> None:
        """Convert and publish media until cancelled.

        A failure is recorded on its download, and the queue moves on.
        Cancelling stops the conversion in progress.

        Args:
            publish_rss: Writes a feed's RSS from its downloads.
        """
        while True:
            staged = await self._waiting.get()
            self._current = staged
            log_params = {
                "feed_id": staged.download.feed_id,
                "download_id": staged.download.id,
            }
            try:
                await self._finish(staged, publish_rss)
            except DownloadError:
                logger.info(
                    "Queued conversion failed; its download records why.",
                    extra=log_params,
                )
            except Exception as e:
                logger.error(
                    "Could not finish a queued conversion.",
                    extra=log_params,
                    exc_info=e,
                )
            finally:
                self._held.discard((staged.download.feed_id, staged.download.id))
                self._current = None
                await self._downloader.discard_staged(staged)

    async def _finish(
        self, staged: StagedMedia, publish_rss: Callable[[str], Awaitable[None]]
    ) -> None:
        """Convert one download's media, then settle it under the feed lock.

        Settling waits for the lock because it changes what a run reads, and
        fetching captions shares yt-dlp's cookies file with a sync.
        """
        failure = None
        try:
            staged = await self._downloader.convert_staged(staged)
        except MediaProcessingError as e:
            failure = e
        feed_id, download_id = staged.download.feed_id, staged.download.id
        async with self._feed_lock:
            # A change of captions or transcription made since the fetch counts;
            # a retired feed has only the config its media was fetched with.
            feed_config = self._config_store.feeds.get(feed_id, staged.feed_config)
            result = await self._downloader.finish_staged(
                replace(staged, feed_config=feed_config), failure
            )
            if result is None:
                return
            await publish_rss(feed_id)
            if result.superseded_media_ext is not None:
                await self._downloader.delete_media_file(
                    feed_id, download_id, result.superseded_media_ext
                )
