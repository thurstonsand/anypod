"""RSS feed generation and management for Anypod podcast feeds.

This module provides the RSSFeedGenerator class for creating RSS podcast
feeds from download metadata and persisting the XML to disk for serving, including integration with the feedgen library.
"""

import asyncio
from collections import defaultdict
import logging
import time

import aiofiles.os

from ..config import ConfigStore
from ..db import DownloadDatabase
from ..db.types import Download, Feed
from ..exceptions import DatabaseOperationError, RSSGenerationError
from ..metrics import MetricEvent, ended_by
from ..path_manager import PathManager
from .feedgen_core import FeedgenCore

logger = logging.getLogger(__name__)


class RSSFeedGenerator:
    """Generate and persist RSS podcast feeds from download metadata.

    Manages RSS feed generation using feedgen with podcast extensions and
    persists the resulting XML to disk for serving by the HTTP layer.

    Attributes:
        _download_db: Database manager for querying download data.
        _config_store: Holds ``editor_model``, which decides whether a
            transcribed episode is still held for its edit.
        _paths: Path manager for resolving URLs and download paths.
        _feed_locks: One lock per feed, held from reading its downloads to
            publishing its XML.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        config_store: ConfigStore,
        paths: PathManager,
    ):
        self._download_db = download_db
        self._config_store = config_store
        self._paths = paths
        self._feed_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        logger.debug("RSSFeedGenerator initialized.")

    async def feeds_to_release(self) -> set[str]:
        """Return the feeds whose RSS leaves out a download no longer held.

        Returns:
            Their feed identifiers.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        return await self._download_db.feeds_to_release(
            editor_on=self._config_store.settings.editor_model is not None
        )

    async def update_feed(self, feed_id: str, feed: Feed) -> None:
        """Generate RSS XML for a feed and cache it.

        Args:
            feed_id: The feed identifier.
            feed: Feed database object containing metadata.

        Raises:
            RSSGenerationError: If feed generation fails.
        """
        logger.debug(
            "Generating RSS feed XML.",
            extra={"feed_id": feed_id},
        )
        metric = {"event": MetricEvent.RSS_GENERATION, "feed_id": feed_id}
        started = time.monotonic()
        try:
            # Without the lock, a run's generation that read the downloads
            # before a removal or a release could publish after that one's own,
            # putting the removed episode back or leaving the released one out.
            async with self._feed_locks[feed_id]:
                episodes = await self._write_feed(feed_id, feed)
        except BaseException as e:
            level, ended = ended_by(e)
            logger.log(
                level,
                "RSS feed not generated.",
                extra={
                    **metric,
                    **ended,
                    "seconds": round(time.monotonic() - started, 3),
                },
            )
            raise
        logger.info(
            "RSS feed generated and saved.",
            extra={
                **metric,
                "outcome": "ok",
                "seconds": round(time.monotonic() - started, 3),
                "episodes": episodes,
            },
        )

    async def _write_feed(self, feed_id: str, feed: Feed) -> int:
        """Release the feed's downloads no longer held, and publish its XML with them.

        The release commits only once the XML is in place, so a write that
        fails leaves those downloads to be released by the next one.

        Args:
            feed_id: The feed identifier.
            feed: Feed database object containing metadata.

        Returns:
            How many episodes the XML lists.

        Raises:
            RSSGenerationError: If feed generation fails.
        """

        async def publish(downloads: list[Download]) -> int:
            feed_xml = (
                FeedgenCore(paths=self._paths, feed_id=feed_id, feed=feed)
                .with_downloads(downloads)
                .xml()
            )
            # Persist RSS XML to disk atomically
            try:
                tmp_path = await self._paths.tmp_file(feed_id)
                final_path = await self._paths.feed_xml_path(feed_id)
                async with aiofiles.open(tmp_path, "wb") as f:
                    await f.write(feed_xml)
                await aiofiles.os.replace(tmp_path, final_path)
            except (OSError, ValueError) as e:
                raise RSSGenerationError(
                    "Failed to persist RSS XML to disk.", feed_id=feed_id
                ) from e
            return len(downloads)

        try:
            return await self._download_db.release(
                feed_id,
                editor_on=self._config_store.settings.editor_model is not None,
                publish=publish,
            )
        except DatabaseOperationError as e:
            raise RSSGenerationError(
                "Failed to retrieve downloads for feed.",
                feed_id=feed_id,
            ) from e
