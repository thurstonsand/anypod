"""Utilities for validating and preparing manual download submissions."""

import logging
from urllib.parse import urlparse

from .config import FeedConfig
from .db.types import Download, DownloadStatus, Feed
from .exceptions import (
    ManualSubmissionUnavailableError,
    ManualSubmissionUnsupportedURLError,
    SourceError,
)
from .ytdlp_wrapper.ytdlp_source import YtdlpSource

logger = logging.getLogger(__name__)


def normalize_url(url: str) -> str:
    """Normalize URLs by prepending https:// if scheme is missing.

    Args:
        url: The URL to normalize.

    Returns:
        The normalized URL with https:// scheme if it was missing.
    """
    parsed = urlparse(url)

    # If URL already has a scheme, return as-is
    if parsed.scheme:
        return url

    # Otherwise, prepend https:// and let downstream validation handle any issues
    normalized = f"https://{url}"
    logger.debug(
        "Normalized URL by prepending https://",
        extra={"original": url, "normalized": normalized},
    )
    return normalized


class ManualSubmissionService:
    """Validate manual submissions and fetch their metadata with yt-dlp.

    Only yt-dlp reads a URL someone submits: a podcast feed's episodes come
    from its feed alone, so submissions to one are refused before this runs.

    Attributes:
        _ytdlp: The source that reads a submitted URL.
    """

    def __init__(self, ytdlp: YtdlpSource) -> None:
        self._ytdlp = ytdlp

    async def fetch_submission_download(
        self,
        feed: Feed,
        feed_config: FeedConfig,
        url: str,
    ) -> Download:
        """Fetch metadata for a manually submitted URL.

        Args:
            feed: Feed receiving the submission.
            feed_config: Configuration attached to the feed.
            url: User-provided video URL.

        Returns:
            Parsed :class:`Download` metadata ready for persistence.

        Raises:
            ManualSubmissionUnsupportedURLError: When yt-dlp cannot process the URL
                or finds no media at it.
            ManualSubmissionUnavailableError: When the URL is not yet downloadable.
        """
        feed_id = feed.id
        # Normalize URL to handle cases where scheme is omitted
        normalized_url = normalize_url(url)

        logger.debug(
            "Fetching manual submission metadata.",
            extra={"feed_id": feed_id, "url": normalized_url, "original_url": url},
        )

        try:
            downloads = await self._ytdlp.fetch_url(
                feed_id, feed_config, normalized_url
            )
        except SourceError as e:
            raise ManualSubmissionUnsupportedURLError(
                "URL could not be processed by yt-dlp.",
                feed_id=feed_id,
                url=normalized_url,
            ) from e

        if not downloads:
            raise ManualSubmissionUnsupportedURLError(
                "No downloadable media found for URL.",
                feed_id=feed_id,
                url=normalized_url,
            )

        download = downloads[0]

        if download.status == DownloadStatus.UPCOMING:
            raise ManualSubmissionUnavailableError(
                "URL is not yet available as on-demand media.",
                feed_id=feed_id,
                url=normalized_url,
            )

        if download.status != DownloadStatus.QUEUED:
            logger.warning(
                "Manual submission returned unexpected status; proceeding.",
                extra={
                    "feed_id": feed_id,
                    "download_id": download.id,
                    "status": download.status.value,
                },
            )

        return download
