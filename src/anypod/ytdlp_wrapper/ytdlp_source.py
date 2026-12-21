"""The source that reaches every feed through yt-dlp."""

from datetime import datetime
import logging
from pathlib import Path

from ..chapters.description import CreatorChapter
from ..config import FeedConfig
from ..db.types import Download, Feed, SourceType, TranscriptSource
from ..sources import DownloadedMedia, SourceFetch
from .ytdlp_wrapper import YtdlpWrapper

logger = logging.getLogger(__name__)


class YtdlpSource:
    """A feed source that lists, fetches and downloads with yt-dlp.

    The feed's ``yt_args`` and the server's cookies file become yt-dlp's
    arguments; the source handler for each call is chosen from the URL it
    reaches, as :class:`YtdlpWrapper` chooses it.

    Attributes:
        _wrapper: Runs yt-dlp.
        _cookies_path: The server's cookies file, if one is configured.
    """

    def __init__(self, wrapper: YtdlpWrapper, cookies_path: Path | None) -> None:
        self._wrapper = wrapper
        self._cookies_path = cookies_path

    def has_own_handler(self, url: str) -> bool:
        """Tell whether yt-dlp reads ``url`` with a handler of its own: YouTube, Patreon or X.

        Args:
            url: A feed's ``url``.

        Returns:
            Whether it does, rather than with its generic handler.

        Raises:
            YtdlpError: If the URL has no hostname.
        """
        return self._wrapper.has_own_handler(url)

    async def discover(self, feed_id: str, url: str) -> tuple[SourceType, str | None]:
        """Classify a feed's ``url`` and find where its episodes are listed.

        Args:
            feed_id: The feed identifier.
            url: The feed's ``url``.

        Returns:
            The source type, and the URL to list episodes from.

        Raises:
            YtdlpError: If discovery fails.
        """
        return await self._wrapper.discover_feed_properties(
            feed_id, url, self._cookies_path
        )

    async def fetch_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Fetch the playlist's own metadata, without its entries.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration; its ``url`` is the source.
            source_type: The source type discovery found.
            resolved_url: The URL discovery found to list from.

        Returns:
            The feed's metadata as yt-dlp gives it.

        Raises:
            YtdlpError: If yt-dlp fails or its output cannot be read.
        """
        assert feed_config.url is not None  # Only feeds with a URL have a source
        return await self._wrapper.fetch_playlist_metadata(
            feed_id=feed_id,
            source_type=source_type,
            source_url=feed_config.url,
            resolved_url=resolved_url,
            user_yt_cli_args=feed_config.yt_args,
            cookies_path=self._cookies_path,
        )

    async def download_feed_image(
        self, feed: Feed, feed_config: FeedConfig
    ) -> str | None:
        """Download the playlist's thumbnail, or a single video's, into the feed's image.

        Args:
            feed: The feed, with its source resolved.
            feed_config: The feed's configuration.

        Returns:
            The image's extension, or None when it could not be converted.

        Raises:
            YtdlpApiError: If the thumbnail download fails.
        """
        assert feed.source_url is not None  # Only feeds with a URL have a source
        return await self._wrapper.download_feed_thumbnail(
            feed_id=feed.id,
            source_type=feed.source_type,
            source_url=feed.source_url,
            resolved_url=feed.resolved_url,
            user_yt_cli_args=feed_config.yt_args,
            cookies_path=self._cookies_path,
        )

    async def list_episodes(
        self, feed: Feed, feed_config: FeedConfig, cursor: datetime
    ) -> SourceFetch:
        """List the feed's entries since the cursor, applying its ``since`` and ``keep_last``.

        Args:
            feed: The feed, with its source resolved.
            feed_config: The feed's configuration.
            cursor: The sync cursor.

        Returns:
            The downloads taken and every entry the listing showed.

        Raises:
            YtdlpError: If yt-dlp fails or its output cannot be read.
        """
        assert feed.source_url is not None  # Only feeds with a URL have a source
        return await self._wrapper.fetch_source(
            feed.id,
            feed.source_type,
            feed.source_url,
            feed.resolved_url,
            feed_config.yt_args,
            cursor,
            feed_config.since,
            feed_config.keep_last,
            feed_config.transcript_lang,
            feed_config.transcript_source_priority,
            self._cookies_path,
        )

    async def fetch_url(
        self, feed_id: str, feed_config: FeedConfig, url: str
    ) -> list[Download]:
        """Fetch the metadata of the one video or post someone submitted at ``url``.

        Args:
            feed_id: The feed the episode is submitted to.
            feed_config: The feed's configuration.
            url: The episode's own URL.

        Returns:
            The downloads parsed from the URL's entries.

        Raises:
            YtdlpError: If yt-dlp fails or its output cannot be read.
        """
        return await self._wrapper.fetch_new_downloads_metadata(
            feed_id=feed_id,
            source_type=SourceType.SINGLE_VIDEO,
            source_url=url,
            resolved_url=None,
            user_yt_cli_args=feed_config.yt_args,
            fetch_since_date=None,
            keep_last=None,
            transcript_lang=feed_config.transcript_lang,
            transcript_source_priority=feed_config.transcript_source_priority,
            cookies_path=self._cookies_path,
        )

    async def refresh_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> Download | None:
        """Fetch an episode's metadata again from its own URL.

        Args:
            feed_config: The feed's configuration.
            download: The episode as anypod has it.

        Returns:
            The episode as the source gives it now, or None when its URL no
            longer holds an entry with its ID.

        Raises:
            YtdlpError: If yt-dlp fails or its output cannot be read.
        """
        fetched = await self.fetch_url(
            download.feed_id, feed_config, download.source_url
        )
        log_params = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "source_url": download.source_url,
        }
        match fetched:
            case []:
                return None
            case [entry] if entry.id == download.id:
                return entry
            case [entry]:
                logger.warning(
                    "Re-fetched single download does not match expected DB download. Skipping.",
                    extra={**log_params, "fetched_download_id": entry.id},
                )
                return None
            case entries:
                logger.warning(
                    "Metadata re-fetch for download unexpectedly returned multiple results. Searching for ID.",
                    extra={**log_params, "num_fetched_downloads": len(entries)},
                )
                for entry in entries:
                    if entry.id == download.id:
                        return entry
                logger.warning(
                    "Could not find matching download in re-fetched multiple metadata. Original download might have been removed or changed ID.",
                    extra=log_params,
                )
                return None

    async def download_media(
        self, feed_config: FeedConfig, download: Download, target_dir: Path
    ) -> DownloadedMedia:
        """Download an episode's media into ``target_dir``, and its thumbnail into place.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            target_dir: An empty directory of this download's own.

        Returns:
            The media file and yt-dlp's output.

        Raises:
            YtdlpApiError: If the download fails or its file is missing or corrupt.
        """
        return await self._wrapper.download_media_to_file(
            download,
            feed_config.yt_args,
            target_dir,
            cookies_path=self._cookies_path,
            media_conversion=feed_config.media_conversion,
        )

    async def download_thumbnail(
        self, feed_config: FeedConfig, download: Download
    ) -> None:
        """Download an episode's thumbnail into place, without its media.

        Args:
            feed_config: The feed's configuration.
            download: The episode.

        Raises:
            YtdlpApiError: If the thumbnail download fails.
        """
        await self._wrapper.download_media_thumbnail(
            download, feed_config.yt_args, self._cookies_path
        )

    async def download_transcript(
        self,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
    ) -> str | None:
        """Download the source's captions of an episode into place.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            transcript_lang: The captions' language code.
            transcript_source: The creator's captions or the automatic ones.

        Returns:
            ``vtt`` when the captions were downloaded, None otherwise.

        Raises:
            YtdlpApiError: If the handler's download fails.
        """
        return await self._wrapper.download_transcript_only(
            download=download,
            transcript_lang=transcript_lang,
            transcript_source=transcript_source,
            cookies_path=self._cookies_path,
        )

    async def fetch_chapters(
        self, feed_config: FeedConfig, download: Download
    ) -> list[CreatorChapter] | None:
        """Publish no chapters apart from the description, without a request.

        Args:
            feed_config: The feed's configuration.
            download: The episode.

        Returns:
            None: a description is where these sources' creators list chapters.
        """
        return None
